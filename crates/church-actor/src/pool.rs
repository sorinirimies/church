//! Spreading work over several: a [`Pool`] of actors on this machine, a [`RemotePool`] of the same question asked of several nodes (skipping the ones a [`Monitor`] says
//! are down, and trying the next when one does not answer), and [`Failover`], a transport that falls back to a second one.

use crate::actor::{Addr, AskError, Reply, SendError};
use crate::monitor::{Monitor, PeerState};
use crate::node::{Asker, RemoteAskError};
use crate::transport::Transport;
use crate::wire::NodeId;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::time::Instant;

/// How a [`Pool`] or [`RemotePool`] chooses the one to use next.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Pick {
    /// In turn: each gets the same share.
    #[default]
    RoundRobin,
    /// The one with the fewest messages waiting in its mailbox (for a [`RemotePool`], which has no mailbox to look at, the same as round robin).
    LeastLoaded,
}

/// Actors that do the same work, behind one address: a message goes to one of them. Cheap to clone.
pub struct Pool<M> {
    members: std::sync::Arc<Vec<Addr<M>>>,
    next: std::sync::Arc<AtomicUsize>,
    pick: Pick,
}

impl<M> Clone for Pool<M> {
    fn clone(&self) -> Self {
        Self {
            members: std::sync::Arc::clone(&self.members),
            next: std::sync::Arc::clone(&self.next),
            pick: self.pick,
        }
    }
}

impl<M> std::fmt::Debug for Pool<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pool")
            .field("members", &self.members.len())
            .field("pick", &self.pick)
            .finish_non_exhaustive()
    }
}

impl<M: Send + 'static> Pool<M> {
    /// A pool of `members`, choosing by `pick`.
    #[must_use]
    pub fn new(members: impl IntoIterator<Item = Addr<M>>, pick: Pick) -> Self {
        Self {
            members: std::sync::Arc::new(members.into_iter().collect()),
            next: std::sync::Arc::new(AtomicUsize::new(0)),
            pick,
        }
    }

    /// How many members there are, and how many of them still run.
    #[must_use]
    pub fn size(&self) -> (usize, usize) {
        (self.members.len(), self.live())
    }

    /// Members whose mailbox is not closed.
    #[must_use]
    pub fn live(&self) -> usize {
        self.members.iter().filter(|m| !m.is_closed()).count()
    }

    /// The members in the order to try for this message: the one chosen first, then the others in turn.
    fn order(&self) -> Vec<usize> {
        let n = self.members.len();
        if n == 0 {
            return Vec::new();
        }
        let start = match self.pick {
            Pick::RoundRobin => self.next.fetch_add(1, Ordering::Relaxed) % n,
            Pick::LeastLoaded => {
                // the least loaded of the live ones; ties go to the one after the last used, so equal loads still take turns
                let turn = self.next.fetch_add(1, Ordering::Relaxed);
                (0..n)
                    .map(|i| (turn + i) % n)
                    .filter(|&i| !self.members[i].is_closed())
                    .min_by_key(|&i| self.members[i].len())
                    .unwrap_or(turn % n)
            }
        };
        (0..n).map(|i| (start + i) % n).collect()
    }

    /// Send to the member chosen, **without waiting**: when it is full or closed the next is tried, and so on round the pool. The message comes back when none took it.
    ///
    /// # Errors
    ///
    /// [`SendError::Full`] when every live member is full, [`SendError::Closed`] when none is running (or there are none).
    pub fn try_send(&self, message: M) -> Result<(), SendError<M>> {
        let mut message = message;
        let mut any_full = false;
        for i in self.order() {
            match self.members[i].try_send(message) {
                Ok(()) => return Ok(()),
                Err(SendError::Full(m)) => {
                    any_full = true;
                    message = m;
                }
                Err(SendError::Closed(m)) => message = m,
            }
        }
        Err(if any_full {
            SendError::Full(message)
        } else {
            SendError::Closed(message)
        })
    }

    /// Send to the member chosen, waiting for room in **its** mailbox; a closed member is passed over.
    ///
    /// # Errors
    ///
    /// [`SendError::Closed`] with the message when no member is running.
    pub async fn send(&self, message: M) -> Result<(), SendError<M>> {
        let mut message = message;
        for i in self.order() {
            match self.members[i].send(message).await {
                Ok(()) => return Ok(()),
                Err(SendError::Closed(m) | SendError::Full(m)) => message = m,
            }
        }
        Err(SendError::Closed(message))
    }

    /// Send to the member that `key` belongs to: the same key always goes to the same member (messages about one thing are handled in order, by one actor, with the state
    /// it keeps for that thing). **No failing over**: if that member is closed the send fails, rather than moving the key to another and splitting its state.
    ///
    /// # Errors
    ///
    /// [`SendError::Closed`] when that member is not running or the pool is empty.
    pub async fn send_keyed(&self, key: u64, message: M) -> Result<(), SendError<M>> {
        if self.members.is_empty() {
            return Err(SendError::Closed(message));
        }
        let i = usize::try_from(key % self.members.len() as u64).unwrap_or(0);
        self.members[i].send(message).await
    }

    /// Ask the member chosen, passing over closed ones.
    ///
    /// # Errors
    ///
    /// [`AskError::Closed`] when no member is running; [`AskError::NoReply`] when the one asked did not answer.
    pub async fn ask<R>(&self, make: impl FnOnce(Reply<R>) -> M) -> Result<R, AskError> {
        match self
            .order()
            .into_iter()
            .find(|&i| !self.members[i].is_closed())
        {
            Some(i) => self.members[i].ask(make).await,
            None => Err(AskError::Closed),
        }
    }
}

/// The same question asked of several nodes: one is chosen, and when it does not answer (or its [`Monitor`] says it is down) the next is tried, all within one time
/// budget. For a service that runs on several nodes.
pub struct RemotePool<T: Transport, Q, R> {
    members: Vec<(Asker<T, Q, R>, Option<Monitor>)>,
    next: AtomicUsize,
    pick: Pick,
}

impl<T: Transport, Q, R> std::fmt::Debug for RemotePool<T, Q, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemotePool")
            .field("members", &self.members.len())
            .field("pick", &self.pick)
            .finish_non_exhaustive()
    }
}

impl<T: Transport, Q: 'static, R: 'static> RemotePool<T, Q, R> {
    /// A pool of `askers` (one for the same actor on each node).
    #[must_use]
    pub fn new(askers: impl IntoIterator<Item = Asker<T, Q, R>>, pick: Pick) -> Self {
        Self {
            members: askers.into_iter().map(|a| (a, None)).collect(),
            next: AtomicUsize::new(0),
            pick,
        }
    }

    /// Watch each member's node with `monitor` (made with `Node::monitor`): one that is [`Down`](PeerState::Down) is skipped until it is back, instead of being asked and
    /// waited for.
    #[must_use]
    pub fn monitored(mut self, mut monitor: impl FnMut(&NodeId) -> Monitor) -> Self {
        for (asker, slot) in &mut self.members {
            *slot = Some(monitor(asker.peer()));
        }
        self
    }

    /// Which members are asked, and in what order, for the next question: those not known to be down, starting from the one chosen; when every one is down, all of
    /// them (better to try than to refuse).
    fn order(&self) -> Vec<usize> {
        let n = self.members.len();
        let start = self.next.fetch_add(1, Ordering::Relaxed);
        let all: Vec<usize> = (0..n).map(|i| (start + i) % n.max(1)).collect();
        let up: Vec<usize> = all
            .iter()
            .copied()
            .filter(|&i| {
                self.members[i]
                    .1
                    .as_ref()
                    .is_none_or(|m| m.state() != PeerState::Down)
            })
            .collect();
        if up.is_empty() { all } else { up }
    }

    /// Ask by `deadline`: the first member chosen gets the question; when it fails in a way another node might not (it is unreachable, did not acknowledge, did not
    /// answer, or the actor there is gone), the next gets it with **what is left** of the time. An answer from any is the answer. The question travels with the
    /// deadline ([`Asker::ask_by`]), so a node does not work on what the asker has given up on.
    ///
    /// # Errors
    ///
    /// The last member's error; [`RemoteAskError::Denied`] and [`Expired`](RemoteAskError::Expired) are returned at once (another node would say the same), and there are
    /// no members to ask: [`RemoteAskError::Undelivered`].
    pub async fn ask_by(&self, question: &Q, deadline: Instant) -> Result<R, RemoteAskError> {
        let mut last = RemoteAskError::Undelivered;
        for i in self.order() {
            match self.members[i].0.ask_by(question, deadline).await {
                Ok(r) => return Ok(r),
                Err(e @ (RemoteAskError::Denied | RemoteAskError::Expired)) => return Err(e),
                Err(e) => last = e,
            }
            if Instant::now() >= deadline {
                break;
            }
        }
        Err(last)
    }

    /// [`ask_by`](Self::ask_by) with a time budget of `wait` from now.
    ///
    /// # Errors
    ///
    /// As [`ask_by`](Self::ask_by).
    pub async fn ask(&self, question: &Q, wait: Duration) -> Result<R, RemoteAskError> {
        self.ask_by(question, Instant::now() + wait).await
    }
}

/// Why a [`Failover`] failed.
#[derive(Debug)]
pub enum FailoverError<A, B> {
    /// The primary failed (and there was nothing to fall back to, on receive).
    Primary(A),
    /// The secondary failed.
    Secondary(B),
    /// Both failed: the primary's error, then the secondary's.
    Both(A, B),
}

impl<A: std::fmt::Display, B: std::fmt::Display> std::fmt::Display for FailoverError<A, B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Primary(a) => write!(f, "primary transport: {a}"),
            Self::Secondary(b) => write!(f, "secondary transport: {b}"),
            Self::Both(a, b) => write!(f, "both transports failed: {a}; {b}"),
        }
    }
}

impl<A: std::fmt::Debug + std::fmt::Display, B: std::fmt::Debug + std::fmt::Display>
    std::error::Error for FailoverError<A, B>
{
}

/// Two transports as one: frames go out by the primary, and by the secondary when the primary fails; frames come in from both. After a send the primary refused, the
/// secondary is used **first** for `sticky` (so a node does not try a dead link on every frame), then the primary is tried again.
pub struct Failover<A, B> {
    primary: A,
    secondary: B,
    sticky: Duration,
    secondary_until: std::sync::Mutex<Option<Instant>>,
    failed_over: AtomicUsize,
}

impl<A, B> std::fmt::Debug for Failover<A, B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Failover")
            .field("sticky", &self.sticky)
            .field("failed_over", &self.failed_over.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl<A: Transport, B: Transport> Failover<A, B> {
    /// `primary` with `secondary` behind it. After the primary fails a send, the secondary goes first for `sticky` (zero: the primary is always tried first).
    #[must_use]
    pub fn new(primary: A, secondary: B, sticky: Duration) -> Self {
        Self {
            primary,
            secondary,
            sticky,
            secondary_until: std::sync::Mutex::new(None),
            failed_over: AtomicUsize::new(0),
        }
    }

    /// How many frames went by the secondary because the primary could not take them.
    #[must_use]
    pub fn failed_over(&self) -> usize {
        self.failed_over.load(Ordering::Relaxed)
    }

    fn secondary_first(&self) -> bool {
        let mut until = self
            .secondary_until
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match *until {
            Some(t) if Instant::now() < t => true,
            Some(_) => {
                *until = None;
                false
            }
            None => false,
        }
    }
}

impl<A: Transport, B: Transport> Transport for Failover<A, B> {
    type Error = FailoverError<A::Error, B::Error>;

    async fn send(&self, to: &NodeId, frame: Vec<u8>) -> Result<(), Self::Error> {
        if self.secondary_first() {
            return match self.secondary.send(to, frame.clone()).await {
                Ok(()) => {
                    self.failed_over.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }
                // the secondary has failed: the primary may be back
                Err(b) => match self.primary.send(to, frame).await {
                    Ok(()) => Ok(()),
                    Err(a) => Err(FailoverError::Both(a, b)),
                },
            };
        }
        match self.primary.send(to, frame.clone()).await {
            Ok(()) => Ok(()),
            Err(a) => match self.secondary.send(to, frame).await {
                Ok(()) => {
                    self.failed_over.fetch_add(1, Ordering::Relaxed);
                    if !self.sticky.is_zero() {
                        *self
                            .secondary_until
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) =
                            Some(Instant::now() + self.sticky);
                    }
                    Ok(())
                }
                Err(b) => Err(FailoverError::Both(a, b)),
            },
        }
    }

    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, Self::Error> {
        // from whichever has a frame first; one that has ended or failed is left alone while the other goes on
        let (mut primary_done, mut secondary_done) = (false, false);
        // the error of the transport that failed first, kept until the other one has ended too
        let (mut primary_error, mut secondary_error) = (None, None);
        loop {
            tokio::select! {
                r = self.primary.receive(), if !primary_done => match r {
                    Ok(Some(frame)) => return Ok(Some(frame)),
                    Ok(None) => primary_done = true,
                    Err(e) => {
                        // a receive that failed is not tried again at once: it would fail again at once
                        if secondary_done {
                            return Err(match secondary_error.take() { Some(b) => FailoverError::Both(e, b), None => FailoverError::Primary(e) });
                        }
                        primary_error = Some(e);
                        primary_done = true;
                    }
                },
                r = self.secondary.receive(), if !secondary_done => match r {
                    Ok(Some(frame)) => return Ok(Some(frame)),
                    Ok(None) => secondary_done = true,
                    Err(e) => {
                        if primary_done {
                            return Err(match primary_error.take() { Some(a) => FailoverError::Both(a, e), None => FailoverError::Secondary(e) });
                        }
                        secondary_error = Some(e);
                        secondary_done = true;
                    }
                },
            }
            if primary_done && secondary_done {
                return match (primary_error, secondary_error) {
                    (Some(a), _) => Err(FailoverError::Primary(a)),
                    (None, Some(b)) => Err(FailoverError::Secondary(b)),
                    (None, None) => Ok(None),
                };
            }
        }
    }
}
