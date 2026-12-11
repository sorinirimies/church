//! A node: the runtime that makes an actor on one machine reachable from another, over any [`Transport`].
//!
//! **Delivery is at-least-once with de-duplication.** A sender numbers each message (per receiving node: 1, 2, 3, ... within a session of its own), keeps it until the receiver
//! acknowledges it, and sends it again on a schedule meanwhile. The receiver acknowledges a message once it is in the actor's mailbox, and remembers which numbers it has seen, so
//! a message that was sent twice (the ack was lost, the network duplicated it) reaches the actor once. A full mailbox is not acknowledged, so the sender backs off and tries
//! again: back-pressure crosses the network. A message the sender gives up on (its schedule ran out) is counted and handed to [`NodeConfig::on_undelivered`].
//!
//! **What the receiver remembers is bounded, and never at the price of a message.** Every data frame carries the lowest number its sender is still trying to deliver; the receiver
//! forgets everything below it (those are acknowledged or given up on, and will not come again). If one message is slow and more than [`NodeConfig::dedupe_window`] later ones have
//! arrived meanwhile, the receiver stops taking new ones from that sender (it does not acknowledge them, so they are sent again) until the slow one arrives or is given up on. It
//! never guesses that a number it has not seen was seen.
//!
//! What it does **not** promise: ordering while frames are lost (a message may overtake an earlier one that is being resent), survival of a restart of the sender (the outbox is
//! in memory), or that a message reported [`Confirmation::Undelivered`] did not arrive (only that no acknowledgement did). Sessions are ordered by the sender's clock: a sender
//! whose clock went back across a restart is ignored by receivers that remember its earlier session, until its clock passes it. It is not a distributed transaction: nothing here
//! makes two nodes agree.

use crate::actor::{Addr, Reply, SendError};
use crate::journal::{Entry, Journal};
use crate::transport::Transport;
use crate::wire::{Codec, CodecError, Frame, Kind, NodeId};
use church_schedule::Schedule;
use church_stm::{TMap, atomically_blocking};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::{Semaphore, watch};

/// A message the sender gave up on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Undelivered {
    /// The node it was for.
    pub to: NodeId,
    /// The actor it was for.
    pub actor: String,
    /// Its number.
    pub seq: u64,
}

/// Why a send failed before anything was sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteError {
    /// The node is shutting down (its limit on outstanding messages was closed).
    Closed,
    /// The message could not be written to the journal, and so was not sent.
    Journal(String),
}

impl std::fmt::Display for RemoteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => f.write_str("the node is shut down"),
            Self::Journal(why) => write!(f, "the journal: {why}"),
        }
    }
}

impl std::error::Error for RemoteError {}

/// What happened to a confirmed send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Confirmation {
    /// The receiver has the message in the actor's mailbox.
    Delivered,
    /// The sender gave up: no acknowledgement within the schedule.
    Undelivered,
}

/// What is called for a message the sender gave up on.
pub type UndeliveredHook = Arc<dyn Fn(&Undelivered) + Send + Sync>;

/// Settings of a [`Node`].
#[derive(Clone)]
pub struct NodeConfig {
    /// When to send a message again while it is not acknowledged: one delay per resend; when the schedule ends the last resend gets the last delay once more for its
    /// acknowledgement, then the message is given up on. Default: 50 ms doubling to 2 s, 30 resends.
    pub resend: Schedule<()>,
    /// How many sent messages may wait for their acknowledgement; a further send waits for one to finish. Default 1 024.
    pub max_outstanding: usize,
    /// How many message numbers per sender the receiver remembers beyond the contiguous run (numbers that arrived while an earlier one was still missing). When that many
    /// are held, further out-of-order messages from that sender are not taken (and so sent again) until the missing one arrives or its sender gives up on it. Default 4 096.
    pub dedupe_window: usize,
    /// Called for every message the sender gave up on.
    pub on_undelivered: Option<UndeliveredHook>,
    /// Frames larger than this are dropped unread: a bound on what one frame can make this node allocate. Default 1 MiB.
    pub max_frame_bytes: usize,
    /// How many senders this node remembers (for de-duplication). A frame from a sender beyond that is refused, so a flood of made-up sender names cannot grow
    /// the node's memory without bound. Default 4 096.
    pub max_senders: usize,
    /// When set, frames from any other node are dropped. A name on the wire proves nothing by itself: on a network you do not fully trust, wrap the transport in
    /// `Authenticated` (feature `auth`) as well.
    pub accept_from: Option<Arc<HashSet<NodeId>>>,
    /// Hand an actor the messages of each sender **in the order they were sent**. A message that arrives ahead of an earlier one is held (not acknowledged, up to
    /// [`dedupe_window`](Self::dedupe_window) of them per sender) until the earlier one has arrived or its sender has given up on it. Off by default: without it a
    /// message that had to be sent again can arrive after later ones.
    pub ordered: bool,
    /// Where messages are written down until they are delivered, so that a node that stops and starts again still sends them ([`Node::recover`]). Applies to
    /// [`Remote::send`] and [`Remote::send_confirmed`]; questions and answers are not kept (whoever asked is gone with the node).
    pub journal: Option<Arc<dyn Journal>>,
}

impl std::fmt::Debug for NodeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeConfig")
            .field("max_outstanding", &self.max_outstanding)
            .field("dedupe_window", &self.dedupe_window)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("max_senders", &self.max_senders)
            .field("accept_from", &self.accept_from)
            .field("ordered", &self.ordered)
            .field("journal", &self.journal.is_some())
            .finish_non_exhaustive()
    }
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            resend: Schedule::exponential(Duration::from_millis(50), 2.0)
                .capped(Duration::from_secs(2))
                .take(30),
            max_outstanding: 1024,
            dedupe_window: 4096,
            on_undelivered: None,
            max_frame_bytes: 1 << 20,
            max_senders: 4096,
            accept_from: None,
            ordered: false,
            journal: None,
        }
    }
}

/// Counters of a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NodeStats {
    /// Messages handed to [`Remote::send`].
    pub sent: u64,
    /// Frames sent again.
    pub resent: u64,
    /// Messages acknowledged by their receiver.
    pub acked: u64,
    /// Messages given up on.
    pub undelivered: u64,
    /// Messages put into an actor's mailbox here.
    pub received: u64,
    /// Copies of a message already seen (acknowledged again, not delivered again).
    pub duplicates: u64,
    /// Frames for an actor that is not exposed here (not acknowledged).
    pub unrouted: u64,
    /// Frames refused because the actor's mailbox was full, or because too many numbers of that sender are held while an earlier one is missing (not acknowledged).
    pub backpressure: u64,
    /// Frames of a session older than the one already seen from that sender (ignored).
    pub stale: u64,
    /// Writes to the journal that failed (a message that could not be crossed out may be sent again after a restart).
    pub journal_errors: u64,
    /// Frames dropped by a limit: too large, from a node not in [`NodeConfig::accept_from`], or from one sender more than [`NodeConfig::max_senders`].
    pub refused: u64,
    /// Messages that arrived but did not decode (acknowledged and dropped).
    pub undecodable: u64,
    /// Messages and questions the authorizer of an exposed name refused ([`Node::expose_if`], [`Node::expose_ask_if`]): acknowledged and dropped.
    pub denied: u64,
    /// Bytes received that were not a frame.
    pub bad_frames: u64,
    /// Errors from the transport.
    pub transport_errors: u64,
}

#[derive(Default)]
struct Counters {
    sent: AtomicU64,
    resent: AtomicU64,
    acked: AtomicU64,
    undelivered: AtomicU64,
    received: AtomicU64,
    duplicates: AtomicU64,
    unrouted: AtomicU64,
    backpressure: AtomicU64,
    stale: AtomicU64,
    refused: AtomicU64,
    journal_errors: AtomicU64,
    undecodable: AtomicU64,
    denied: AtomicU64,
    bad_frames: AtomicU64,
    transport_errors: AtomicU64,
}

fn bump(c: &AtomicU64) {
    c.fetch_add(1, Ordering::Relaxed);
}

/// What an inbound route did with a message.
enum Delivery {
    Delivered,
    Full,
    Closed,
    Undecodable,
    /// The authorizer of the exposed name said no: acknowledged (so it is not sent again) and dropped.
    Denied,
}

/// What an exposed name does with a message: who sent it, and its bytes.
type Route = Arc<dyn Fn(&NodeId, &[u8]) -> Delivery + Send + Sync>;

/// The name answers to remote questions are sent to. Not a name an actor can be exposed under by accident.
const REPLY_ROUTE: &str = "\u{0}reply";

/// The bytes before a question and before its answer: the asker's session and the question's number.
const TOKEN: usize = 16;

/// Where a remote question stands.
#[derive(Clone)]
enum Answered {
    Waiting,
    Reply(Arc<[u8]>),
    /// The actor took the question and dropped the reply.
    NoReply,
    /// The node refused the question.
    Denied,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    InFlight,
    Acked,
    Undelivered,
}

#[derive(Clone)]
struct Pending {
    status: Arc<watch::Sender<Status>>,
    /// Its number in the journal, when it is written down there.
    journal: Option<u64>,
}

/// Whether a message is written to the journal.
enum Keep {
    /// Not at all (a question, an answer).
    No,
    /// Write it down now.
    Write,
    /// It is there already, under this number (a message recovered after a restart).
    Written(u64),
}

/// What a sender keeps for one receiving node.
#[derive(Clone)]
struct Outgoing {
    /// The number of the next message to that node.
    next: u64,
    /// The numbers that are finished (acknowledged or given up on): a run from 1, and the few beyond it. Acknowledgements mostly come in order, so this
    /// stays a number and a nearly empty set however many messages are in flight.
    done: Seen,
}

impl Outgoing {
    fn new() -> Self {
        Self {
            next: 1,
            done: Seen::new(0),
        }
    }

    /// The lowest number still being delivered: every lower one is finished.
    fn low(&self) -> u64 {
        self.done.floor + 1
    }
}

/// What a receiver remembers of one sender: the contiguous run of numbers seen (everything up to `floor`), and the ones seen beyond it.
#[derive(Clone)]
struct Seen {
    session: u64,
    floor: u64,
    above: BTreeSet<u64>,
    /// With ordered delivery: the frames that arrived ahead of an earlier one, waiting for it.
    held: BTreeMap<u64, Arc<Frame>>,
}

impl Seen {
    fn new(session: u64) -> Self {
        Self {
            session,
            floor: 0,
            above: BTreeSet::new(),
            held: BTreeMap::new(),
        }
    }

    fn contains(&self, seq: u64) -> bool {
        seq <= self.floor || self.above.contains(&seq)
    }

    fn absorb(&mut self) {
        while self.above.remove(&(self.floor + 1)) {
            self.floor += 1;
        }
    }

    /// The sender says every number below `low` is finished: none of them needs remembering one by one.
    fn finished_below(&mut self, low: u64) {
        let floor = low.saturating_sub(1);
        if floor > self.floor {
            self.floor = floor;
            self.above = self.above.split_off(&(floor + 1));
            self.held = self.held.split_off(&(floor + 1));
            self.absorb();
        }
    }

    /// Whether `seq` (not seen yet) can be remembered within `window` numbers beyond the run. The next number of the run always can: it costs nothing.
    fn has_room_for(&self, seq: u64, window: usize) -> bool {
        seq == self.floor + 1 || self.above.len() < window
    }

    fn mark(&mut self, seq: u64) {
        if seq > self.floor {
            self.above.insert(seq);
            self.absorb();
        }
    }
}

struct Inner<T> {
    id: NodeId,
    session: u64,
    transport: T,
    config: NodeConfig,
    /// The numbering towards each node, and what is still open there.
    peers: TMap<NodeId, Outgoing>,
    room: Arc<Semaphore>,
    outbox: TMap<(NodeId, u64), Pending>,
    routes: TMap<String, Route>,
    seen: TMap<NodeId, Seen>,
    /// The remote questions waiting for their answer, by the number each was sent with, and the node each was put to: only that node may answer it.
    asks: TMap<u64, (NodeId, Arc<watch::Sender<Answered>>)>,
    next_ask: AtomicU64,
    counters: Counters,
}

/// A node on a network. Cheap to clone.
pub struct Node<T: Transport> {
    inner: Arc<Inner<T>>,
}

impl<T: Transport> Clone for Node<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T: Transport> std::fmt::Debug for Node<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Node")
            .field("id", &self.inner.id)
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

/// A session number: the time the node was made (nanoseconds since 1970), so a node made later, in this process or after a restart, has a higher one, and a receiver can
/// tell a frame of an earlier life from one of the present. A counter keeps two nodes made in the same nanosecond apart.
fn new_session() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
    nanos.saturating_add(COUNTER.fetch_add(1, Ordering::Relaxed))
}

impl<T: Transport> Node<T> {
    /// A node called `id` on `transport`. Nothing is received until [`start`](Self::start).
    #[must_use]
    pub fn new(id: NodeId, transport: T, config: NodeConfig) -> Self {
        let room = Arc::new(Semaphore::new(config.max_outstanding.max(1)));
        Self {
            inner: Arc::new(Inner {
                id,
                session: new_session(),
                transport,
                config,
                peers: TMap::new(),
                room,
                outbox: TMap::new(),
                routes: TMap::new(),
                seen: TMap::new(),
                asks: TMap::new(),
                next_ask: AtomicU64::new(1),
                counters: Counters::default(),
            }),
        }
    }

    /// This node's name.
    #[must_use]
    pub fn id(&self) -> &NodeId {
        &self.inner.id
    }

    /// The counters so far.
    #[must_use]
    pub fn stats(&self) -> NodeStats {
        let c = &self.inner.counters;
        let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
        NodeStats {
            sent: get(&c.sent),
            resent: get(&c.resent),
            acked: get(&c.acked),
            undelivered: get(&c.undelivered),
            received: get(&c.received),
            duplicates: get(&c.duplicates),
            unrouted: get(&c.unrouted),
            backpressure: get(&c.backpressure),
            stale: get(&c.stale),
            refused: get(&c.refused),
            journal_errors: get(&c.journal_errors),
            undecodable: get(&c.undecodable),
            denied: get(&c.denied),
            bad_frames: get(&c.bad_frames),
            transport_errors: get(&c.transport_errors),
        }
    }

    /// Messages sent and not yet acknowledged or given up on.
    #[must_use]
    pub fn outstanding(&self) -> usize {
        atomically_blocking(|tx| self.inner.outbox.len(tx))
    }

    /// Make `addr` reachable from other nodes as `name`, decoding what arrives with `codec`. Replaces what was exposed under that name.
    pub fn expose<M, C>(&self, name: &str, addr: &Addr<M>, codec: C)
    where
        M: Send + 'static,
        C: Codec<M>,
    {
        self.expose_if(name, addr, codec, |_, _| true);
    }

    /// [`expose`](Self::expose), where `allow(sender, &message)` decides for each message whether that node may send it. A refused message is acknowledged (so it is not
    /// sent again) and dropped, and counted in [`NodeStats::denied`]. Who the sender is can be trusted only as far as the transport makes it so: use
    /// [`Authenticated`](crate::Authenticated) or `Sealed` (feature `secure`), or the name is whatever the frame claims.
    pub fn expose_if<M, C>(
        &self,
        name: &str,
        addr: &Addr<M>,
        codec: C,
        allow: impl Fn(&NodeId, &M) -> bool + Send + Sync + 'static,
    ) where
        M: Send + 'static,
        C: Codec<M>,
    {
        let addr = addr.clone();
        let route: Route = Arc::new(
            move |from: &NodeId, bytes: &[u8]| match codec.decode(bytes) {
                Err(_) => Delivery::Undecodable,
                Ok(m) if !allow(from, &m) => Delivery::Denied,
                Ok(m) => match addr.try_send(m) {
                    Ok(()) => Delivery::Delivered,
                    Err(SendError::Full(_)) => Delivery::Full,
                    Err(SendError::Closed(_)) => Delivery::Closed,
                },
            },
        );
        atomically_blocking(|tx| {
            self.inner
                .routes
                .insert(tx, name.to_string(), Arc::clone(&route))
        });
    }

    /// Make `addr` answer questions from other nodes as `name`. A question arrives as a `Q` (decoded with `question`); `make` turns it and a [`Reply`] into the actor's
    /// message; what the actor answers is encoded with `answer` and sent back, with the same delivery guarantees as any message. A question that was sent twice is
    /// asked once. Replaces what was exposed under that name.
    pub fn expose_ask<M, Q, R>(
        &self,
        name: &str,
        addr: &Addr<M>,
        question: impl Codec<Q>,
        answer: impl Codec<R>,
        make: impl Fn(Q, Reply<R>) -> M + Send + Sync + 'static,
    ) where
        M: Send + 'static,
        Q: Send + 'static,
        R: Send + 'static,
    {
        self.expose_ask_if(name, addr, question, answer, |_, _| true, make);
    }

    /// [`expose_ask`](Self::expose_ask), where `allow(asker, &question)` decides for each question whether that node may ask it (a coordinator: a node may ask about
    /// itself and not about others). A refused question never reaches the actor, is counted in [`NodeStats::denied`], and the asker is told at once
    /// ([`RemoteAskError::Denied`]) instead of waiting out its time. Who the asker is can be trusted only as far as the transport makes it so: see
    /// [`expose_if`](Self::expose_if).
    pub fn expose_ask_if<M, Q, R>(
        &self,
        name: &str,
        addr: &Addr<M>,
        question: impl Codec<Q>,
        answer: impl Codec<R>,
        allow: impl Fn(&NodeId, &Q) -> bool + Send + Sync + 'static,
        make: impl Fn(Q, Reply<R>) -> M + Send + Sync + 'static,
    ) where
        M: Send + 'static,
        Q: Send + 'static,
        R: Send + 'static,
    {
        let addr = addr.clone();
        let answer = Arc::new(answer);
        // weak: the route lives inside the node, and must not keep it alive
        let node: Weak<Inner<T>> = Arc::downgrade(&self.inner);
        let route: Route = Arc::new(move |from: &NodeId, bytes: &[u8]| {
            // the asker's token (its session and the question's number) is sent back as it came
            let Some((id, body)) = bytes.split_first_chunk::<TOKEN>() else {
                return Delivery::Undecodable;
            };
            let Ok(q) = question.decode(body) else {
                return Delivery::Undecodable;
            };
            if !allow(from, &q) {
                // told at once, so the asker need not wait out its time
                let (node, from, id) = (node.clone(), from.clone(), *id);
                tokio::spawn(async move {
                    let mut payload = id.to_vec();
                    payload.push(2);
                    if let Some(inner) = node.upgrade() {
                        let _ = Node { inner }
                            .post(&from, REPLY_ROUTE, payload, Keep::No)
                            .await;
                    }
                });
                return Delivery::Denied;
            }
            let (reply, answered) = Reply::channel();
            match addr.try_send(make(q, reply)) {
                Ok(()) => {}
                Err(SendError::Full(_)) => return Delivery::Full,
                Err(SendError::Closed(_)) => return Delivery::Closed,
            }
            let (node, answer, from, id) = (node.clone(), Arc::clone(&answer), from.clone(), *id);
            tokio::spawn(async move {
                let mut payload = id.to_vec();
                match answered.await {
                    Ok(r) => {
                        payload.push(1);
                        payload.extend(answer.encode(&r));
                    }
                    // the actor dropped the reply (or crashed): say so, the asker need not wait out its time
                    Err(_) => payload.push(0),
                }
                if let Some(inner) = node.upgrade() {
                    let _ = Node { inner }
                        .post(&from, REPLY_ROUTE, payload, Keep::No)
                        .await;
                }
            });
            Delivery::Delivered
        });
        atomically_blocking(|tx| {
            self.inner
                .routes
                .insert(tx, name.to_string(), Arc::clone(&route))
        });
    }

    /// A way to ask actor `actor` of node `peer` (exposed there with [`expose_ask`](Self::expose_ask)): questions are encoded with `question`, answers decoded with `answer`.
    #[must_use]
    pub fn remote_ask<Q, R>(
        &self,
        peer: &NodeId,
        actor: &str,
        question: impl Codec<Q>,
        answer: impl Codec<R>,
    ) -> Asker<T, Q, R>
    where
        Q: 'static,
        R: 'static,
    {
        Asker {
            node: self.clone(),
            peer: peer.clone(),
            actor: actor.to_string(),
            question: Arc::new(question),
            answer: Arc::new(answer),
        }
    }

    /// Number `payload` for `actor` of `peer`, put it in the outbox and start delivering it. Waits first if too many messages are outstanding.
    async fn post(
        &self,
        peer: &NodeId,
        actor: &str,
        payload: Vec<u8>,
        keep: Keep,
    ) -> Result<watch::Receiver<Status>, RemoteError> {
        let inner = &self.inner;
        let permit = Arc::clone(&inner.room)
            .acquire_owned()
            .await
            .map_err(|_| RemoteError::Closed)?;
        // written down before it is sent: what was sent can always be sent again
        let journal = match (keep, &inner.config.journal) {
            (Keep::Written(id), _) => Some(id),
            (Keep::Write, Some(journal)) => {
                let entry = Entry {
                    peer: peer.clone(),
                    actor: actor.to_string(),
                    payload,
                };
                let id = journal.append(&entry).map_err(|e| {
                    bump(&inner.counters.journal_errors);
                    RemoteError::Journal(e.to_string())
                })?;
                return self.posted(entry.payload, peer, actor, Some(id), permit);
            }
            _ => None,
        };
        self.posted(payload, peer, actor, journal, permit)
    }

    /// The second half of [`post`](Self::post): number the message and start delivering it.
    fn posted(
        &self,
        payload: Vec<u8>,
        peer: &NodeId,
        actor: &str,
        journal: Option<u64>,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<watch::Receiver<Status>, RemoteError> {
        let inner = &self.inner;
        let (status_tx, status_rx) = watch::channel(Status::InFlight);
        let pending = Pending {
            status: Arc::new(status_tx),
            journal,
        };
        let peer = peer.clone();
        // the number is taken and the message put in the outbox in one step: the numbers towards a node have no holes
        let seq = atomically_blocking(|tx| {
            let mut out = inner.peers.get(tx, &peer)?.unwrap_or_else(Outgoing::new);
            let seq = out.next;
            out.next += 1;
            inner.peers.insert(tx, peer.clone(), out)?;
            inner
                .outbox
                .insert(tx, (peer.clone(), seq), pending.clone())?;
            Ok(seq)
        });
        let frame = Frame::data(inner.session, seq, actor, payload);
        bump(&inner.counters.sent);
        let node = self.clone();
        tokio::spawn(async move {
            node.deliver(peer, frame, pending).await;
            drop(permit);
        });
        Ok(status_rx)
    }

    /// An answer to a question this node asked. Taken only from the node the question was put to, and only for a question of this life of the node: a
    /// third node cannot answer in its place by guessing the number, and an answer to a question of an earlier life cannot land on a new one.
    fn on_reply(&self, from: &NodeId, bytes: &[u8]) {
        let Some((token, rest)) = bytes.split_first_chunk::<TOKEN>() else {
            return;
        };
        let (session, id) = token.split_at(8);
        if session != self.inner.session.to_le_bytes() {
            return;
        }
        let id = u64::from_le_bytes(id.try_into().unwrap_or_default());
        let answer = match rest.split_first() {
            Some((1, body)) => Answered::Reply(Arc::from(body)),
            Some((2, _)) => Answered::Denied,
            _ => Answered::NoReply,
        };
        let waiting = atomically_blocking(|tx| {
            match self.inner.asks.get(tx, &id)? {
                Some((asked, _)) if asked == *from => self.inner.asks.remove(tx, &id),
                // not there (the asker stopped waiting), or not this node's to answer
                _ => Ok(None),
            }
        });
        if let Some((_, waiting)) = waiting {
            waiting.send_replace(answer);
        }
    }

    /// An address for actor `actor` of node `peer`, encoding with `codec`.
    #[must_use]
    pub fn remote<M, C>(&self, peer: &NodeId, actor: &str, codec: C) -> Remote<T, M>
    where
        M: Send + 'static,
        C: Codec<M>,
    {
        Remote {
            node: self.clone(),
            peer: peer.clone(),
            actor: actor.to_string(),
            codec: Arc::new(codec),
        }
    }

    /// Start receiving: a task reads frames from the transport, delivers messages to the exposed actors and handles acknowledgements. It stops when the returned handle is
    /// stopped or dropped, or when the transport ends.
    #[must_use]
    pub fn start(&self) -> NodeHandle {
        let node = self.clone();
        let task = tokio::spawn(async move {
            loop {
                match node.inner.transport.receive().await {
                    Ok(Some((from, bytes))) => node.on_frame(&from, &bytes).await,
                    Ok(None) => break,
                    Err(_) => {
                        bump(&node.inner.counters.transport_errors);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        });
        NodeHandle { task }
    }

    async fn on_frame(&self, from: &NodeId, bytes: &[u8]) {
        let inner = &self.inner;
        if bytes.len() > inner.config.max_frame_bytes
            || inner
                .config
                .accept_from
                .as_ref()
                .is_some_and(|allowed| !allowed.contains(from))
        {
            bump(&inner.counters.refused);
            return;
        }
        let Ok(frame) = Frame::decode(bytes) else {
            bump(&inner.counters.bad_frames);
            return;
        };
        match frame.kind {
            Kind::Ack => self.on_ack(from, &frame),
            Kind::Data => self.on_data(from, frame).await,
        }
    }

    /// Take a message out of the outbox: it is acknowledged or given up on. `None` when someone else already did.
    fn finish(&self, key: &(NodeId, u64)) -> Option<Pending> {
        let inner = &self.inner;
        let finished = atomically_blocking(|tx| {
            let Some(pending) = inner.outbox.remove(tx, key)? else {
                return Ok(None);
            };
            inner.peers.update(tx, &key.0, |mut out| {
                out.done.mark(key.1);
                out
            })?;
            Ok(Some(pending))
        });
        // delivered, or given up on: either way it is not to be sent again after a restart
        if let (Some(journal), Some(id)) = (
            &inner.config.journal,
            finished.as_ref().and_then(|p| p.journal),
        ) && journal.remove(id).is_err()
        {
            bump(&inner.counters.journal_errors);
        }
        finished
    }

    /// Send again what an earlier life of this node wrote to its journal and did not see delivered; how many messages that is. Call it once, after
    /// [`start`](Self::start). A message the earlier life delivered without learning of it arrives a second time.
    ///
    /// # Errors
    ///
    /// The journal could not be read, or the node is shut down.
    pub async fn recover(&self) -> std::io::Result<usize> {
        let Some(journal) = &self.inner.config.journal else {
            return Ok(0);
        };
        let pending = journal.pending()?;
        let n = pending.len();
        for (id, entry) in pending {
            self.post(&entry.peer, &entry.actor, entry.payload, Keep::Written(id))
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))?;
        }
        Ok(n)
    }

    /// The lowest number still being delivered to `peer`.
    fn low(&self, peer: &NodeId) -> u64 {
        atomically_blocking(|tx| self.inner.peers.get(tx, peer)).map_or(1, |out| out.low())
    }

    fn on_ack(&self, from: &NodeId, frame: &Frame) {
        let inner = &self.inner;
        if frame.session != inner.session {
            return; // an ack for a message of an earlier life of this node
        }
        if let Some(p) = self.finish(&(from.clone(), frame.seq)) {
            bump(&inner.counters.acked);
            p.status.send_replace(Status::Acked);
        }
    }

    /// What an actor name leads to: the answer to a question this node asked, or an exposed actor.
    fn route(&self, actor: &str) -> Option<Route> {
        if actor == REPLY_ROUTE {
            let node = self.clone();
            return Some(Arc::new(move |from: &NodeId, bytes: &[u8]| {
                node.on_reply(from, bytes);
                Delivery::Delivered
            }));
        }
        atomically_blocking(|tx| self.inner.routes.get(tx, &actor.to_string()))
    }

    /// Give one frame to its actor; whether it is dealt with (in the mailbox, or never deliverable because it does not decode).
    fn hand_over(&self, from: &NodeId, frame: &Frame, route: &Route) -> bool {
        let counters = &self.inner.counters;
        match route(from, &frame.payload) {
            Delivery::Delivered => bump(&counters.received),
            Delivery::Undecodable => bump(&counters.undecodable),
            Delivery::Denied => bump(&counters.denied),
            Delivery::Full | Delivery::Closed => {
                // not in a mailbox: say nothing, the sender will try again
                bump(&counters.backpressure);
                return false;
            }
        }
        true
    }

    async fn on_data(&self, from: &NodeId, frame: Frame) {
        let inner = &self.inner;
        let Some(route) = self.route(&frame.actor) else {
            bump(&inner.counters.unrouted);
            return;
        };
        // frames are handled one at a time (by the receiving task), so reading and writing what was seen in two steps is safe
        let known = atomically_blocking(|tx| inner.seen.get(tx, from));
        let mut seen = match known {
            Some(s) if s.session == frame.session => s,
            Some(s) if s.session > frame.session => {
                // a late frame of an earlier life of the sender: it must not wipe what is known of the present one
                bump(&inner.counters.stale);
                return;
            }
            Some(_) => Seen::new(frame.session),
            None => {
                // one sender more to remember: only while there is room
                if atomically_blocking(|tx| inner.seen.len(tx)) >= inner.config.max_senders {
                    bump(&inner.counters.refused);
                    return;
                }
                Seen::new(frame.session)
            }
        };
        seen.finished_below(frame.low);
        let remember = |seen: &Seen| {
            atomically_blocking(|tx| inner.seen.insert(tx, from.clone(), seen.clone()))
        };
        if seen.contains(frame.seq) {
            remember(&seen);
            bump(&inner.counters.duplicates);
            self.ack(from, &frame).await;
            return;
        }
        if inner.config.ordered {
            self.in_order(from, frame, seen).await;
            return;
        }
        if !seen.has_room_for(frame.seq, inner.config.dedupe_window) {
            // taking it would mean forgetting a number: say nothing, the sender will try again when the missing one has come or was given up on
            remember(&seen);
            bump(&inner.counters.backpressure);
            return;
        }
        if self.hand_over(from, &frame, &route) {
            seen.mark(frame.seq);
            remember(&seen);
            self.ack(from, &frame).await;
        } else {
            remember(&seen);
        }
    }

    /// Ordered delivery of a frame not seen before: it waits with the others that came ahead of their turn, and whatever is next in line is handed over, one
    /// after the other, each acknowledged as it goes. A frame is acknowledged only once it is in a mailbox, so one that waits here is sent again meanwhile.
    async fn in_order(&self, from: &NodeId, frame: Frame, mut seen: Seen) {
        let inner = &self.inner;
        let is_next = frame.seq == seen.floor + 1;
        if !seen.held.contains_key(&frame.seq) {
            // the next in line always has a place; the others only while there is room
            if is_next || seen.held.len() < inner.config.dedupe_window {
                seen.held.insert(frame.seq, Arc::new(frame));
            } else {
                bump(&inner.counters.backpressure);
            }
        }
        let mut handed = Vec::new();
        while let Some(next) = seen.held.get(&(seen.floor + 1)).cloned() {
            let delivered = self
                .route(&next.actor)
                .is_some_and(|route| self.hand_over(from, &next, &route));
            if !delivered {
                break;
            }
            seen.held.remove(&next.seq);
            seen.floor = next.seq;
            handed.push(next);
        }
        atomically_blocking(|tx| inner.seen.insert(tx, from.clone(), seen.clone()));
        for frame in handed {
            self.ack(from, &frame).await;
        }
    }

    async fn ack(&self, to: &NodeId, frame: &Frame) {
        let ack = Frame::ack(frame.session, frame.seq).encode();
        if self.inner.transport.send(to, ack).await.is_err() {
            bump(&self.inner.counters.transport_errors);
        }
    }

    /// Keep sending one message until it is acknowledged or the schedule ends.
    async fn deliver(&self, peer: NodeId, mut frame: Frame, pending: Pending) {
        let inner = &self.inner;
        let mut step = inner.config.resend.start();
        let mut status = pending.status.subscribe();
        let mut first = true;
        let mut last_delay = None;
        loop {
            if !first {
                bump(&inner.counters.resent);
            }
            first = false;
            // each send says anew how far the sender has got, so the receiver's memory follows
            frame.low = self.low(&peer);
            let bytes = frame.encode();
            if inner.transport.send(&peer, bytes).await.is_err() {
                bump(&inner.counters.transport_errors);
            }
            // the schedule is over: the send just made still gets the time of the last delay for its acknowledgement
            let (delay, is_last) = match (step(&()), last_delay) {
                (Some(d), _) => (d, false),
                (None, Some(d)) => (d, true),
                (None, None) => break,
            };
            last_delay = Some(delay);
            tokio::select! {
                () = tokio::time::sleep(delay) => {}
                changed = status.changed() => {
                    if changed.is_err() || *status.borrow() != Status::InFlight {
                        return;
                    }
                }
            }
            if *status.borrow() != Status::InFlight {
                return;
            }
            if is_last {
                break;
            }
        }
        // one last look, then give up
        if self.finish(&(peer.clone(), frame.seq)).is_some() {
            bump(&inner.counters.undelivered);
            pending.status.send_replace(Status::Undelivered);
            if let Some(f) = &inner.config.on_undelivered {
                f(&Undelivered {
                    to: peer,
                    actor: frame.actor,
                    seq: frame.seq,
                });
            }
        }
    }
}

/// A running node: its receiving task. Dropping it stops receiving.
#[derive(Debug)]
pub struct NodeHandle {
    task: tokio::task::JoinHandle<()>,
}

impl NodeHandle {
    /// Stop receiving.
    pub fn stop(&self) {
        self.task.abort();
    }

    /// Whether the receiving task is still running.
    #[must_use]
    pub fn is_running(&self) -> bool {
        !self.task.is_finished()
    }
}

impl Drop for NodeHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The address of an actor on another node.
pub struct Remote<T: Transport, M> {
    node: Node<T>,
    peer: NodeId,
    actor: String,
    codec: Arc<dyn Codec<M>>,
}

impl<T: Transport, M> Clone for Remote<T, M> {
    fn clone(&self) -> Self {
        Self {
            node: self.node.clone(),
            peer: self.peer.clone(),
            actor: self.actor.clone(),
            codec: Arc::clone(&self.codec),
        }
    }
}

impl<T: Transport, M> std::fmt::Debug for Remote<T, M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Remote")
            .field("peer", &self.peer)
            .field("actor", &self.actor)
            .finish_non_exhaustive()
    }
}

impl<T: Transport, M: Send + 'static> Remote<T, M> {
    /// Send `message`: encode it, number it, and keep sending it until the receiver acknowledges it (or the schedule runs out). Returns as soon as it is queued for sending; waits
    /// first if [`NodeConfig::max_outstanding`] messages are already waiting for their acknowledgement.
    ///
    /// # Errors
    ///
    /// [`RemoteError::Closed`] if the node is shut down.
    pub async fn send(&self, message: &M) -> Result<(), RemoteError> {
        self.send_inner(message).await.map(drop)
    }

    /// [`send`](Self::send), then wait until the message is acknowledged or given up on.
    ///
    /// # Errors
    ///
    /// [`RemoteError::Closed`] if the node is shut down.
    pub async fn send_confirmed(&self, message: &M) -> Result<Confirmation, RemoteError> {
        let mut status = self.send_inner(message).await?;
        loop {
            match *status.borrow_and_update() {
                Status::Acked => return Ok(Confirmation::Delivered),
                Status::Undelivered => return Ok(Confirmation::Undelivered),
                Status::InFlight => {}
            }
            if status.changed().await.is_err() {
                return Ok(Confirmation::Undelivered);
            }
        }
    }

    async fn send_inner(&self, message: &M) -> Result<watch::Receiver<Status>, RemoteError> {
        self.node
            .post(
                &self.peer,
                &self.actor,
                self.codec.encode(message),
                Keep::Write,
            )
            .await
    }
}

/// Why a remote question got no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteAskError {
    /// This node is shut down.
    Closed,
    /// The question was given up on: no acknowledgement within the schedule.
    Undelivered,
    /// The actor took the question and dropped the reply without answering (or crashed on it).
    NoReply,
    /// No answer within the time allowed. The question may still be answered later; that answer is dropped.
    TimedOut,
    /// An answer came and did not decode.
    Undecodable(CodecError),
    /// The node asked refused the question: the authorizer of the exposed name ([`Node::expose_ask_if`]) said this node may not ask it.
    Denied,
}

impl std::fmt::Display for RemoteAskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => f.write_str("the node is shut down"),
            Self::Undelivered => f.write_str("the question was not delivered"),
            Self::NoReply => f.write_str("the actor did not answer"),
            Self::TimedOut => f.write_str("no answer in time"),
            Self::Denied => f.write_str("the question was refused"),
            Self::Undecodable(e) => write!(f, "the answer: {e}"),
        }
    }
}

impl std::error::Error for RemoteAskError {}

/// A way to ask an actor on another node. Made by [`Node::remote_ask`].
pub struct Asker<T: Transport, Q, R> {
    node: Node<T>,
    peer: NodeId,
    actor: String,
    question: Arc<dyn Codec<Q>>,
    answer: Arc<dyn Codec<R>>,
}

impl<T: Transport, Q, R> Clone for Asker<T, Q, R> {
    fn clone(&self) -> Self {
        Self {
            node: self.node.clone(),
            peer: self.peer.clone(),
            actor: self.actor.clone(),
            question: Arc::clone(&self.question),
            answer: Arc::clone(&self.answer),
        }
    }
}

impl<T: Transport, Q, R> std::fmt::Debug for Asker<T, Q, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Asker")
            .field("peer", &self.peer)
            .field("actor", &self.actor)
            .finish_non_exhaustive()
    }
}

/// Takes a question out of the node's books when the asker is done with it, however that came about (an answer, an error, a drop).
struct Forget<'a, T: Transport> {
    node: &'a Node<T>,
    id: u64,
}

impl<T: Transport> Drop for Forget<'_, T> {
    fn drop(&mut self) {
        atomically_blocking(|tx| self.node.inner.asks.remove(tx, &self.id));
    }
}

impl<T: Transport, Q: 'static, R: 'static> Asker<T, Q, R> {
    /// Ask `question` and wait up to `wait` for the answer. The question is delivered like any message (resent until acknowledged, asked once); so is the answer.
    ///
    /// # Errors
    ///
    /// A [`RemoteAskError`]: see its variants.
    pub async fn ask(&self, question: &Q, wait: Duration) -> Result<R, RemoteAskError> {
        let inner = &self.node.inner;
        let id = inner.next_ask.fetch_add(1, Ordering::Relaxed);
        let (answer_tx, mut answer_rx) = watch::channel(Answered::Waiting);
        let answer_tx = Arc::new(answer_tx);
        atomically_blocking(|tx| {
            inner
                .asks
                .insert(tx, id, (self.peer.clone(), Arc::clone(&answer_tx)))
        });
        let _forget = Forget {
            node: &self.node,
            id,
        };
        let mut payload = inner.session.to_le_bytes().to_vec();
        payload.extend(id.to_le_bytes());
        payload.extend(self.question.encode(question));
        let answered = async {
            let mut delivery = self
                .node
                .post(&self.peer, &self.actor, payload, Keep::No)
                .await
                .map_err(|_| RemoteAskError::Closed)?;
            let mut delivering = true;
            loop {
                let now = answer_rx.borrow_and_update().clone();
                match now {
                    Answered::Reply(bytes) => return Ok(bytes),
                    Answered::NoReply => return Err(RemoteAskError::NoReply),
                    Answered::Denied => return Err(RemoteAskError::Denied),
                    Answered::Waiting => {}
                }
                tokio::select! {
                    changed = answer_rx.changed() => {
                        if changed.is_err() {
                            return Err(RemoteAskError::NoReply);
                        }
                    }
                    changed = delivery.changed(), if delivering => {
                        match (changed.is_ok(), *delivery.borrow()) {
                            (true, Status::Undelivered) => return Err(RemoteAskError::Undelivered),
                            (true, Status::InFlight) => {}
                            // acknowledged (or nothing more to hear): only the answer is awaited now
                            _ => delivering = false,
                        }
                    }
                }
            }
        };
        let bytes = tokio::time::timeout(wait, answered)
            .await
            .map_err(|_| RemoteAskError::TimedOut)??;
        self.answer
            .decode(&bytes)
            .map_err(RemoteAskError::Undecodable)
    }
}

#[cfg(test)]
mod tests {
    use super::{Outgoing, Seen};

    #[test]
    fn the_contiguous_run_collapses_into_the_floor() {
        let mut s = Seen::new(1);
        for n in [1, 2, 3] {
            s.mark(n);
        }
        assert_eq!((s.floor, s.above.len()), (3, 0));
        assert!(s.contains(2) && !s.contains(4));
    }

    #[test]
    fn a_number_ahead_of_a_gap_is_remembered_and_absorbed_when_the_gap_fills() {
        let mut s = Seen::new(1);
        s.mark(1);
        s.mark(3);
        s.mark(4);
        assert_eq!(
            (s.floor, s.above.iter().copied().collect::<Vec<_>>()),
            (1, vec![3, 4])
        );
        assert!(s.contains(3) && !s.contains(2));
        s.mark(2);
        assert_eq!((s.floor, s.above.len()), (4, 0));
    }

    #[test]
    fn marking_an_old_number_again_changes_nothing() {
        let mut s = Seen::new(1);
        s.mark(1);
        s.mark(2);
        s.mark(1);
        assert_eq!((s.floor, s.above.len()), (2, 0));
    }

    #[test]
    fn a_full_window_has_room_only_for_the_next_of_the_run_and_never_calls_a_missing_number_seen() {
        let mut s = Seen::new(1);
        // 1 is missing; 2, 3 and 4 came
        for n in [2, 3, 4] {
            assert!(s.has_room_for(n, 3));
            s.mark(n);
        }
        assert!(!s.has_room_for(5, 3), "a fourth number beyond the run");
        assert!(!s.contains(1), "the missing one is still missing");
        assert!(s.has_room_for(1, 3), "and is always welcome");
        s.mark(1);
        assert_eq!((s.floor, s.above.len()), (4, 0));
        assert!(s.has_room_for(6, 3));
    }

    #[test]
    fn what_the_sender_calls_finished_is_forgotten_one_by_one_and_known_as_a_whole() {
        let mut s = Seen::new(1);
        for n in [2, 4, 5, 9] {
            s.mark(n);
        }
        // 1 and 3 were given up on: the sender is at 6 now
        s.finished_below(6);
        assert_eq!(
            (s.floor, s.above.iter().copied().collect::<Vec<_>>()),
            (5, vec![9])
        );
        assert!(
            s.contains(1) && s.contains(3),
            "finished: not to be delivered late"
        );
        // an older frame says less: nothing goes back
        s.finished_below(2);
        s.finished_below(0);
        assert_eq!(s.floor, 5);
        // and the run goes on through what was held
        s.finished_below(9);
        assert_eq!((s.floor, s.above.len()), (9, 0));
    }

    #[test]
    fn a_sender_reports_the_first_number_that_is_not_finished() {
        let mut out = Outgoing::new();
        assert_eq!(out.low(), 1);
        out.next = 6;
        // 2 and 3 are acknowledged, 1 is still being sent
        out.done.mark(2);
        out.done.mark(3);
        assert_eq!(out.low(), 1);
        out.done.mark(1);
        assert_eq!(out.low(), 4);
        out.done.mark(5);
        out.done.mark(4);
        assert_eq!((out.low(), out.done.above.len()), (6, 0));
    }
}
