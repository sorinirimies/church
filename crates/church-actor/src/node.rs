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

use crate::actor::{Addr, SendError};
use crate::transport::Transport;
use crate::wire::{Codec, Frame, Kind, NodeId};
use church_schedule::Schedule;
use church_stm::{TMap, atomically_blocking};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteError {
    /// The node is shutting down (its limit on outstanding messages was closed).
    Closed,
}

impl std::fmt::Display for RemoteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the node is shut down")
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
}

impl std::fmt::Debug for NodeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeConfig")
            .field("max_outstanding", &self.max_outstanding)
            .field("dedupe_window", &self.dedupe_window)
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
    /// Messages that arrived but did not decode (acknowledged and dropped).
    pub undecodable: u64,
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
    undecodable: AtomicU64,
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
}

type Route = Arc<dyn Fn(&[u8]) -> Delivery + Send + Sync>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    InFlight,
    Acked,
    Undelivered,
}

#[derive(Clone)]
struct Pending {
    status: Arc<watch::Sender<Status>>,
}

/// What a sender keeps for one receiving node.
#[derive(Clone)]
struct Outgoing {
    /// The number of the next message to that node.
    next: u64,
    /// The numbers still being delivered.
    open: BTreeSet<u64>,
}

impl Outgoing {
    /// The lowest number still being delivered: every lower one is finished.
    fn low(&self) -> u64 {
        self.open.first().copied().unwrap_or(self.next)
    }
}

/// What a receiver remembers of one sender: the contiguous run of numbers seen (everything up to `floor`), and the ones seen beyond it.
#[derive(Clone)]
struct Seen {
    session: u64,
    floor: u64,
    above: BTreeSet<u64>,
}

impl Seen {
    fn new(session: u64) -> Self {
        Self {
            session,
            floor: 0,
            above: BTreeSet::new(),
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
            undecodable: get(&c.undecodable),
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
        let addr = addr.clone();
        let route: Route = Arc::new(move |bytes: &[u8]| match codec.decode(bytes) {
            Err(_) => Delivery::Undecodable,
            Ok(m) => match addr.try_send(m) {
                Ok(()) => Delivery::Delivered,
                Err(SendError::Full(_)) => Delivery::Full,
                Err(SendError::Closed(_)) => Delivery::Closed,
            },
        });
        atomically_blocking(|tx| {
            self.inner
                .routes
                .insert(tx, name.to_string(), Arc::clone(&route))
        });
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
        atomically_blocking(|tx| {
            let Some(pending) = inner.outbox.remove(tx, key)? else {
                return Ok(None);
            };
            inner.peers.update(tx, &key.0, |mut out| {
                out.open.remove(&key.1);
                out
            })?;
            Ok(Some(pending))
        })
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

    async fn on_data(&self, from: &NodeId, frame: Frame) {
        let inner = &self.inner;
        let route = atomically_blocking(|tx| inner.routes.get(tx, &frame.actor));
        let Some(route) = route else {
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
            _ => Seen::new(frame.session),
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
        if !seen.has_room_for(frame.seq, inner.config.dedupe_window) {
            // taking it would mean forgetting a number: say nothing, the sender will try again when the missing one has come or was given up on
            remember(&seen);
            bump(&inner.counters.backpressure);
            return;
        }
        match route(&frame.payload) {
            Delivery::Delivered => bump(&inner.counters.received),
            Delivery::Undecodable => bump(&inner.counters.undecodable),
            Delivery::Full | Delivery::Closed => {
                // not in a mailbox: say nothing, the sender will try again
                remember(&seen);
                bump(&inner.counters.backpressure);
                return;
            }
        }
        seen.mark(frame.seq);
        remember(&seen);
        self.ack(from, &frame).await;
    }

    async fn ack(&self, to: &NodeId, frame: &Frame) {
        let ack = Frame::ack(frame.session, frame.seq).encode();
        if self.inner.transport.send(to, ack).await.is_err() {
            bump(&self.inner.counters.transport_errors);
        }
    }

    /// Keep sending one message until it is acknowledged or the schedule ends.
    async fn deliver(&self, peer: NodeId, frame: Frame, pending: Pending) {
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
            let bytes = frame.clone().with_low(self.low(&peer)).encode();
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
        let inner = &self.node.inner;
        let permit = Arc::clone(&inner.room)
            .acquire_owned()
            .await
            .map_err(|_| RemoteError::Closed)?;
        let payload = self.codec.encode(message);
        let (status_tx, status_rx) = watch::channel(Status::InFlight);
        let pending = Pending {
            status: Arc::new(status_tx),
        };
        let peer = self.peer.clone();
        // the number is taken and the message put in the outbox in one step: the numbers towards a node have no holes
        let seq = atomically_blocking(|tx| {
            let mut out = inner.peers.get(tx, &peer)?.unwrap_or(Outgoing {
                next: 1,
                open: BTreeSet::new(),
            });
            let seq = out.next;
            out.next += 1;
            out.open.insert(seq);
            inner.peers.insert(tx, peer.clone(), out)?;
            inner
                .outbox
                .insert(tx, (peer.clone(), seq), pending.clone())?;
            Ok(seq)
        });
        let frame = Frame::data(inner.session, seq, &self.actor, payload);
        bump(&inner.counters.sent);
        let node = self.node.clone();
        tokio::spawn(async move {
            node.deliver(peer, frame, pending).await;
            drop(permit);
        });
        Ok(status_rx)
    }
}

#[cfg(test)]
mod tests {
    use super::{Outgoing, Seen};
    use std::collections::BTreeSet;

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
    fn the_lowest_open_number_is_what_a_sender_reports_and_the_next_one_when_none_is_open() {
        let mut out = Outgoing {
            next: 1,
            open: BTreeSet::new(),
        };
        assert_eq!(out.low(), 1);
        out.open.extend([3, 5]);
        out.next = 6;
        assert_eq!(out.low(), 3);
        out.open.clear();
        assert_eq!(out.low(), 6);
    }
}
