//! A node: the runtime that makes an actor on one machine reachable from another, over any [`Transport`].
//!
//! **Delivery is at-least-once with de-duplication.** A sender numbers each message (per receiving node, within a session of its own), keeps it until the receiver acknowledges it,
//! and sends it again on a schedule meanwhile. The receiver acknowledges a message once it is in the actor's mailbox, and remembers which numbers it has seen, so a message that was
//! sent twice (the ack was lost, the network duplicated it) reaches the actor once. A full mailbox is not acknowledged, so the sender backs off and tries again: back-pressure
//! crosses the network. A message the sender gives up on (its schedule ran out) is counted and handed to [`NodeConfig::on_undelivered`].
//!
//! What it does **not** promise: ordering while frames are lost (a message may overtake an earlier one that is being resent), and survival of a restart of the sender (the outbox
//! is in memory). It is not a distributed transaction: nothing here makes two nodes agree.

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
    /// When to send a message again while it is not acknowledged: one delay per resend; when the schedule ends the message is given up on. Default: 50 ms doubling to 2 s, 30 resends.
    pub resend: Schedule<()>,
    /// How many sent messages may wait for their acknowledgement; a further send waits for one to finish. Default 1 024.
    pub max_outstanding: usize,
    /// How many out-of-order message numbers per sender the receiver remembers beyond the contiguous run. Default 4 096.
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
    /// Frames refused because the actor's mailbox was full (not acknowledged).
    pub backpressure: u64,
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

/// What a receiver remembers of one sender: the contiguous run of numbers seen, and the ones seen beyond it.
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

    fn mark(&mut self, seq: u64, window: usize) {
        if seq == self.floor + 1 {
            self.floor = seq;
        } else if seq > self.floor {
            self.above.insert(seq);
        }
        self.absorb();
        // too many gaps: forget the oldest one (a message given up on leaves one for good)
        while self.above.len() > window {
            if let Some(lowest) = self.above.pop_first() {
                self.floor = lowest;
                self.absorb();
            }
        }
    }
}

struct Inner<T> {
    id: NodeId,
    session: u64,
    transport: T,
    config: NodeConfig,
    next_seq: AtomicU64,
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

/// A process-unique-enough session number: the clock, mixed with a counter so two nodes started in the same nanosecond differ.
fn new_session() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
    nanos
        ^ COUNTER
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
            .rotate_left(17)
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
                next_seq: AtomicU64::new(1),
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

    fn on_ack(&self, from: &NodeId, frame: &Frame) {
        let inner = &self.inner;
        if frame.session != inner.session {
            return; // an ack for a message of an earlier life of this node
        }
        let key = (from.clone(), frame.seq);
        if let Some(p) = atomically_blocking(|tx| inner.outbox.remove(tx, &key)) {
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
        let window = inner.config.dedupe_window;
        let mut seen = atomically_blocking(|tx| inner.seen.get(tx, from))
            .filter(|s| s.session == frame.session)
            .unwrap_or_else(|| Seen::new(frame.session));
        if seen.contains(frame.seq) {
            bump(&inner.counters.duplicates);
            self.ack(from, &frame).await;
            return;
        }
        match route(&frame.payload) {
            Delivery::Delivered => bump(&inner.counters.received),
            Delivery::Undecodable => bump(&inner.counters.undecodable),
            Delivery::Full | Delivery::Closed => {
                // not in a mailbox: say nothing, the sender will try again
                bump(&inner.counters.backpressure);
                return;
            }
        }
        seen.mark(frame.seq, window);
        atomically_blocking(|tx| inner.seen.insert(tx, from.clone(), seen.clone()));
        self.ack(from, &frame).await;
    }

    async fn ack(&self, to: &NodeId, frame: &Frame) {
        let ack = Frame::ack(frame.session, frame.seq).encode();
        if self.inner.transport.send(to, ack).await.is_err() {
            bump(&self.inner.counters.transport_errors);
        }
    }

    /// Keep sending one message until it is acknowledged or the schedule ends.
    async fn deliver(
        &self,
        peer: NodeId,
        seq: u64,
        frame: Vec<u8>,
        pending: Pending,
        actor: String,
    ) {
        let inner = &self.inner;
        let mut step = inner.config.resend.start();
        let mut status = pending.status.subscribe();
        let mut first = true;
        loop {
            if !first {
                bump(&inner.counters.resent);
            }
            first = false;
            if inner.transport.send(&peer, frame.clone()).await.is_err() {
                bump(&inner.counters.transport_errors);
            }
            let Some(delay) = step(&()) else {
                break;
            };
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
        }
        // the schedule is over: one last look, then give up
        let key = (peer.clone(), seq);
        if atomically_blocking(|tx| inner.outbox.remove(tx, &key)).is_some() {
            bump(&inner.counters.undelivered);
            pending.status.send_replace(Status::Undelivered);
            if let Some(f) = &inner.config.on_undelivered {
                f(&Undelivered {
                    to: peer,
                    actor,
                    seq,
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
        let seq = inner.next_seq.fetch_add(1, Ordering::Relaxed);
        let frame =
            Frame::data(inner.session, seq, &self.actor, self.codec.encode(message)).encode();
        let (status_tx, status_rx) = watch::channel(Status::InFlight);
        let pending = Pending {
            status: Arc::new(status_tx),
        };
        let key = (self.peer.clone(), seq);
        atomically_blocking(|tx| inner.outbox.insert(tx, key.clone(), pending.clone()));
        bump(&inner.counters.sent);
        let node = self.node.clone();
        let (peer, actor) = (self.peer.clone(), self.actor.clone());
        tokio::spawn(async move {
            node.deliver(peer, seq, frame, pending, actor).await;
            drop(permit);
        });
        Ok(status_rx)
    }
}

#[cfg(test)]
mod tests {
    use super::Seen;

    #[test]
    fn the_contiguous_run_collapses_into_the_floor() {
        let mut s = Seen::new(1);
        for n in [1, 2, 3] {
            s.mark(n, 8);
        }
        assert_eq!((s.floor, s.above.len()), (3, 0));
        assert!(s.contains(2) && !s.contains(4));
    }

    #[test]
    fn a_number_ahead_of_a_gap_is_remembered_and_absorbed_when_the_gap_fills() {
        let mut s = Seen::new(1);
        s.mark(1, 8);
        s.mark(3, 8);
        s.mark(4, 8);
        assert_eq!(
            (s.floor, s.above.iter().copied().collect::<Vec<_>>()),
            (1, vec![3, 4])
        );
        assert!(s.contains(3) && !s.contains(2));
        s.mark(2, 8);
        assert_eq!((s.floor, s.above.len()), (4, 0));
    }

    #[test]
    fn marking_an_old_number_again_changes_nothing() {
        let mut s = Seen::new(1);
        s.mark(1, 8);
        s.mark(2, 8);
        s.mark(1, 8);
        assert_eq!((s.floor, s.above.len()), (2, 0));
    }

    #[test]
    fn too_many_gaps_forget_the_oldest_so_the_memory_is_bounded() {
        let mut s = Seen::new(1);
        // 2, 4, 6, ... are seen, the odd ones never come (given up on): with a window of 3 the oldest gap is closed over
        for n in [2, 4, 6, 8] {
            s.mark(n, 3);
        }
        assert!(s.above.len() <= 3);
        assert!(
            s.floor >= 2,
            "the floor moved past the oldest gap: {}",
            s.floor
        );
        assert!(s.contains(2) && s.contains(8));
    }
}
