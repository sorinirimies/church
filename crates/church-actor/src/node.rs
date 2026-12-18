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
use crate::delivery::{Core, CoreConfig, Event, Inbox, Transmit, Verdict};
use crate::journal::{Entry, Journal};
use crate::transport::Transport;
use crate::wire::{Codec, CodecError, NodeId};
use church_schedule::Schedule;
use church_stm::{TMap, atomically_blocking};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, watch};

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
    /// The node is shutting down ([`Node::drain`]).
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
    /// Peers known to understand batched ACKs. Empty by default for compatibility with older peers.
    pub ack_batch_peers: HashSet<NodeId>,
    /// Where messages are written down until they are delivered, so that a node that stops and starts again still sends them ([`Node::recover`]). Applies to
    /// [`Remote::send`] and [`Remote::send_confirmed`]; questions and answers are not kept (whoever asked is gone with the node).
    pub journal: Option<Arc<dyn Journal>>,
    /// Where the receiver's memory of which messages it has seen is kept, so that a message acknowledged before a restart is not handed over again when its sender
    /// sends it once more ([`DedupeStore`](crate::DedupeStore)). Saved **before** the acknowledgement is sent. Off by default; see the module [`dedupe`](crate::DedupeStore) for what
    /// it narrows and what it cannot remove.
    pub dedupe_store: Option<Arc<dyn crate::DedupeStore>>,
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
            .field("dedupe_store", &self.dedupe_store.is_some())
            .finish_non_exhaustive()
    }
}

impl NodeConfig {
    /// The part of the settings the delivery core is given.
    fn core_config(&self) -> CoreConfig {
        CoreConfig {
            resend: self.resend.clone(),
            dedupe_window: self.dedupe_window,
            max_frame_bytes: self.max_frame_bytes,
            max_senders: self.max_senders,
            accept_from: self.accept_from.clone(),
            ordered: self.ordered,
        }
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
            ack_batch_peers: HashSet::new(),
            journal: None,
            dedupe_store: None,
        }
    }
}

/// Additional admission limits for a node.
#[derive(Debug, Clone, Copy)]
pub struct NodeLimits {
    /// Maximum concurrent remote questions, including those waiting to send. Zero refuses all asks.
    pub max_waiting_asks: usize,
}

impl Default for NodeLimits {
    fn default() -> Self {
        Self {
            max_waiting_asks: 4096,
        }
    }
}

/// Counters of a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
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
    /// Times the receiver's memory ([`NodeConfig::dedupe_store`]) could not be read, taken back or saved.
    pub dedupe_errors: u64,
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

/// The counters that are the node's own: the rest are the delivery core's.
#[derive(Default)]
struct Counters {
    journal_errors: AtomicU64,
    dedupe_errors: AtomicU64,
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
/// Every node accepts and acknowledges what is sent to this name and does nothing with it: what a [`Monitor`](crate::Monitor) sends to know a node is there.
pub(crate) const PING_ROUTE: &str = "\u{0}ping";
/// What follows an actor's name for the route of questions that carry a deadline ([`Asker::ask_by`]). A node that does not know it has no such route: such a question is
/// not acknowledged and the asker gives up at its deadline, rather than the question being read wrongly.
const BY: &str = "\u{0}by";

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
    /// The question arrived with no time left.
    Expired,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Status {
    InFlight,
    Acked,
    Undelivered,
}

/// What a message waits for: the state of its sending and where it is written down. Held until the core says how it ended.
struct Pending {
    status: Arc<watch::Sender<Status>>,
    /// Its number in the journal, when it is written down there.
    journal: Option<u64>,
    /// The place it takes among the messages allowed to be outstanding: given back when it ends.
    _permit: OwnedSemaphorePermit,
}

/// Whether a message is written to the journal.
pub(crate) enum Keep {
    /// Not at all (a question, an answer).
    No,
    /// Write it down now.
    Write,
    /// It is there already, under this number (a message recovered after a restart).
    Written(u64),
}

/// The delivery core, and whether a driver task is looking after its clock.
struct Shared {
    core: Core,
    dedupe_retries: HashSet<NodeId>,
    driver: bool,
}

struct Inner<T> {
    id: NodeId,
    session: u64,
    transport: T,
    config: NodeConfig,
    shared: Mutex<Shared>,
    /// Serializes persisted receive batches, even if `start` was called more than once.
    dedupe_write: tokio::sync::Mutex<()>,
    /// Time zero of the core's clock: the node's `now_ms` is the milliseconds since it, on tokio's clock (so a test that pauses time moves the node too).
    start: tokio::time::Instant,
    /// Wakes the driver when a deadline earlier than the one it sleeps to was set.
    wake: Notify,
    /// The messages in the core, by the token each was sent with.
    pending: Mutex<HashMap<u64, Pending>>,
    next_token: AtomicU64,
    room: Arc<Semaphore>,
    routes: TMap<String, Route>,
    /// The remote questions waiting for their answer, by the number each was sent with, and the node each was put to: only that node may answer it.
    asks: TMap<u64, (NodeId, Arc<watch::Sender<Answered>>)>,
    next_ask: AtomicU64,
    ask_room: Semaphore,
    counters: Counters,
    /// Set by [`Node::drain`]: no new message or question is taken from this node's own callers.
    draining: AtomicBool,
    /// Told each time a message ends, for whoever waits for the last one.
    ended: Notify,
}

fn locked<X>(m: &Mutex<X>) -> MutexGuard<'_, X> {
    // a handler that panicked inside the core left it as it was between two steps: the core goes on
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What the core asks of the actors of this node.
struct RouteInbox<'a, T: Transport> {
    node: &'a Node<T>,
}

impl<T: Transport> Inbox for RouteInbox<'_, T> {
    fn accepts(&self, actor: &str) -> bool {
        self.node.route(actor).is_some()
    }

    fn deliver(&mut self, from: &NodeId, actor: &str, payload: &[u8]) -> Verdict {
        let Some(route) = self.node.route(actor) else {
            return Verdict::Full;
        };
        match route(from, payload) {
            Delivery::Delivered => Verdict::Delivered,
            Delivery::Undecodable => Verdict::Undecodable,
            Delivery::Denied => Verdict::Denied,
            // not in a mailbox: the sender will try again
            Delivery::Full | Delivery::Closed => Verdict::Full,
        }
    }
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
        Self::new_with_limits(id, transport, config, NodeLimits::default())
    }

    /// Construct a node with explicit admission limits.
    ///
    /// # Panics
    /// Panics if the ask limit exceeds [`Semaphore::MAX_PERMITS`].
    #[must_use]
    pub fn new_with_limits(
        id: NodeId,
        transport: T,
        config: NodeConfig,
        limits: NodeLimits,
    ) -> Self {
        let room = Arc::new(Semaphore::new(config.max_outstanding.max(1)));
        let session = new_session();
        let mut core = Core::new(id.clone(), session, config.core_config());
        let counters = Counters::default();
        if let Some(store) = &config.dedupe_store {
            // what an earlier life of this node had seen: taken back before the first frame
            if store
                .visit_snapshots(&mut |bytes| {
                    if core.import_dedupe(bytes).is_err() {
                        bump(&counters.dedupe_errors);
                    }
                })
                .is_err()
            {
                bump(&counters.dedupe_errors);
            }
        }
        Self {
            inner: Arc::new(Inner {
                id,
                session,
                transport,
                config,
                shared: Mutex::new(Shared {
                    core,
                    dedupe_retries: HashSet::new(),
                    driver: false,
                }),
                dedupe_write: tokio::sync::Mutex::new(()),
                start: tokio::time::Instant::now(),
                wake: Notify::new(),
                pending: Mutex::new(HashMap::new()),
                next_token: AtomicU64::new(1),
                room,
                routes: TMap::new(),
                asks: TMap::new(),
                next_ask: AtomicU64::new(1),
                ask_room: Semaphore::new(limits.max_waiting_asks),
                counters,
                draining: AtomicBool::new(false),
                ended: Notify::new(),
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
        let core = locked(&self.inner.shared).core.stats();
        let own = &self.inner.counters;
        let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
        NodeStats {
            sent: core.sent,
            resent: core.resent,
            acked: core.acked,
            undelivered: core.undelivered,
            received: core.received,
            duplicates: core.duplicates,
            unrouted: core.unrouted,
            backpressure: core.backpressure,
            stale: core.stale,
            refused: core.refused,
            journal_errors: get(&own.journal_errors),
            dedupe_errors: get(&own.dedupe_errors),
            undecodable: core.undecodable,
            denied: core.denied,
            bad_frames: core.bad_frames,
            transport_errors: get(&own.transport_errors),
        }
    }

    /// Messages sent and not yet acknowledged or given up on.
    #[must_use]
    pub fn outstanding(&self) -> usize {
        locked(&self.inner.shared).core.outstanding()
    }

    /// Shut down in good order. From now on [`Remote::send`] and [`Asker::ask`] of this node are refused ([`RemoteError::Closed`], [`RemoteAskError::Closed`]), and this
    /// waits until every message already sent is acknowledged or given up on, or until `wait` has passed: **how many were still outstanding** then (0 when all ended).
    /// The node goes on receiving meanwhile (keep its [`NodeHandle`] until this returns): acknowledgements must still come in, messages from others are still delivered,
    /// and questions already taken are still answered. Without this, stopping the handle leaves what was sent and not yet acknowledged to its fate: with a journal it is
    /// sent again by the next life, without one it is lost if the first send was.
    pub async fn drain(&self, wait: Duration) -> usize {
        self.inner.draining.store(true, Ordering::Release);
        let all_ended = async {
            loop {
                // listening before looking: a message that ends between the look and the wait is not missed
                let ended = self.inner.ended.notified();
                tokio::pin!(ended);
                ended.as_mut().enable();
                if self.outstanding() == 0 {
                    return;
                }
                ended.await;
            }
        };
        let _ = tokio::time::timeout(wait, all_ended).await;
        self.outstanding()
    }

    /// Whether [`drain`](Self::drain) was called: the node takes no new sends.
    #[must_use]
    pub fn is_draining(&self) -> bool {
        self.inner.draining.load(Ordering::Acquire)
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
        let (addr, question, answer) = (addr.clone(), Arc::new(question), Arc::new(answer));
        let (allow, make) = (Arc::new(allow), Arc::new(make));
        // weak: the routes live inside the node, and must not keep it alive
        let node: Weak<Inner<T>> = Arc::downgrade(&self.inner);
        // one route for questions as they have always been, one for questions that carry the time the asker has left: `name` and `name` + BY
        for by in [false, true] {
            let (addr, question, answer, allow, make, node) = (
                addr.clone(),
                Arc::clone(&question),
                Arc::clone(&answer),
                Arc::clone(&allow),
                Arc::clone(&make),
                node.clone(),
            );
            let route: Route = Arc::new(move |from: &NodeId, bytes: &[u8]| {
                // the asker's token (its session and the question's number) is sent back as it came
                let Some((id, body)) = bytes.split_first_chunk::<TOKEN>() else {
                    return Delivery::Undecodable;
                };
                // a question with a deadline has the time left, in milliseconds, before the question
                let (deadline, body) = if by {
                    let Some((ms, rest)) = body.split_first_chunk::<4>() else {
                        return Delivery::Undecodable;
                    };
                    let ms = u32::from_le_bytes(*ms);
                    (
                        Some(tokio::time::Instant::now() + Duration::from_millis(u64::from(ms))),
                        rest,
                    )
                } else {
                    (None, body)
                };
                let Ok(q) = question.decode(body) else {
                    return Delivery::Undecodable;
                };
                let reply_code = |code: u8| {
                    // told at once, so the asker need not wait out its time
                    let (node, from, id) = (node.clone(), from.clone(), *id);
                    tokio::spawn(async move {
                        let mut payload = id.to_vec();
                        payload.push(code);
                        if let Some(inner) = node.upgrade() {
                            let _ = Node { inner }
                                .post(&from, REPLY_ROUTE, payload, Keep::No)
                                .await;
                        }
                    });
                };
                if deadline.is_some_and(|d| d <= tokio::time::Instant::now()) {
                    // no time left: the actor never sees it (what it would do is of no use to anyone)
                    reply_code(3);
                    return Delivery::Denied;
                }
                if !allow(from, &q) {
                    reply_code(2);
                    return Delivery::Denied;
                }
                let (reply, answered) = Reply::channel_by(deadline);
                match addr.try_send(make(q, reply)) {
                    Ok(()) => {}
                    Err(SendError::Full(_)) => return Delivery::Full,
                    Err(SendError::Closed(_)) => return Delivery::Closed,
                }
                let (node, answer, from, id) =
                    (node.clone(), Arc::clone(&answer), from.clone(), *id);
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
            let route_name = if by {
                format!("{name}{BY}")
            } else {
                name.to_string()
            };
            atomically_blocking(|tx| {
                self.inner
                    .routes
                    .insert(tx, route_name.clone(), Arc::clone(&route))
            });
        }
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

    /// Number `payload` for `actor` of `peer`, hand it to the delivery core and make sure a driver is looking after its clock. Waits first if too many messages are
    /// outstanding.
    async fn post(
        &self,
        peer: &NodeId,
        actor: &str,
        payload: Vec<u8>,
        keep: Keep,
    ) -> Result<watch::Receiver<Status>, RemoteError> {
        self.post_with(peer, actor, payload, keep, None).await
    }

    /// [`post`](Self::post) with a resend schedule of its own for this message.
    pub(crate) async fn post_with(
        &self,
        peer: &NodeId,
        actor: &str,
        payload: Vec<u8>,
        keep: Keep,
        resend: Option<Schedule<()>>,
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
                return Ok(self.posted(
                    entry.payload,
                    peer,
                    actor,
                    Some(id),
                    permit,
                    resend.as_ref(),
                ));
            }
            _ => None,
        };
        Ok(self.posted(payload, peer, actor, journal, permit, resend.as_ref()))
    }

    /// The second half of [`post`](Self::post): number the message and start delivering it.
    fn posted(
        &self,
        payload: Vec<u8>,
        peer: &NodeId,
        actor: &str,
        journal: Option<u64>,
        permit: OwnedSemaphorePermit,
        resend: Option<&Schedule<()>>,
    ) -> watch::Receiver<Status> {
        let inner = &self.inner;
        let (status_tx, status_rx) = watch::channel(Status::InFlight);
        let token = inner.next_token.fetch_add(1, Ordering::Relaxed);
        locked(&inner.pending).insert(
            token,
            Pending {
                status: Arc::new(status_tx),
                journal,
                _permit: permit,
            },
        );
        let spawn_driver = {
            let mut shared = locked(&inner.shared);
            shared
                .core
                .send_with(self.now_ms(), peer, actor, payload, token, resend);
            !std::mem::replace(&mut shared.driver, true)
        };
        if spawn_driver {
            let node = self.clone();
            tokio::spawn(async move { node.drive().await });
        } else {
            // the driver may be asleep until a later deadline than this message's
            inner.wake.notify_one();
        }
        status_rx
    }

    /// Milliseconds on the core's clock.
    fn now_ms(&self) -> u64 {
        u64::try_from(self.inner.start.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Look after the delivery core's clock: put its frames on the wire, give it the time when it asks, and stop when it has nothing waiting.
    async fn drive(&self) {
        loop {
            self.flush().await;
            // with frames always due this loop would never wait for anything: on a multi-thread runtime a task that does not yield keeps the tasks it woke
            // (the receivers) in its worker's queue, where no other worker takes them. Give the others their turn.
            tokio::task::yield_now().await;
            let wait = {
                let mut shared = locked(&self.inner.shared);
                shared.core.poll(self.now_ms());
                if shared.core.has_output() {
                    None
                } else if let Some(at) = shared.core.next_deadline() {
                    Some(at)
                } else {
                    // nothing waits: the next message starts a driver again (this is decided under the same lock it is set under)
                    shared.driver = false;
                    return;
                }
            };
            let Some(at) = wait else { continue };
            let until = self.inner.start + Duration::from_millis(at);
            tokio::select! {
                () = tokio::time::sleep_until(until) => {}
                () = self.inner.wake.notified() => {}
            }
        }
    }

    /// Put on the wire what the core has ready, and take in what became of the messages it was given.
    async fn flush(&self) {
        let (transmits, events) = {
            let mut shared = locked(&self.inner.shared);
            let transmits: Vec<_> = std::iter::from_fn(|| shared.core.poll_transmit()).collect();
            let events: Vec<_> = std::iter::from_fn(|| shared.core.poll_event()).collect();
            (transmits, events)
        };
        for event in events {
            self.ended(event);
        }
        self.transmit(transmits).await;
    }

    async fn transmit(&self, frames: impl IntoIterator<Item = Transmit>) {
        let config = &self.inner.config;
        for t in batch_acks(
            frames.into_iter(),
            &config.ack_batch_peers,
            config.max_frame_bytes,
        ) {
            if self.inner.transport.send(&t.to, t.bytes).await.is_err() {
                bump(&self.inner.counters.transport_errors);
            }
        }
    }

    /// A message ended, acknowledged or given up on: tell whoever waits, and cross it out of the journal.
    fn ended(&self, event: Event) {
        let inner = &self.inner;
        let (token, status, gave_up) = match event {
            Event::Acked { token, .. } => (token, Status::Acked, None),
            Event::Undelivered {
                token,
                to,
                actor,
                seq,
            } => (
                token,
                Status::Undelivered,
                Some(Undelivered { to, actor, seq }),
            ),
        };
        let Some(pending) = locked(&inner.pending).remove(&token) else {
            return;
        };
        // delivered, or given up on: either way it is not to be sent again after a restart
        if let (Some(journal), Some(id)) = (&inner.config.journal, pending.journal)
            && journal.remove(id).is_err()
        {
            bump(&inner.counters.journal_errors);
        }
        pending.status.send_replace(status);
        inner.ended.notify_waiters();
        if let (Some(hook), Some(undelivered)) = (&inner.config.on_undelivered, gave_up) {
            hook(&undelivered);
        }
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
            Some((3, _)) => Answered::Expired,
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
        let mut inbox = RouteInbox { node: self };
        // Core handlers run under the core lock: they must not call back into the node's sending.
        if let Some(store) = &self.inner.config.dedupe_store {
            let writer = self.inner.dedupe_write.lock().await;
            let incremental = store.supports_sender_updates();
            let (acks, remembered) = {
                let mut shared = locked(&self.inner.shared);
                let acks = shared
                    .core
                    .on_frame_deferred(self.now_ms(), from, bytes, &mut inbox);
                let remembered = if incremental {
                    let retry = shared.dedupe_retries.remove(from);
                    shared.core.take_sender_dedupe(from, retry)
                } else {
                    shared.core.take_dedupe_if_changed()
                };
                (acks, remembered)
            };
            // ACKs stay local while the store writes; the driver can still transmit unrelated data.
            // If the save fails, count it and acknowledge anyway (duplicates remain possible after restart).
            if let Some(bytes) = remembered {
                let result = if incremental {
                    store.save_sender(from, &bytes)
                } else {
                    store.save(&bytes)
                };
                if result.is_err() {
                    bump(&self.inner.counters.dedupe_errors);
                    let mut shared = locked(&self.inner.shared);
                    if incremental {
                        shared.dedupe_retries.insert(from.clone());
                    } else {
                        shared.core.retry_dedupe_snapshot();
                    }
                }
            }
            drop(writer);
            self.transmit(acks).await;
        } else {
            locked(&self.inner.shared)
                .core
                .on_frame(self.now_ms(), from, bytes, &mut inbox);
        }
        self.flush().await;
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

    /// What an actor name leads to: the answer to a question this node asked, or an exposed actor.
    fn route(&self, actor: &str) -> Option<Route> {
        if actor == PING_ROUTE {
            return Some(Arc::new(|_: &NodeId, _: &[u8]| Delivery::Delivered));
        }
        if actor == REPLY_ROUTE {
            let node = self.clone();
            return Some(Arc::new(move |from: &NodeId, bytes: &[u8]| {
                node.on_reply(from, bytes);
                Delivery::Delivered
            }));
        }
        atomically_blocking(|tx| self.inner.routes.get(tx, actor))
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

fn batch_acks(
    frames: impl Iterator<Item = Transmit>,
    peers: &HashSet<NodeId>,
    max_frame_bytes: usize,
) -> impl Iterator<Item = Transmit> {
    use crate::wire::{MAX_ACK_BATCH, ack_parts, encode_ack_batch};
    let mut frames = frames.peekable();
    std::iter::from_fn(move || {
        let mut first = frames.next()?;
        if !peers.contains(&first.to) {
            return Some(first);
        }
        let Some((session, seq)) = ack_parts(&first.bytes) else {
            return Some(first);
        };
        let limit = MAX_ACK_BATCH.min(max_frame_bytes.saturating_sub(first.bytes.len()) / 8);
        let mut seqs = [0; MAX_ACK_BATCH];
        seqs[0] = seq;
        let mut count = 1;
        while count < limit {
            let Some(next) = frames.peek().filter(|next| next.to == first.to) else {
                break;
            };
            let Some((other_session, seq)) = ack_parts(&next.bytes) else {
                break;
            };
            if other_session != session {
                break;
            }
            seqs[count] = seq;
            count += 1;
            frames.next();
        }
        if count > 1 {
            first.bytes = encode_ack_batch(session, &seqs[..count]);
        }
        Some(first)
    })
}

#[cfg(test)]
#[test]
fn ack_batches_are_opt_in_session_scoped_and_bounded() {
    let peer = NodeId::new("new");
    let old = NodeId::new("old");
    let peers = HashSet::from([peer.clone()]);
    let ack = |to: &NodeId, session, seq| Transmit {
        to: to.clone(),
        bytes: crate::Frame::ack(session, seq).encode(),
    };
    let frames = [
        ack(&old, 1, 1),
        ack(&old, 1, 2),
        ack(&peer, 1, 1),
        ack(&peer, 1, 2),
        ack(&peer, 2, 3),
        ack(&peer, 2, 4),
        ack(&peer, 2, 5),
    ];
    let out: Vec<_> = batch_acks(frames.into_iter(), &peers, 29 + 16).collect();
    assert_eq!(out.len(), 5);
    assert!(
        out[..2]
            .iter()
            .all(|frame| crate::wire::ack_parts(&frame.bytes).is_some())
    );
    for (i, session, seqs) in [(2, 1, [1, 2]), (3, 2, [3, 4])] {
        let (seen, batch) = crate::wire::decode_ack_batch(&out[i].bytes).expect("batch");
        assert_eq!(seen, session);
        assert_eq!(batch.collect::<Vec<_>>(), seqs);
    }
    assert_eq!(crate::wire::ack_parts(&out[4].bytes), Some((2, 5)));
}

#[cfg(test)]
#[tokio::test]
async fn cancelled_concurrent_asks_leave_no_answer_waiters() {
    let net = crate::MemoryNetwork::new();
    let me = NodeId::new("asker");
    let peer = NodeId::new("offline");
    let node = Node::new(
        me.clone(),
        net.endpoint(&me),
        NodeConfig {
            max_outstanding: 2,
            ..NodeConfig::default()
        },
    );
    let codec = || {
        crate::FnCodec::new(
            |n: &u8| vec![*n],
            |b: &[u8]| b.first().copied().ok_or_else(|| CodecError("empty".into())),
        )
    };
    let asker = node.remote_ask(&peer, "slow", codec(), codec());
    let mut tasks = Vec::new();
    for _ in 0..64 {
        let asker = asker.clone();
        tasks.push(tokio::spawn(async move {
            asker.ask(&1, Duration::from_secs(60)).await
        }));
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if atomically_blocking(|tx| node.inner.asks.len(tx)) == 64 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("all asks started");
    for task in &tasks {
        task.abort();
    }
    for task in tasks {
        assert!(task.await.expect_err("cancelled").is_cancelled());
    }
    assert_eq!(atomically_blocking(|tx| node.inner.asks.len(tx)), 0);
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

impl<T: Transport, M> Remote<T, M> {
    /// The node this sends to.
    #[must_use]
    pub fn peer(&self) -> &NodeId {
        &self.peer
    }

    /// The name of the actor there.
    #[must_use]
    pub fn actor(&self) -> &str {
        &self.actor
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
        if self.node.is_draining() {
            return Err(RemoteError::Closed);
        }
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
#[non_exhaustive]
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
    /// The question reached the node with no time left of the deadline it carried ([`Asker::ask_by`]): it was not given to the actor.
    Expired,
    /// The node's limit on concurrently waiting questions has been reached.
    TooManyWaiting,
}

impl std::fmt::Display for RemoteAskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => f.write_str("the node is shut down"),
            Self::Undelivered => f.write_str("the question was not delivered"),
            Self::NoReply => f.write_str("the actor did not answer"),
            Self::TimedOut => f.write_str("no answer in time"),
            Self::Denied => f.write_str("the question was refused"),
            Self::Expired => f.write_str("the question arrived with no time left"),
            Self::TooManyWaiting => f.write_str("too many remote questions are waiting"),
            Self::Undecodable(e) => write!(f, "the answer: {e}"),
        }
    }
}

impl std::error::Error for RemoteAskError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Undecodable(error) => Some(error),
            _ => None,
        }
    }
}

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
    /// The node this asks.
    #[must_use]
    pub fn peer(&self) -> &NodeId {
        &self.peer
    }

    /// Ask `question` and wait up to `wait` for the answer. The question is delivered like any message (resent until acknowledged, asked once); so is the answer.
    ///
    /// # Errors
    ///
    /// A [`RemoteAskError`]: see its variants.
    pub async fn ask(&self, question: &Q, wait: Duration) -> Result<R, RemoteAskError> {
        self.ask_inner(question, wait, false).await
    }

    /// [`ask`](Self::ask), but with a **deadline** that goes with the question: the node asked is told how much time is left, never gives the question to its actor when
    /// none is (it answers [`RemoteAskError::Expired`] at once), and its actor can read the deadline ([`Reply::deadline`]) and ask **by the same deadline** whatever it needs
    /// from others to answer, so a chain of nodes shares one budget instead of each adding its own timeout. The time in transit is not subtracted: the node asked counts
    /// from the moment the question reaches it, so it may use a little more than is left here.
    ///
    /// Needs the node asked to have this feature (it exposes the question under a second name, `name` + `"\0by"`): one that does not is not acknowledging, and this gives up
    /// at the deadline.
    ///
    /// # Errors
    ///
    /// A [`RemoteAskError`]: [`Expired`](RemoteAskError::Expired) when `deadline` has already passed, or the node asked says so; otherwise as [`ask`](Self::ask).
    pub async fn ask_by(
        &self,
        question: &Q,
        deadline: tokio::time::Instant,
    ) -> Result<R, RemoteAskError> {
        let wait = deadline.saturating_duration_since(tokio::time::Instant::now());
        if wait.is_zero() {
            return Err(RemoteAskError::Expired);
        }
        self.ask_inner(question, wait, true).await
    }

    async fn ask_inner(&self, question: &Q, wait: Duration, by: bool) -> Result<R, RemoteAskError> {
        if self.node.is_draining() {
            return Err(RemoteAskError::Closed);
        }
        let inner = &self.node.inner;
        let _admission = inner
            .ask_room
            .try_acquire()
            .map_err(|_| RemoteAskError::TooManyWaiting)?;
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
        if by {
            // the time left, in milliseconds, that the node asked counts from the moment this reaches it
            payload.extend(
                u32::try_from(wait.as_millis())
                    .unwrap_or(u32::MAX)
                    .to_le_bytes(),
            );
        }
        payload.extend(self.question.encode(question));
        let actor = if by {
            format!("{}{BY}", self.actor)
        } else {
            self.actor.clone()
        };
        let answered = async {
            let mut delivery = self
                .node
                .post(&self.peer, &actor, payload, Keep::No)
                .await
                .map_err(|_| RemoteAskError::Closed)?;
            let mut delivering = true;
            loop {
                let now = answer_rx.borrow_and_update().clone();
                match now {
                    Answered::Reply(bytes) => return Ok(bytes),
                    Answered::NoReply => return Err(RemoteAskError::NoReply),
                    Answered::Denied => return Err(RemoteAskError::Denied),
                    Answered::Expired => return Err(RemoteAskError::Expired),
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
