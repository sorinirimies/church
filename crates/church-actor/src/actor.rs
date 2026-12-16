//! Actors: a task that owns some state and handles one message at a time from a bounded mailbox, an [`Addr`] to send to it, `ask` for a reply, and supervision.
//!
//! The mailbox is a bounded channel (tokio's `mpsc`): sending to a full mailbox waits for room (back-pressure), and a message is either queued before the mailbox
//! closes, and then handled, or handed back to its sender; never lost in between. A mailbox is a plain queue with one reader, which a channel does several times
//! faster than transactional memory (measured: `benches/throughput.rs`); the transactions are where state must change together, in the node's books.
//!
//! An actor is **one task**: a crash is caught in place, so a thousand actors are a thousand tasks and a thousand mailboxes, nothing more.

use church_schedule::Schedule;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::AbortHandle;

/// Something that handles messages one at a time and keeps state between them.
pub trait Actor: Send + 'static {
    /// What can be sent to it.
    type Message: Send + 'static;

    /// Handle one message. The next one is not started until this returns, so the actor's state needs no lock. A panic here is a crash: see [`spawn_supervised`].
    fn handle(
        &mut self,
        message: Self::Message,
        ctx: &Context<Self::Message>,
    ) -> impl Future<Output = ()> + Send;

    /// Called once when the mailbox has closed and been emptied (not after a crash).
    fn stopped(&mut self) -> impl Future<Output = ()> + Send {
        async {}
    }
}

/// What an actor can do while it handles a message: send to itself, stop, and set timers.
#[derive(Debug)]
pub struct Context<M> {
    myself: Addr<M>,
    /// The timers of the present life of the actor, cancelled when it ends (a crash, or a stop).
    timers: Arc<Mutex<Vec<AbortHandle>>>,
}

impl<M: Send + 'static> Context<M> {
    /// The actor's own address.
    #[must_use]
    pub fn myself(&self) -> &Addr<M> {
        &self.myself
    }

    /// Stop after the messages already in the mailbox: no new ones are accepted.
    pub fn stop(&self) {
        self.myself.close();
    }

    /// Send `message` to this actor once, after `delay`. If the mailbox is full then, it waits for room; if the actor has ended, the message is dropped.
    /// The timer ends with the present life of the actor: a crash cancels it (the restarted actor has no memory of it), and so does a stop.
    pub fn send_after(&self, delay: Duration, message: M) -> Timer {
        let addr = self.myself.clone();
        self.timer(tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = addr.send(message).await;
        }))
    }

    /// Send a message made by `make` to this actor every `period`, the first after one period (not at once). **A tick that finds the mailbox full is
    /// skipped, not queued**: a slow actor gets the ticks it has room for, never a backlog of them. Ticks are kept to the period (a tick that is late does not
    /// make the next ones early). The timer ends with the present life of the actor, as for [`send_after`](Self::send_after).
    pub fn send_interval(
        &self,
        period: Duration,
        mut make: impl FnMut() -> M + Send + 'static,
    ) -> Timer {
        let addr = self.myself.clone();
        self.timer(tokio::spawn(async move {
            let mut ticker = tokio::time::interval_at(
                tokio::time::Instant::now() + period,
                period.max(Duration::from_millis(1)),
            );
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                match addr.try_send(make()) {
                    Ok(()) | Err(SendError::Full(_)) => {}
                    Err(SendError::Closed(_)) => return,
                }
            }
        }))
    }

    /// How many timers of this life are still waiting to send (one that has fired, or was cancelled, is not counted).
    #[must_use]
    pub fn active_timers(&self) -> usize {
        self.timers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|t| !t.is_finished())
            .count()
    }

    fn timer(&self, task: tokio::task::JoinHandle<()>) -> Timer {
        let abort = task.abort_handle();
        let mut timers = self.timers.lock().unwrap_or_else(PoisonError::into_inner);
        // finished timers are not kept: an actor that sets one for every message does not grow this
        timers.retain(|t| !t.is_finished());
        timers.push(abort.clone());
        Timer { abort }
    }

    /// Cancel every timer of this life.
    fn cancel_timers(&self) {
        for t in self
            .timers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain(..)
        {
            t.abort();
        }
    }
}

/// A timer set with [`Context::send_after`] or [`Context::send_interval`]. Dropping it does **not** cancel it.
#[derive(Debug, Clone)]
pub struct Timer {
    abort: AbortHandle,
}

impl Timer {
    /// Cancel the timer: a message not yet sent is never sent. One already in the mailbox is still handled.
    pub fn cancel(&self) {
        self.abort.abort();
    }

    /// Whether the timer is over: it fired (a `send_after`), was cancelled, or the actor ended.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.abort.is_finished()
    }
}

struct Shared {
    /// Set by `close`; the actor's task then closes the channel, so what is queued is still handled.
    closed: AtomicBool,
    /// Wakes the actor's task when it is idle and the mailbox is closed.
    closing: Notify,
    sent: AtomicU64,
    handled: AtomicU64,
    crashes: AtomicU64,
}

/// Why a message was not accepted; it is handed back.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SendError<M> {
    /// The mailbox is closed.
    Closed(M),
    /// The mailbox is full (only from [`Addr::try_send`]).
    Full(M),
}

/// Shows which refusal it is and never the message, so it works for messages that are not `Debug` (and `unwrap()` on a send reads well).
impl<M> std::fmt::Debug for SendError<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Closed(_) => "SendError::Closed(..)",
            Self::Full(_) => "SendError::Full(..)",
        })
    }
}

impl<M> std::fmt::Display for SendError<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed(_) => write!(f, "the actor's mailbox is closed"),
            Self::Full(_) => write!(f, "the actor's mailbox is full"),
        }
    }
}

impl<M> std::error::Error for SendError<M> {}

/// Why an [`Addr::ask`] got no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AskError {
    /// The mailbox was closed, or the actor ended before it answered.
    Closed,
    /// The actor took the question and dropped the [`Reply`] without answering.
    NoReply,
}

impl std::fmt::Display for AskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => write!(f, "the actor is not running"),
            Self::NoReply => write!(f, "the actor did not answer"),
        }
    }
}

impl std::error::Error for AskError {}

/// Why an [`Addr::ask_by`] got no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AskByError {
    /// The mailbox was closed, or the actor ended before it answered.
    Closed,
    /// The actor took the question and dropped the [`Reply`] without answering.
    NoReply,
    /// The deadline came first. The question may still reach the actor; its answer is dropped.
    TimedOut,
}

impl std::fmt::Display for AskByError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => AskError::Closed.fmt(f),
            Self::NoReply => AskError::NoReply.fmt(f),
            Self::TimedOut => write!(f, "the actor did not answer in time"),
        }
    }
}

impl std::error::Error for AskByError {}

/// The way to answer an [`Addr::ask`]: put one in the message and call [`send`](Reply::send).
#[derive(Debug)]
pub struct Reply<R> {
    tx: oneshot::Sender<R>,
    deadline: Option<tokio::time::Instant>,
}

impl<R> Reply<R> {
    /// A reply and the place its answer arrives.
    pub(crate) fn channel() -> (Self, oneshot::Receiver<R>) {
        Self::channel_by(None)
    }

    /// A reply for a question that must be answered by `deadline`.
    pub(crate) fn channel_by(
        deadline: Option<tokio::time::Instant>,
    ) -> (Self, oneshot::Receiver<R>) {
        let (tx, rx) = oneshot::channel();
        (Self { tx, deadline }, rx)
    }

    /// Answer. `false` when the asker is no longer waiting.
    pub fn send(self, value: R) -> bool {
        self.tx.send(value).is_ok()
    }

    /// When the asker stops waiting, for a question that came with a deadline ([`Asker::ask_by`](crate::Asker::ask_by)): an answer after it is of no use, and what the
    /// actor asks of others on the way to answering should be asked **by this time** too (`ask_by(.., reply.deadline())`), not with a fresh timeout of its own. `None` for
    /// a question without one.
    #[must_use]
    pub fn deadline(&self) -> Option<tokio::time::Instant> {
        self.deadline
    }

    /// The time left until [`deadline`](Self::deadline), now; zero when it has passed. `None` when there is no deadline.
    #[must_use]
    pub fn remaining(&self) -> Option<Duration> {
        self.deadline
            .map(|d| d.saturating_duration_since(tokio::time::Instant::now()))
    }
}

/// The address of an actor. Cheap to clone; clones are the same mailbox.
pub struct Addr<M> {
    tx: mpsc::Sender<M>,
    shared: Arc<Shared>,
}

impl<M> Clone for Addr<M> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<M> std::fmt::Debug for Addr<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Addr")
            .field("sent", &self.shared.sent.load(Ordering::Relaxed))
            .field("handled", &self.shared.handled.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl<M: Send + 'static> Addr<M> {
    fn new(capacity: usize) -> (Self, mpsc::Receiver<M>) {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        let addr = Self {
            tx,
            shared: Arc::new(Shared {
                closed: AtomicBool::new(false),
                closing: Notify::new(),
                sent: AtomicU64::new(0),
                handled: AtomicU64::new(0),
                crashes: AtomicU64::new(0),
            }),
        };
        (addr, rx)
    }

    /// Send, waiting for room if the mailbox is full.
    ///
    /// # Errors
    ///
    /// [`SendError::Closed`] with the message when the mailbox is closed.
    pub async fn send(&self, message: M) -> Result<(), SendError<M>> {
        if self.is_closed() {
            return Err(SendError::Closed(message));
        }
        // a close that comes now either finds this message queued (and it is handled) or makes the send fail with the message
        match self.tx.send(message).await {
            Ok(()) => {
                self.shared.sent.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(refused) => Err(SendError::Closed(refused.0)),
        }
    }

    /// Send without waiting: refused when the mailbox is full or closed.
    ///
    /// # Errors
    ///
    /// [`SendError::Full`] or [`SendError::Closed`], with the message.
    pub fn try_send(&self, message: M) -> Result<(), SendError<M>> {
        if self.is_closed() {
            return Err(SendError::Closed(message));
        }
        match self.tx.try_send(message) {
            Ok(()) => {
                self.shared.sent.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(TrySendError::Full(m)) => Err(SendError::Full(m)),
            Err(TrySendError::Closed(m)) => Err(SendError::Closed(m)),
        }
    }

    /// Send a question made by `make` (which is given the [`Reply`] to put in the message) and wait for the answer.
    ///
    /// # Errors
    ///
    /// [`AskError::Closed`] if it could not be sent, [`AskError::NoReply`] if the actor dropped the reply, crashed on the question, or ended for good with the
    /// question still in its mailbox.
    pub async fn ask<R>(&self, make: impl FnOnce(Reply<R>) -> M) -> Result<R, AskError> {
        let (reply, rx) = Reply::channel();
        self.send(make(reply)).await.map_err(|_| AskError::Closed)?;
        rx.await.map_err(|_| AskError::NoReply)
    }

    /// [`ask`](Self::ask), but give up at `deadline`: on a full mailbox that does not take the question in time, and on an answer that does not come. The actor reads
    /// the deadline from the reply ([`Reply::deadline`]) and can ask others **by the same time**, as with a question from another node
    /// ([`Asker::ask_by`](crate::Asker::ask_by)). A question still in the mailbox at the deadline stays there: the actor gets it, and its answer is dropped.
    ///
    /// # Errors
    ///
    /// [`AskByError::TimedOut`] at the deadline (also when it has already passed: then nothing is sent); otherwise as [`ask`](Self::ask).
    pub async fn ask_by<R>(
        &self,
        make: impl FnOnce(Reply<R>) -> M,
        deadline: tokio::time::Instant,
    ) -> Result<R, AskByError> {
        if deadline <= tokio::time::Instant::now() {
            return Err(AskByError::TimedOut);
        }
        let (reply, rx) = Reply::channel_by(Some(deadline));
        let asked = async {
            self.send(make(reply))
                .await
                .map_err(|_| AskByError::Closed)?;
            rx.await.map_err(|_| AskByError::NoReply)
        };
        tokio::time::timeout_at(deadline, asked)
            .await
            .unwrap_or(Err(AskByError::TimedOut))
    }

    /// Stop accepting messages. The ones already queued are still handled, then the actor stops.
    pub fn close(&self) {
        self.shared.closed.store(true, Ordering::Release);
        self.shared.closing.notify_one();
    }

    /// Whether the mailbox is closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire) || self.tx.is_closed()
    }

    /// How many messages wait in the mailbox.
    #[must_use]
    pub fn len(&self) -> usize {
        self.tx.max_capacity() - self.tx.capacity()
    }

    /// Whether no message waits.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Messages accepted so far.
    #[must_use]
    pub fn sent(&self) -> u64 {
        self.shared.sent.load(Ordering::Relaxed)
    }

    /// Messages the actor has finished handling.
    #[must_use]
    pub fn handled(&self) -> u64 {
        self.shared.handled.load(Ordering::Relaxed)
    }

    /// How many times the actor crashed.
    #[must_use]
    pub fn crashes(&self) -> u64 {
        self.shared.crashes.load(Ordering::Relaxed)
    }
}

/// The reading end of a mailbox, owned by the actor's task.
struct Mailbox<M> {
    rx: mpsc::Receiver<M>,
    shared: Arc<Shared>,
    /// The channel was told to take no more.
    shut: bool,
}

impl<M> Mailbox<M> {
    fn shut(&mut self) {
        self.shared.closed.store(true, Ordering::Release);
        self.rx.close();
        self.shut = true;
    }

    /// The next message, waiting for one; `None` once the mailbox is closed and empty. What was queued before the close is still handed out.
    async fn recv(&mut self) -> Option<M> {
        if !self.shut && self.shared.closed.load(Ordering::Acquire) {
            self.shut();
        }
        if self.shut {
            return self.rx.recv().await;
        }
        tokio::select! {
            biased;
            m = self.rx.recv() => m,
            () = self.shared.closing.notified() => {
                self.shut();
                self.rx.recv().await
            }
        }
    }

    /// Close and throw away what is queued: the actor is gone for good and will handle none of it. Dropping the messages drops the [`Reply`] in each, so whoever
    /// asked is told ([`AskError::NoReply`]) instead of waiting for ever.
    fn abandon(&mut self) {
        self.shut();
        while self.rx.try_recv().is_ok() {}
    }
}

/// Run `future`, turning a panic inside it into `Err`: an actor's crash is caught in its own task, with no second task to watch it.
async fn caught<F: Future>(future: F) -> Result<F::Output, String> {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|cx| {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(value)) => Poll::Ready(Ok(value)),
            Err(payload) => Poll::Ready(Err(panic_text(payload.as_ref()))),
        }
    })
    .await
}

/// What a panic said, when it said it in words (`panic!("...")`, `unwrap` and `expect` all do).
fn panic_text(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a panic with no message".to_string())
}

/// How an actor ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Exit {
    /// Its mailbox closed and was emptied.
    Stopped,
    /// It crashed more often than it was allowed to restart; the mailbox is closed.
    GaveUp,
    /// Its task was cancelled from outside (the runtime shut down); the mailbox is closed and what was queued is dropped.
    Cancelled,
    /// A sibling in its [`Group`] gave up and the group's strategy is [`Strategy::Escalate`]: this one was stopped with it; the mailbox is closed and what was
    /// queued is dropped.
    Escalated,
}

/// When and how often a crashed actor is started again, in the simplest form: so many restarts, a fixed wait before each. For more, see [`RestartPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Supervision {
    /// Restarts allowed in total (0: a crash ends the actor).
    pub max_restarts: u32,
    /// Wait this long before starting it again.
    pub restart_delay: Duration,
}

impl Default for Supervision {
    fn default() -> Self {
        Self {
            max_restarts: 0,
            restart_delay: Duration::from_millis(100),
        }
    }
}

/// What a crash was, given to [`RestartPolicy::on_crash`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Crash {
    /// What the panic said.
    pub reason: String,
    /// Crashes of this actor so far, this one included.
    pub crashes: u64,
    /// Restarts counted against the limit now (those inside the window, if there is one), this one not yet included.
    pub restarts_counted: u32,
    /// The wait before it starts again, or `None` when it is given up on: this crash is its last.
    pub restart_in: Option<Duration>,
}

/// The hook of [`RestartPolicy::on_crash`].
pub type CrashHook = Arc<dyn Fn(&Crash) + Send + Sync>;

/// How a crashed actor is started again: how long to wait (a [`Schedule`], so backoff and jitter), how many restarts are allowed and in what time, and when a
/// life counts as healthy again.
///
/// ```
/// use church_actor::RestartPolicy;
/// use church_schedule::Schedule;
/// use std::time::Duration;
///
/// // wait 100 ms, then 200 ms, 400 ms ... up to 10 s; give up after 5 crashes within a minute; a life of a minute and more forgives what went before
/// let policy = RestartPolicy::backoff(Schedule::exponential(Duration::from_millis(100), 2.0).capped(Duration::from_secs(10)))
///     .max_restarts(5)
///     .within(Duration::from_secs(60))
///     .healthy_after(Duration::from_secs(60))
///     .on_crash(|crash| eprintln!("actor crashed: {}", crash.reason));
/// # let _ = policy;
/// ```
#[derive(Clone)]
pub struct RestartPolicy {
    backoff: Schedule<()>,
    max_restarts: u32,
    within: Option<Duration>,
    healthy_after: Option<Duration>,
    on_crash: Option<CrashHook>,
}

impl std::fmt::Debug for RestartPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestartPolicy")
            .field("max_restarts", &self.max_restarts)
            .field("within", &self.within)
            .field("healthy_after", &self.healthy_after)
            .finish_non_exhaustive()
    }
}

impl RestartPolicy {
    /// A crash ends the actor.
    #[must_use]
    pub fn never() -> Self {
        Self::fixed(0, Duration::ZERO)
    }

    /// Restart up to `max` times in all, waiting `delay` before each (what [`Supervision`] says).
    #[must_use]
    pub fn fixed(max: u32, delay: Duration) -> Self {
        Self::backoff(Schedule::constant(delay)).max_restarts(max)
    }

    /// Wait as `schedule` says before each restart: it is asked once per restart, and **when it ends the actor is given up on** (so `.take(5)` is five
    /// restarts). With no other limit set the number of restarts is that of the schedule, and a schedule that never ends restarts for ever.
    #[must_use]
    pub fn backoff(schedule: Schedule<()>) -> Self {
        Self {
            backoff: schedule,
            max_restarts: u32::MAX,
            within: None,
            healthy_after: None,
            on_crash: None,
        }
    }

    /// At most `n` restarts (in the [`within`](Self::within) window, when there is one).
    #[must_use]
    pub fn max_restarts(mut self, n: u32) -> Self {
        self.max_restarts = n;
        self
    }

    /// Count only the restarts of the last `window`: an actor that crashes once a day is never given up on, one that crashes `max_restarts` times inside the window is.
    #[must_use]
    pub fn within(mut self, window: Duration) -> Self {
        self.within = Some(window);
        self
    }

    /// A life that lasted this long before it crashed is a healthy one: the next restart waits the first delay of the backoff again, and the restarts before are forgotten.
    #[must_use]
    pub fn healthy_after(mut self, lasted: Duration) -> Self {
        self.healthy_after = Some(lasted);
        self
    }

    /// Call `hook` for every crash, before the wait (also for the one that is the last: [`Crash::restart_in`] is `None` then): to log it, count it, tell someone.
    /// It runs in the actor's task and must not block.
    #[must_use]
    pub fn on_crash(mut self, hook: impl Fn(&Crash) + Send + Sync + 'static) -> Self {
        self.on_crash = Some(Arc::new(hook));
        self
    }
}

impl From<Supervision> for RestartPolicy {
    fn from(s: Supervision) -> Self {
        Self::fixed(s.max_restarts, s.restart_delay)
    }
}

/// A running actor: its address, and a way to stop it and wait for it.
#[derive(Debug)]
pub struct ActorHandle<M> {
    addr: Addr<M>,
    task: tokio::task::JoinHandle<Exit>,
}

impl<M: Send + 'static> ActorHandle<M> {
    /// Its address.
    #[must_use]
    pub fn addr(&self) -> Addr<M> {
        self.addr.clone()
    }

    /// Close the mailbox; the actor handles what is queued and stops.
    pub fn stop(&self) {
        self.addr.close();
    }

    /// Wait for the actor to end.
    pub async fn join(self) -> Exit {
        self.task.await.unwrap_or(Exit::Cancelled)
    }
}

/// Start an actor with a mailbox of `capacity` messages. A crash (a panic in `handle`) ends it.
///
/// The actor runs until its mailbox is closed ([`ActorHandle::stop`], [`Addr::close`], [`Context::stop`]); dropping the handle or every address does not stop it.
pub fn spawn<A: Actor>(actor: A, capacity: usize) -> ActorHandle<A::Message> {
    let mut actor = Some(actor);
    spawn_supervised(move || actor.take(), capacity, Supervision::default())
}

/// Start an actor made by `factory`, and make a new one with `factory` after each crash (up to `supervision.max_restarts`), after the restart delay. The message being
/// handled when it crashed is lost; the others stay in the mailbox, and are thrown away (their askers told) if the actor is given up on. `factory` returns `None` when it has no actor to give (then the actor ends as [`Exit::GaveUp`], and its [`Group`] is told); a factory that panics is taken as one that returned `None`.
///
/// For backoff, a time window, a healthy period and a crash hook, see [`spawn_with_policy`].
pub fn spawn_supervised<A, F>(
    factory: F,
    capacity: usize,
    supervision: Supervision,
) -> ActorHandle<A::Message>
where
    A: Actor,
    F: FnMut() -> Option<A> + Send + 'static,
{
    spawn_with_policy(factory, capacity, supervision)
}

/// [`spawn_supervised`] with a [`RestartPolicy`] (a [`Supervision`] is one too).
pub fn spawn_with_policy<A, F>(
    factory: F,
    capacity: usize,
    policy: impl Into<RestartPolicy>,
) -> ActorHandle<A::Message>
where
    A: Actor,
    F: FnMut() -> Option<A> + Send + 'static,
{
    spawn_inner(factory, capacity, policy.into(), None, None)
}

/// A message that crashed its actor, given to [`Guard::dead_letter`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeadLetter<M> {
    /// The message.
    pub message: M,
    /// What the last panic said.
    pub reason: String,
    /// How many times it was handled and the actor crashed.
    pub attempts: u32,
}

/// What to do with a message that crashes its actor: handle it again by the next life of the actor, up to a limit, and then set it aside instead of letting it crash
/// every life in turn (a *poison message*). Needs `M: Clone`, because the message is gone into `handle` when it crashes: a copy is kept while it is handled.
///
/// Without a guard ([`spawn_with_policy`]) the message that crashed is lost, as it always was.
///
/// A message that carries a [`Reply`] cannot be guarded (a reply is not `Clone`, and a question asked twice would be answered once): guard the actors that take
/// plain messages, or send the answer through a message of its own.
pub struct Guard<M> {
    max_attempts: u32,
    clone: Arc<dyn Fn(&M) -> M + Send + Sync>,
    dead_letter: Option<Arc<dyn Fn(DeadLetter<M>) + Send + Sync>>,
}

impl<M> Clone for Guard<M> {
    fn clone(&self) -> Self {
        Self {
            max_attempts: self.max_attempts,
            clone: Arc::clone(&self.clone),
            dead_letter: self.dead_letter.clone(),
        }
    }
}

impl<M> std::fmt::Debug for Guard<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Guard")
            .field("max_attempts", &self.max_attempts)
            .finish_non_exhaustive()
    }
}

impl<M: Clone + Send + 'static> Guard<M> {
    /// A message that has crashed the actor `max_attempts` times is set aside (at least 1: a message that crashes once is set aside at once).
    #[must_use]
    pub fn new(max_attempts: u32) -> Self {
        Self {
            max_attempts: max_attempts.max(1),
            clone: Arc::new(M::clone),
            dead_letter: None,
        }
    }

    /// Call `handler` with each message that is set aside (also the one being redelivered when the actor is given up on). It runs in the actor's task and must not
    /// block: send the message somewhere (a log, a queue, an actor).
    #[must_use]
    pub fn dead_letter(mut self, handler: impl Fn(DeadLetter<M>) + Send + Sync + 'static) -> Self {
        self.dead_letter = Some(Arc::new(handler));
        self
    }
}

/// [`spawn_with_policy`] with a [`Guard`] against poison messages.
pub fn spawn_guarded<A, F>(
    factory: F,
    capacity: usize,
    policy: impl Into<RestartPolicy>,
    guard: Guard<A::Message>,
) -> ActorHandle<A::Message>
where
    A: Actor,
    A::Message: Clone,
    F: FnMut() -> Option<A> + Send + 'static,
{
    spawn_inner(factory, capacity, policy.into(), Some(guard), None)
}

/// What a [`Group`] does when one of its actors crashes or gives up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Strategy {
    /// Each actor is restarted on its own (what actors outside a group do). [`Group::failed`] still tells when one is given up on.
    OneForOne,
    /// When one crashes, all the others are restarted with it, at once and without counting a crash for them: for actors whose state only makes sense together.
    /// What a sibling was handling at that moment is lost (its mailbox is kept).
    OneForAll,
    /// When one is given up on, all the others are stopped with it ([`Exit::Escalated`]) and [`Group::failed`] says which: the failure is passed up to whoever
    /// holds the group, who decides (start the whole group again, stop the program).
    Escalate,
}

struct GroupInner {
    strategy: Strategy,
    epoch: tokio::sync::watch::Sender<u64>,
    failed: tokio::sync::watch::Sender<Option<usize>>,
    children: std::sync::atomic::AtomicUsize,
}

/// Actors that fail together: a [`Strategy`] says what one's crash or end means for the others. Cheap to clone.
#[derive(Clone)]
pub struct Group {
    inner: Arc<GroupInner>,
}

impl std::fmt::Debug for Group {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Group")
            .field("strategy", &self.inner.strategy)
            .field("children", &self.inner.children.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl Group {
    /// An empty group.
    #[must_use]
    pub fn new(strategy: Strategy) -> Self {
        Self {
            inner: Arc::new(GroupInner {
                strategy,
                epoch: tokio::sync::watch::channel(0).0,
                failed: tokio::sync::watch::channel(None).0,
                children: std::sync::atomic::AtomicUsize::new(0),
            }),
        }
    }

    fn link(&self) -> GroupLink {
        GroupLink {
            index: self.inner.children.fetch_add(1, Ordering::Relaxed),
            epoch: self.inner.epoch.subscribe(),
            failed: self.inner.failed.subscribe(),
            group: Arc::clone(&self.inner),
        }
    }

    /// Start an actor in this group (see [`spawn_with_policy`]). Its place in the group is its number, from 0, in the order of these calls.
    pub fn spawn<A, F>(
        &self,
        factory: F,
        capacity: usize,
        policy: impl Into<RestartPolicy>,
    ) -> ActorHandle<A::Message>
    where
        A: Actor,
        F: FnMut() -> Option<A> + Send + 'static,
    {
        spawn_inner(factory, capacity, policy.into(), None, Some(self.link()))
    }

    /// [`spawn`](Self::spawn) with a [`Guard`].
    pub fn spawn_guarded<A, F>(
        &self,
        factory: F,
        capacity: usize,
        policy: impl Into<RestartPolicy>,
        guard: Guard<A::Message>,
    ) -> ActorHandle<A::Message>
    where
        A: Actor,
        A::Message: Clone,
        F: FnMut() -> Option<A> + Send + 'static,
    {
        spawn_inner(
            factory,
            capacity,
            policy.into(),
            Some(guard),
            Some(self.link()),
        )
    }

    /// The number of the first actor of the group that was given up on, once there is one.
    pub async fn failed(&self) -> usize {
        let mut rx = self.inner.failed.subscribe();
        loop {
            if let Some(i) = *rx.borrow_and_update() {
                return i;
            }
            if rx.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    }

    /// The number of the first actor given up on, if one was.
    #[must_use]
    pub fn has_failed(&self) -> Option<usize> {
        *self.inner.failed.borrow()
    }
}

/// An actor's place in a group.
struct GroupLink {
    index: usize,
    epoch: tokio::sync::watch::Receiver<u64>,
    failed: tokio::sync::watch::Receiver<Option<usize>>,
    group: Arc<GroupInner>,
}

enum GroupEvent {
    /// A sibling crashed and the strategy restarts all.
    Restart,
    /// A sibling was given up on and the strategy passes it up.
    Stop,
}

impl GroupLink {
    /// What the others did that concerns this actor; pending for ever when nothing does.
    async fn event(&mut self) -> GroupEvent {
        loop {
            tokio::select! {
                changed = self.epoch.changed() => {
                    if changed.is_ok() {
                        self.epoch.borrow_and_update();
                        return GroupEvent::Restart;
                    }
                    std::future::pending::<()>().await;
                }
                changed = self.failed.changed() => {
                    if changed.is_ok() {
                        let by = *self.failed.borrow_and_update();
                        if self.group.strategy == Strategy::Escalate && by.is_some_and(|i| i != self.index) {
                            return GroupEvent::Stop;
                        }
                    } else {
                        std::future::pending::<()>().await;
                    }
                }
            }
        }
    }

    /// This actor crashed: under one-for-all the others restart with it.
    fn crashed(&mut self) {
        if self.group.strategy == Strategy::OneForAll {
            self.group.epoch.send_modify(|e| *e += 1);
            // this one restarts anyway: its own bump is not news
            self.epoch.borrow_and_update();
        }
    }

    /// This actor was given up on.
    fn gave_up(&self) {
        self.group.failed.send_if_modified(|f| {
            if f.is_none() {
                *f = Some(self.index);
                true
            } else {
                false
            }
        });
    }
}

/// Wait `wait` before a restart. `false` when the group passed a failure up in the meantime: the actor is to stop, not restart.
async fn wait_to_restart(link: Option<&mut GroupLink>, wait: Duration) -> bool {
    let Some(link) = link else {
        tokio::time::sleep(wait).await;
        return true;
    };
    let sleep = tokio::time::sleep(wait);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            () = &mut sleep => return true,
            event = link.event() => if matches!(event, GroupEvent::Stop) {
                return false;
            },
        }
    }
}

/// What a supervised actor has used of its [`RestartPolicy`]: the restarts counted against the limit (when each was made) and the backoff as far as it has gone.
struct Restarts {
    made: Vec<tokio::time::Instant>,
    backoff: church_schedule::Stepper<()>,
}

impl Restarts {
    fn new(policy: &RestartPolicy) -> Self {
        Self {
            made: Vec::new(),
            backoff: policy.backoff.start(),
        }
    }

    /// A life that began at `born` has crashed at `now`: how many restarts count against the limit, and the wait before the next (`None`: give up).
    fn decide(
        &mut self,
        policy: &RestartPolicy,
        born: tokio::time::Instant,
        now: tokio::time::Instant,
    ) -> (u32, Option<Duration>) {
        if policy.healthy_after.is_some_and(|h| now - born >= h) {
            self.made.clear();
            self.backoff = policy.backoff.start();
        }
        if let Some(window) = policy.within {
            self.made.retain(|at| now - *at < window);
        }
        let counted = u32::try_from(self.made.len()).unwrap_or(u32::MAX);
        let wait = if counted >= policy.max_restarts {
            None
        } else {
            (self.backoff)(&())
        };
        (counted, wait)
    }

    /// A restart was made at `at`.
    fn made(&mut self, at: tokio::time::Instant) {
        self.made.push(at);
    }
}

/// How a life ended.
enum LifeEnd {
    Done(Result<(), String>),
    /// A sibling's crash restarts this one.
    Restart,
    /// A sibling's end stops this one.
    Stop,
}

/// The next actor from the factory. A factory that panics has no actor to give: caught here, or the supervising task would die with it, the exit would read as
/// cancelled and the group would never be told.
fn made<A>(factory: &mut impl FnMut() -> Option<A>) -> Option<A> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(factory)).unwrap_or(None)
}

/// Tell the group, if there is one, that this actor was given up on.
fn tell_gave_up(link: Option<&GroupLink>) {
    if let Some(l) = link {
        l.gave_up();
    }
}

fn spawn_inner<A, F>(
    mut factory: F,
    capacity: usize,
    policy: RestartPolicy,
    guard: Option<Guard<A::Message>>,
    mut link: Option<GroupLink>,
) -> ActorHandle<A::Message>
where
    A: Actor,
    F: FnMut() -> Option<A> + Send + 'static,
{
    let (addr, rx) = Addr::<A::Message>::new(capacity);
    let ctx = Context {
        myself: addr.clone(),
        timers: Arc::new(Mutex::new(Vec::new())),
    };
    let shared = Arc::clone(&addr.shared);
    let task = tokio::spawn(async move {
        let mut mailbox = Mailbox {
            rx,
            shared,
            shut: false,
        };
        let mut restarts = Restarts::new(&policy);
        // a message that crashed the last life and is handled again by this one first, and how many times it has been handled
        let mut carry: Option<(A::Message, u32)> = None;
        macro_rules! set_aside {
            ($letter:expr, $reason:expr) => {
                if let (Some(g), Some((message, attempts))) = (&guard, $letter) {
                    if let Some(handler) = &g.dead_letter {
                        handler(DeadLetter {
                            message,
                            reason: $reason,
                            attempts,
                        });
                    }
                }
            };
        }
        loop {
            let Some(mut actor) = made(&mut factory) else {
                mailbox.abandon();
                set_aside!(carry.take(), "the actor was given up on".to_string());
                tell_gave_up(link.as_ref());
                return Exit::GaveUp;
            };
            let born = tokio::time::Instant::now();
            // the message being handled, kept for as long as it is (a copy: the actor has the message)
            let mut current: Option<(A::Message, u32)> = None;
            let end = {
                let life = caught(async {
                    loop {
                        let (m, attempts) = match carry.take() {
                            Some(c) => c,
                            None => match mailbox.recv().await {
                                Some(m) => (m, 0),
                                None => break,
                            },
                        };
                        if let Some(g) = &guard {
                            current = Some(((g.clone)(&m), attempts + 1));
                        }
                        actor.handle(m, &ctx).await;
                        current = None;
                        mailbox.shared.handled.fetch_add(1, Ordering::Relaxed);
                    }
                    actor.stopped().await;
                });
                tokio::pin!(life);
                match link.as_mut() {
                    None => LifeEnd::Done(life.await),
                    Some(l) => tokio::select! {
                        biased;
                        r = &mut life => LifeEnd::Done(r),
                        event = l.event() => match event {
                            GroupEvent::Restart => LifeEnd::Restart,
                            GroupEvent::Stop => LifeEnd::Stop,
                        },
                    },
                }
            };
            // what the actor set going lives and dies with it
            ctx.cancel_timers();
            let reason = match end {
                LifeEnd::Done(Ok(())) => return Exit::Stopped,
                LifeEnd::Done(Err(reason)) => reason,
                LifeEnd::Restart => {
                    // a sibling crashed: this one starts again at once, its crash count untouched
                    drop(actor);
                    continue;
                }
                LifeEnd::Stop => {
                    drop(actor);
                    mailbox.abandon();
                    return Exit::Escalated;
                }
            };
            // the actor's state is whatever the panic left: it is dropped, never used again
            drop(actor);
            let crashes = mailbox.shared.crashes.fetch_add(1, Ordering::Relaxed) + 1;
            if let Some(l) = link.as_mut() {
                l.crashed();
            }
            let now = tokio::time::Instant::now();
            let (counted, wait) = restarts.decide(&policy, born, now);
            // the message that crashed it: handled again by the next life, or set aside when it has had its attempts
            if let (Some(g), Some((message, attempts))) = (&guard, current.take()) {
                if attempts >= g.max_attempts {
                    set_aside!(Some((message, attempts)), reason.clone());
                } else {
                    carry = Some((message, attempts));
                }
            }
            if let Some(hook) = &policy.on_crash {
                hook(&Crash {
                    reason: reason.clone(),
                    crashes,
                    restarts_counted: counted,
                    restart_in: wait,
                });
            }
            let Some(wait) = wait else {
                mailbox.abandon();
                set_aside!(carry.take(), reason);
                tell_gave_up(link.as_ref());
                return Exit::GaveUp;
            };
            restarts.made(now);
            if !wait_to_restart(link.as_mut(), wait).await {
                mailbox.abandon();
                return Exit::Escalated;
            }
        }
    });
    ActorHandle { addr, task }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The list that remembers a life's timers does not grow with the timers that are over: it only holds the ones still waiting (and the one just set).
    #[tokio::test(start_paused = true)]
    async fn the_list_of_timers_is_pruned_of_those_that_are_over() {
        let (addr, _rx) = Addr::<u32>::new(1_000);
        let ctx = Context {
            myself: addr,
            timers: Arc::new(Mutex::new(Vec::new())),
        };
        for n in 0..100 {
            ctx.send_after(Duration::from_millis(1), n);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let held = ctx.timers.lock().expect("the list").len();
        assert!(held <= 2, "100 timers have fired and {held} are still held");
        let waiting = ctx.send_after(Duration::from_secs(60), 0);
        assert_eq!(ctx.active_timers(), 1);
        ctx.cancel_timers();
        tokio::task::yield_now().await;
        assert_eq!((ctx.active_timers(), waiting.is_finished()), (0, true));
        assert!(ctx.timers.lock().expect("the list").is_empty());
    }
}
