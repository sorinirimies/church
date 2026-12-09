//! Actors: a task that owns some state and handles one message at a time from a bounded mailbox, an [`Addr`] to send to it, `ask` for a reply, and supervision.
//!
//! The mailbox is a bounded channel (tokio's `mpsc`): sending to a full mailbox waits for room (back-pressure), and a message is either queued before the mailbox
//! closes, and then handled, or handed back to its sender; never lost in between. A mailbox is a plain queue with one reader, which a channel does several times
//! faster than transactional memory (measured: `benches/throughput.rs`); the transactions are where state must change together, in the node's books.
//!
//! An actor is **one task**: a crash is caught in place, so a thousand actors are a thousand tasks and a thousand mailboxes, nothing more.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Notify, mpsc, oneshot};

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

/// What an actor can do while it handles a message: send to itself, and stop.
#[derive(Debug)]
pub struct Context<M> {
    myself: Addr<M>,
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

/// The way to answer an [`Addr::ask`]: put one in the message and call [`send`](Reply::send).
#[derive(Debug)]
pub struct Reply<R>(oneshot::Sender<R>);

impl<R> Reply<R> {
    /// A reply and the place its answer arrives.
    pub(crate) fn channel() -> (Self, oneshot::Receiver<R>) {
        let (tx, rx) = oneshot::channel();
        (Self(tx), rx)
    }

    /// Answer. `false` when the asker is no longer waiting.
    pub fn send(self, value: R) -> bool {
        self.0.send(value).is_ok()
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
async fn caught<F: Future>(future: F) -> Result<F::Output, ()> {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|cx| {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(value)) => Poll::Ready(Ok(value)),
            Err(_) => Poll::Ready(Err(())),
        }
    })
    .await
}

/// How an actor ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    /// Its mailbox closed and was emptied.
    Stopped,
    /// It crashed more often than it was allowed to restart; the mailbox is closed.
    GaveUp,
    /// Its task was cancelled from outside (the runtime shut down); the mailbox is closed and what was queued is dropped.
    Cancelled,
}

/// When and how often a crashed actor is started again.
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
/// handled when it crashed is lost; the others stay in the mailbox, and are thrown away (their askers told) if the actor is given up on. `factory` returns `None` when it has no actor to give (then the actor ends as [`Exit::GaveUp`]).
pub fn spawn_supervised<A, F>(
    mut factory: F,
    capacity: usize,
    supervision: Supervision,
) -> ActorHandle<A::Message>
where
    A: Actor,
    F: FnMut() -> Option<A> + Send + 'static,
{
    let (addr, rx) = Addr::<A::Message>::new(capacity);
    let ctx = Context {
        myself: addr.clone(),
    };
    let shared = Arc::clone(&addr.shared);
    let task = tokio::spawn(async move {
        let mut mailbox = Mailbox {
            rx,
            shared,
            shut: false,
        };
        let mut restarts = 0u32;
        loop {
            let Some(mut actor) = factory() else {
                mailbox.abandon();
                return Exit::GaveUp;
            };
            let life = caught(async {
                while let Some(m) = mailbox.recv().await {
                    actor.handle(m, &ctx).await;
                    mailbox.shared.handled.fetch_add(1, Ordering::Relaxed);
                }
                actor.stopped().await;
            })
            .await;
            if life.is_ok() {
                return Exit::Stopped;
            }
            // the actor's state is whatever the panic left: it is dropped, never used again
            drop(actor);
            mailbox.shared.crashes.fetch_add(1, Ordering::Relaxed);
            if restarts >= supervision.max_restarts {
                mailbox.abandon();
                return Exit::GaveUp;
            }
            restarts += 1;
            tokio::time::sleep(supervision.restart_delay).await;
        }
    });
    ActorHandle { addr, task }
}
