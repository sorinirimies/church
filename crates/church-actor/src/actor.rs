//! Actors: a task that owns some state and handles one message at a time from a bounded mailbox, an [`Addr`] to send to it, `ask` for a reply, and supervision.
//!
//! The mailbox is a transactional bounded queue (`church_stm::TBQueue`): sending to a full mailbox waits for room (back-pressure) without a lock held across an await,
//! and closing the mailbox and sending to it are decided in one transaction, so a message is either queued before the close or refused, never lost in between.

use church_stm::{TBQueue, TVar, atomically, atomically_blocking, check};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::oneshot;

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

/// A message that can be taken out exactly once: the queue holds clones of the `Arc`, the receiver takes the message.
struct Cell<M>(Mutex<Option<M>>);

impl<M> Cell<M> {
    fn take(&self) -> Option<M> {
        // a panic elsewhere cannot leave an Option half written
        self.0.lock().unwrap_or_else(PoisonError::into_inner).take()
    }
}

struct Shared<M> {
    queue: TBQueue<Arc<Cell<M>>>,
    closed: TVar<bool>,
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
    /// Answer. `false` when the asker is no longer waiting.
    pub fn send(self, value: R) -> bool {
        self.0.send(value).is_ok()
    }
}

/// The address of an actor. Cheap to clone; clones are the same mailbox.
pub struct Addr<M> {
    shared: Arc<Shared<M>>,
}

impl<M> Clone for Addr<M> {
    fn clone(&self) -> Self {
        Self {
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
    fn new(capacity: usize) -> Self {
        Self {
            shared: Arc::new(Shared {
                queue: TBQueue::new(capacity.max(1)),
                closed: TVar::new(false),
                sent: AtomicU64::new(0),
                handled: AtomicU64::new(0),
                crashes: AtomicU64::new(0),
            }),
        }
    }

    /// Send, waiting for room if the mailbox is full.
    ///
    /// # Errors
    ///
    /// [`SendError::Closed`] with the message when the mailbox is closed.
    pub async fn send(&self, message: M) -> Result<(), SendError<M>> {
        let cell = Arc::new(Cell(Mutex::new(Some(message))));
        let s = &self.shared;
        let accepted = atomically(|tx| {
            if tx.read(&s.closed)? {
                return Ok(false);
            }
            s.queue.push(tx, Arc::clone(&cell))?;
            Ok(true)
        })
        .await;
        if accepted {
            s.sent.fetch_add(1, Ordering::Relaxed);
            Ok(())
        } else {
            Err(SendError::Closed(Self::reclaim(&cell)))
        }
    }

    /// Send without waiting: refused when the mailbox is full or closed. Never blocks for longer than a transaction takes.
    ///
    /// # Errors
    ///
    /// [`SendError::Full`] or [`SendError::Closed`], with the message.
    pub fn try_send(&self, message: M) -> Result<(), SendError<M>> {
        let cell = Arc::new(Cell(Mutex::new(Some(message))));
        let s = &self.shared;
        // 0 = queued, 1 = closed, 2 = full
        let outcome = atomically_blocking(|tx| {
            if tx.read(&s.closed)? {
                return Ok(1u8);
            }
            Ok(if s.queue.try_push(tx, Arc::clone(&cell))? {
                0
            } else {
                2
            })
        });
        match outcome {
            0 => {
                s.sent.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            1 => Err(SendError::Closed(Self::reclaim(&cell))),
            _ => Err(SendError::Full(Self::reclaim(&cell))),
        }
    }

    /// The message of a cell that was never queued. It always holds one: only the receiver takes it, and only from a queued cell.
    fn reclaim(cell: &Cell<M>) -> M {
        cell.take()
            .expect("a message that was not queued is still in its cell")
    }

    /// Send a question made by `make` (which is given the [`Reply`] to put in the message) and wait for the answer.
    ///
    /// # Errors
    ///
    /// [`AskError::Closed`] if it could not be sent or the actor ended, [`AskError::NoReply`] if the actor dropped the reply.
    pub async fn ask<R>(&self, make: impl FnOnce(Reply<R>) -> M) -> Result<R, AskError> {
        let (tx, rx) = oneshot::channel();
        self.send(make(Reply(tx)))
            .await
            .map_err(|_| AskError::Closed)?;
        rx.await.map_err(|_| AskError::NoReply)
    }

    /// Stop accepting messages. The ones already queued are still handled, then the actor stops.
    pub fn close(&self) {
        atomically_blocking(|tx| {
            tx.write(&self.shared.closed, true);
            Ok(())
        });
    }

    /// Whether the mailbox is closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.shared.closed.read_atomic()
    }

    /// How many messages wait in the mailbox.
    #[must_use]
    pub fn len(&self) -> usize {
        atomically_blocking(|tx| self.shared.queue.len(tx))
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

    /// The next message, waiting for one; `None` once the mailbox is closed and empty. The queue is read before the flag, so a message sent before the close is always seen.
    async fn recv(&self) -> Option<M> {
        let s = &self.shared;
        loop {
            let cell = atomically(|tx| {
                let first = s.queue.try_pop(tx)?;
                if first.is_some() {
                    return Ok(first);
                }
                // empty: done if closed, otherwise sleep until a push or the close
                let closed = tx.read(&s.closed)?;
                check(closed)?;
                Ok(None)
            })
            .await;
            match cell {
                None => return None,
                Some(c) => {
                    if let Some(m) = c.take() {
                        return Some(m);
                    }
                }
            }
        }
    }
}

/// How an actor ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    /// Its mailbox closed and was emptied.
    Stopped,
    /// It crashed more often than it was allowed to restart; the mailbox is closed.
    GaveUp,
    /// Its task was cancelled from outside (the runtime shut down); the mailbox is closed.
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
pub fn spawn<A: Actor>(actor: A, capacity: usize) -> ActorHandle<A::Message> {
    let mut actor = Some(actor);
    spawn_supervised(move || actor.take(), capacity, Supervision::default())
}

/// Start an actor made by `factory`, and make a new one with `factory` after each crash (up to `supervision.max_restarts`), after the restart delay. The message being
/// handled when it crashed is lost; the others stay in the mailbox. `factory` returns `None` when it has no actor to give (then the actor ends as [`Exit::GaveUp`]).
pub fn spawn_supervised<A, F>(
    mut factory: F,
    capacity: usize,
    supervision: Supervision,
) -> ActorHandle<A::Message>
where
    A: Actor,
    F: FnMut() -> Option<A> + Send + 'static,
{
    let addr = Addr::<A::Message>::new(capacity);
    let own = addr.clone();
    let task = tokio::spawn(async move {
        let mut restarts = 0u32;
        loop {
            let Some(mut actor) = factory() else {
                own.close();
                return Exit::GaveUp;
            };
            let ctx = Context {
                myself: own.clone(),
            };
            let mailbox = own.clone();
            let worker = tokio::spawn(async move {
                while let Some(m) = mailbox.recv().await {
                    actor.handle(m, &ctx).await;
                    mailbox.shared.handled.fetch_add(1, Ordering::Relaxed);
                }
                actor.stopped().await;
            });
            match worker.await {
                Ok(()) => return Exit::Stopped,
                Err(e) if e.is_panic() => {
                    own.shared.crashes.fetch_add(1, Ordering::Relaxed);
                    if restarts >= supervision.max_restarts {
                        own.close();
                        return Exit::GaveUp;
                    }
                    restarts += 1;
                    tokio::time::sleep(supervision.restart_delay).await;
                }
                Err(_) => {
                    own.close();
                    return Exit::Cancelled;
                }
            }
        }
    });
    ActorHandle { addr, task }
}
