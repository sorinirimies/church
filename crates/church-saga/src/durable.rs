//! Durable sagas: the progress of a saga is written to a [`SagaLog`] as it goes, so that a saga cut off by a crash is **resumed** instead of lost: the steps that
//! were done are not run again, and what was half undone is undone to the end.
//!
//! ```
//! use church_saga::{DurableSaga, MemoryLog};
//! use std::sync::Arc;
//!
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! let log = Arc::new(MemoryLog::new());
//! let saga = || {
//!     DurableSaga::start("order-7", log.clone(), "reserve", |n: u32| async move { Ok::<_, String>(n + 1) }, |_| async { Ok(()) })
//!         .unwrap()
//!         .then("charge", |n| async move { Ok(n * 10) }, |_| async { Ok(()) })
//! };
//! let outcome = saga().run(1).await.unwrap();
//! assert_eq!(outcome.result, Ok(20));
//! // the same run again does nothing: every step is in the log
//! let again = saga().run(1).await.unwrap();
//! assert_eq!(again.result, Ok(20));
//! # });
//! ```
//!
//! # What is promised
//!
//! - **A step whose output is in the log is never run again**, and its output is read back (so every step's output is [`Persist`]).
//! - **A step that was running when the process died is run again**: its output was not written yet. Make actions **idempotent** by the run's name (a key the
//!   other service remembers), or a step may happen twice.
//! - **A failure is remembered**: after the failing step, the compensations run newest first, each written when it is done, so that a crash during the undoing
//!   resumes the undoing, not the doing. A compensation that was running when the process died runs again: make compensations idempotent too.
//! - A step that failed before the crash is **not** retried on resume: the saga goes on undoing. The error is the text that was written ([`DurableError::Recorded`]).
//! - A log that does not fit the saga (other steps, other order) is refused ([`ResumeError::Mismatch`]) and nothing is run.
//!
//! The error of the saga is [`DurableError<E>`]: your error, or one from the log. A write to the log that fails fails the step (a step whose output cannot be
//! written down cannot be promised to resume).

use crate::{Outcome, PlannedStep, Saga};
use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::string::{String, ToString};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::pin::Pin;

/// A value that can be written to a [`SagaLog`] and read back.
pub trait Persist: Sized {
    /// The bytes.
    fn to_bytes(&self) -> Vec<u8>;
    /// The value from `bytes`; `None` when they are not one (the log is then taken as corrupt).
    fn from_bytes(bytes: &[u8]) -> Option<Self>;
}

impl Persist for () {
    fn to_bytes(&self) -> Vec<u8> {
        Vec::new()
    }
    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        bytes.is_empty().then_some(())
    }
}

impl Persist for String {
    fn to_bytes(&self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }
    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        core::str::from_utf8(bytes).ok().map(String::from)
    }
}

impl Persist for Vec<u8> {
    fn to_bytes(&self) -> Vec<u8> {
        self.clone()
    }
    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        Some(bytes.to_vec())
    }
}

impl Persist for bool {
    fn to_bytes(&self) -> Vec<u8> {
        Vec::from([u8::from(*self)])
    }
    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        match bytes {
            [0] => Some(false),
            [1] => Some(true),
            _ => None,
        }
    }
}

macro_rules! persist_int {
    ($($t:ty),*) => {$(
        impl Persist for $t {
            fn to_bytes(&self) -> Vec<u8> {
                self.to_le_bytes().to_vec()
            }
            fn from_bytes(bytes: &[u8]) -> Option<Self> {
                Some(Self::from_le_bytes(bytes.try_into().ok()?))
            }
        }
    )*};
}
persist_int!(u8, u16, u32, u64, i32, i64);

/// One line of a run's progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogEvent {
    /// A step succeeded, with its output.
    Done {
        /// The step.
        step: String,
        /// Its output ([`Persist`]).
        output: Vec<u8>,
    },
    /// A step failed: the saga is being undone from here.
    Failed {
        /// The step.
        step: String,
        /// What its error said.
        message: String,
    },
    /// A step's compensation ran.
    Compensated {
        /// The step.
        step: String,
    },
}

/// Where the progress of runs is written. A run is a name you choose (an order number): events of one run are read back in the order they were written.
pub trait SagaLog: Send + Sync {
    /// Write `event` for `run`; when this returns `Ok` it must not be lost (flushed, if the log promises to survive a power cut).
    ///
    /// # Errors
    ///
    /// The event could not be written; what the error says.
    fn append(&self, run: &str, event: &LogEvent) -> Result<(), String>;

    /// What was written for `run`, oldest first.
    ///
    /// # Errors
    ///
    /// The log could not be read; what the error says.
    fn read(&self, run: &str) -> Result<Vec<LogEvent>, String>;
}

/// The error of a durable saga: yours, or the log's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DurableError<E> {
    /// A step or a compensation returned this.
    Step(E),
    /// The log could not be written.
    Log(String),
    /// This step failed in an earlier life of the run (the text its error gave), and is not tried again.
    Recorded(String),
    /// A recorded output that does not decode: the log or the saga is not what wrote it.
    Corrupt,
}

impl<E: fmt::Display> fmt::Display for DurableError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Step(e) => e.fmt(f),
            Self::Log(e) => write!(f, "the saga log failed: {e}"),
            Self::Recorded(e) => write!(f, "failed before the restart: {e}"),
            Self::Corrupt => f.write_str("a recorded output did not decode"),
        }
    }
}

/// Why a run cannot be resumed with this saga.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResumeError {
    /// The log could not be read.
    Log(String),
    /// The log has steps this saga does not have in this order: another version of the saga wrote it. Nothing was run.
    Mismatch {
        /// The steps of the saga, in order.
        saga: Vec<String>,
        /// The steps in the log, in order.
        log: Vec<String>,
    },
}

impl fmt::Display for ResumeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Log(e) => write!(f, "the saga log could not be read: {e}"),
            Self::Mismatch { saga, log } => write!(
                f,
                "the log of this run has the steps {log:?} and the saga has {saga:?}"
            ),
        }
    }
}

/// What a guarded step is while it runs.
type StepFuture<'a, T, E> = Pin<Box<dyn Future<Output = Result<T, DurableError<E>>> + Send + 'a>>;

/// What a run's log says, read once when the saga is built.
struct Progress {
    done: BTreeMap<String, Vec<u8>>,
    order: Vec<String>,
    failed: Option<(String, String)>,
    compensated: Vec<String>,
}

struct Ctx {
    run: String,
    log: Arc<dyn SagaLog>,
    progress: Progress,
}

impl Ctx {
    fn write(&self, event: &LogEvent) -> Result<(), String> {
        self.log.append(&self.run, event)
    }
}

impl<In, Out, E> fmt::Debug for DurableSaga<'_, In, Out, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableSaga")
            .field("run", &self.ctx.run)
            .finish_non_exhaustive()
    }
}

/// A saga whose progress is written down. Built like [`Saga`], with a run name and a log; every output is [`Persist`] and every error is [`Display`](fmt::Display).
pub struct DurableSaga<'a, In, Out, E> {
    saga: Saga<'a, In, Out, DurableError<E>>,
    ctx: Arc<Ctx>,
}

impl<'a, In, Out, E> DurableSaga<'a, In, Out, E>
where
    In: Send + 'a,
    Out: Send + Clone + Persist + 'a,
    E: Send + fmt::Display + 'a,
{
    /// The first step of run `run`, written to `log`. Reads what the log already says about the run.
    ///
    /// # Errors
    ///
    /// The log could not be read.
    pub fn start<A, AFut, C, CFut>(
        run: &str,
        log: Arc<dyn SagaLog>,
        name: &'static str,
        action: A,
        compensation: C,
    ) -> Result<Self, ResumeError>
    where
        A: FnOnce(In) -> AFut + Send + 'a,
        AFut: Future<Output = Result<Out, E>> + Send + 'a,
        C: FnOnce(Out) -> CFut + Send + 'a,
        CFut: Future<Output = Result<(), E>> + Send + 'a,
    {
        let events = log.read(run).map_err(ResumeError::Log)?;
        let mut progress = Progress {
            done: BTreeMap::new(),
            order: Vec::new(),
            failed: None,
            compensated: Vec::new(),
        };
        for event in events {
            match event {
                LogEvent::Done { step, output } => {
                    progress.order.push(step.clone());
                    progress.done.insert(step, output);
                }
                LogEvent::Failed { step, message } => progress.failed = Some((step, message)),
                LogEvent::Compensated { step } => progress.compensated.push(step),
            }
        }
        let ctx = Arc::new(Ctx {
            run: run.to_string(),
            log,
            progress,
        });
        let saga = Saga::start(
            name,
            guarded_action(&ctx, name, action),
            guarded_compensation(&ctx, name, compensation),
        );
        Ok(Self { saga, ctx })
    }

    /// The next step.
    pub fn then<Next, A, AFut, C, CFut>(
        self,
        name: &'static str,
        action: A,
        compensation: C,
    ) -> DurableSaga<'a, In, Next, E>
    where
        Next: Send + Clone + Persist + 'a,
        A: FnOnce(Out) -> AFut + Send + 'a,
        AFut: Future<Output = Result<Next, E>> + Send + 'a,
        C: FnOnce(Next) -> CFut + Send + 'a,
        CFut: Future<Output = Result<(), E>> + Send + 'a,
    {
        let ctx = self.ctx;
        DurableSaga {
            saga: self.saga.then(
                name,
                guarded_action(&ctx, name, action),
                guarded_compensation(&ctx, name, compensation),
            ),
            ctx,
        }
    }

    /// Say in words what the step added last does (see [`Saga::describe`]).
    #[must_use]
    pub fn describe(mut self, description: impl Into<String>) -> Self {
        self.saga = self.saga.describe(description);
        self
    }

    /// The steps in order (see [`Saga::plan`]).
    #[must_use]
    pub fn plan(&self) -> Vec<PlannedStep> {
        self.saga.plan()
    }

    /// Run the saga from `input`, or finish what the log says was begun: steps in the log are read back and not run, the first step not in it runs, and a failure
    /// that was written is undone from where it stopped. `input` is only used if the first step is not in the log.
    ///
    /// # Errors
    ///
    /// The log does not fit this saga ([`ResumeError::Mismatch`]): nothing was run.
    pub async fn run(self, input: In) -> Result<Outcome<Out, DurableError<E>>, ResumeError> {
        let saga_steps: Vec<String> = self
            .saga
            .plan()
            .iter()
            .map(|p| p.name.to_string())
            .collect();
        let log_steps = &self.ctx.progress.order;
        if log_steps.len() > saga_steps.len()
            || log_steps.iter().zip(&saga_steps).any(|(a, b)| a != b)
        {
            return Err(ResumeError::Mismatch {
                saga: saga_steps,
                log: log_steps.clone(),
            });
        }
        Ok(self.saga.run(input).await)
    }
}

fn guarded_action<'a, I, O, E, A, F>(
    ctx: &Arc<Ctx>,
    name: &'static str,
    action: A,
) -> impl FnOnce(I) -> StepFuture<'a, O, E> + Send + 'a
where
    I: Send + 'a,
    O: Send + Persist + 'a,
    E: Send + fmt::Display + 'a,
    A: FnOnce(I) -> F + Send + 'a,
    F: Future<Output = Result<O, E>> + Send + 'a,
{
    let ctx = Arc::clone(ctx);
    move |input| {
        Box::pin(async move {
            if let Some(bytes) = ctx.progress.done.get(name) {
                return O::from_bytes(bytes).ok_or(DurableError::Corrupt);
            }
            if let Some((step, message)) = &ctx.progress.failed
                && step == name
            {
                return Err(DurableError::Recorded(message.clone()));
            }
            match action(input).await {
                Ok(out) => {
                    ctx.write(&LogEvent::Done {
                        step: name.to_string(),
                        output: out.to_bytes(),
                    })
                    .map_err(DurableError::Log)?;
                    Ok(out)
                }
                Err(e) => {
                    let message = e.to_string();
                    // written so that a crash during the undoing does not try the step again; a write that fails does not hide the step's own error
                    let _ = ctx.write(&LogEvent::Failed {
                        step: name.to_string(),
                        message,
                    });
                    Err(DurableError::Step(e))
                }
            }
        })
    }
}

fn guarded_compensation<'a, O, E, C, F>(
    ctx: &Arc<Ctx>,
    name: &'static str,
    compensation: C,
) -> impl FnOnce(O) -> StepFuture<'a, (), E> + Send + 'a
where
    O: Send + 'a,
    E: Send + 'a,
    C: FnOnce(O) -> F + Send + 'a,
    F: Future<Output = Result<(), E>> + Send + 'a,
{
    let ctx = Arc::clone(ctx);
    move |out| {
        Box::pin(async move {
            if ctx.progress.compensated.iter().any(|s| s == name) {
                return Ok(());
            }
            compensation(out).await.map_err(DurableError::Step)?;
            ctx.write(&LogEvent::Compensated {
                step: name.to_string(),
            })
            .map_err(DurableError::Log)
        })
    }
}
