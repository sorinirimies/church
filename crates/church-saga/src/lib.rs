//! Sagas: a chain of steps, each with a **compensation** that undoes it. If a step fails, the compensations of the steps that already succeeded run, newest first,
//! so a multi-step operation across services that cannot share a transaction still ends either done or undone.
//!
//! The chain is typed: each step receives the output of the step before it, and the saga returns the output of the last, so a mismatch is a compile error and not a cast
//! that fails at run time. Ported from the saga in [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit).
//!
//! ```
//! use church_saga::Saga;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let outcome = Saga::start("reserve stock", |()| async { Ok::<_, String>(7u32) }, |_reserved| async { Ok(()) })
//!     .then("charge card", |reserved| async move { Ok::<_, String>(reserved * 10) }, |_charged| async { Ok(()) })
//!     .then("ship", |charged| async move { Err::<u64, _>(format!("no courier for {charged}")) }, |_| async { Ok(()) })
//!     .run(())
//!     .await;
//! // "ship" failed, so "charge card" and then "reserve stock" were undone, in that order
//! assert_eq!(outcome.failure().map(|f| f.step), Some("ship"));
//! assert_eq!(outcome.compensated, ["charge card", "reserve stock"]);
//! # }
//! ```

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

mod retry;
// durable sagas share their log through an `Arc`: not on a chip with no atomic compare-and-swap
#[cfg(target_has_atomic = "ptr")]
mod durable;
#[cfg(feature = "std")]
mod file_log;
#[cfg(feature = "std")]
mod recover;

#[cfg(target_has_atomic = "ptr")]
pub use durable::{
    DurableError, DurableSaga, LogEvent, Persist, RecoveryStatus, ResumeError, SagaLog,
};
#[cfg(feature = "std")]
pub use file_log::{FileSagaLog, MemoryLog};
#[cfg(feature = "std")]
pub use recover::{RunReport, describe_runs};
#[cfg(feature = "retry")]
pub use retry::retried;
pub use retry::{Bounded, bounded};

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::Pin;

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A step failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepFailure<E> {
    /// The name of the step that failed.
    pub step: &'static str,
    /// Its error.
    pub error: E,
}

impl<E: core::fmt::Display> core::fmt::Display for StepFailure<E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "saga step {:?} failed: {}", self.step, self.error)
    }
}

impl<E: core::error::Error + 'static> core::error::Error for StepFailure<E> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// A compensation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompensationFailure<E> {
    /// The name of the step whose compensation failed.
    pub step: &'static str,
    /// The error of the compensation.
    pub error: E,
}

impl<E: core::fmt::Display> core::fmt::Display for CompensationFailure<E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "the compensation of saga step {:?} failed: {}",
            self.step, self.error
        )
    }
}

impl<E: core::error::Error + 'static> core::error::Error for CompensationFailure<E> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// How a saga ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome<T, E> {
    /// The output of the last step, or the step that failed.
    pub result: Result<T, StepFailure<E>>,
    /// The steps that ran and succeeded, in order.
    pub completed: Vec<&'static str>,
    /// The steps whose compensation ran and succeeded, in the order they ran (newest step first).
    pub compensated: Vec<&'static str>,
    /// Compensations that failed. Whatever they did not undo is left as it was: needs a person or a retry.
    pub compensation_failures: Vec<CompensationFailure<E>>,
}

impl<T, E> Outcome<T, E> {
    /// Whether every step succeeded.
    #[must_use]
    pub fn is_success(&self) -> bool {
        self.result.is_ok()
    }

    /// The step that failed, if one did.
    #[must_use]
    pub fn failure(&self) -> Option<&StepFailure<E>> {
        self.result.as_ref().err()
    }

    /// Whether the saga failed and every completed step was compensated. Completed irreversible steps make this false.
    #[must_use]
    pub fn fully_compensated(&self) -> bool {
        self.result.is_err()
            && self.compensation_failures.is_empty()
            && self.completed.len() == self.compensated.len()
    }
}

/// What to do when a compensation itself fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnCompensationFailure {
    /// Keep undoing the remaining steps and report what failed (the default: undo as much as possible).
    #[default]
    Continue,
    /// Stop at the first compensation that fails.
    Stop,
}

/// A compensation that has been remembered for a step that succeeded, ready to run.
struct Undo<'a, E> {
    step: &'static str,
    run: Box<dyn FnOnce() -> BoxFuture<'a, Result<(), E>> + Send + 'a>,
}

/// What running the steps so far gave: the compensations to run if a later step fails, the names completed, and the output or the failure.
struct Stage<'a, Out, E> {
    undos: Vec<Undo<'a, E>>,
    completed: Vec<&'static str>,
    result: Result<Out, StepFailure<E>>,
}

type StageFn<'a, In, Out, E> =
    Box<dyn FnOnce(In, Journal<'a, E>) -> BoxFuture<'a, Stage<'a, Out, E>> + Send + 'a>;

/// Where the compensations of the steps that succeeded are also written as they are earned, when a saga is run with [`Saga::run_guarded`]: a future that is
/// dropped half way still leaves them somewhere. Nothing without the standard library (a lock is needed): there compensations are only kept by the running saga.
struct Journal<'a, E> {
    #[cfg(feature = "std")]
    shared: Option<alloc::sync::Arc<std::sync::Mutex<Vec<Undo<'a, E>>>>>,
    #[cfg(not(feature = "std"))]
    _marker: core::marker::PhantomData<fn(&'a E)>,
}

impl<E> Clone for Journal<'_, E> {
    fn clone(&self) -> Self {
        Self {
            #[cfg(feature = "std")]
            shared: self.shared.clone(),
            #[cfg(not(feature = "std"))]
            _marker: core::marker::PhantomData,
        }
    }
}

impl<'a, E> Journal<'a, E> {
    fn off() -> Self {
        Self {
            #[cfg(feature = "std")]
            shared: None,
            #[cfg(not(feature = "std"))]
            _marker: core::marker::PhantomData,
        }
    }

    /// Remember `undo`: in the journal when there is one, else in the running saga's own list.
    #[cfg_attr(
        not(feature = "std"),
        allow(
            clippy::unused_self,
            reason = "without std the journal is an empty marker"
        )
    )]
    fn keep(&self, undos: &mut Vec<Undo<'a, E>>, undo: Undo<'a, E>) {
        #[cfg(feature = "std")]
        if let Some(shared) = &self.shared {
            shared
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(undo);
            return;
        }
        undos.push(undo);
    }
}

/// One step of a saga as it will run, without running it: what [`Saga::plan`] lists, so a saga can be shown to a person (plan, show, apply) before it
/// touches anything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedStep {
    /// The step's name: the one in [`Outcome`] and in a failure.
    pub name: &'static str,
    /// What the step does, in words for a person ([`Saga::describe`]); empty until given.
    pub description: String,
    /// Whether the step has a compensation. A step that has none ([`Saga::then_irreversible`]) cannot be undone if a later one fails.
    pub reversible: bool,
}

/// A saga being built. `In` is what it starts from, `Out` what the steps so far produce.
pub struct Saga<'a, In, Out, E> {
    stage: StageFn<'a, In, Out, E>,
    plan: Vec<PlannedStep>,
    on_compensation_failure: OnCompensationFailure,
}

impl<'a, In: Send + 'a, Out: Send + 'a, E: Send + 'a> Saga<'a, In, Out, E> {
    /// The first step: `action` turns the saga's input into a value; `compensation` undoes it, given that value.
    pub fn start<A, AFut, C, CFut>(name: &'static str, action: A, compensation: C) -> Self
    where
        A: FnOnce(In) -> AFut + Send + 'a,
        AFut: Future<Output = Result<Out, E>> + Send + 'a,
        C: FnOnce(Out) -> CFut + Send + 'a,
        CFut: Future<Output = Result<(), E>> + Send + 'a,
        Out: Clone,
    {
        Self {
            stage: Box::new(move |input, journal| {
                Box::pin(async move {
                    match action(input).await {
                        Ok(out) => {
                            let kept = out.clone();
                            let mut undos = Vec::new();
                            journal.keep(
                                &mut undos,
                                Undo {
                                    step: name,
                                    run: Box::new(move || Box::pin(compensation(kept))),
                                },
                            );
                            Stage {
                                undos,
                                completed: vec![name],
                                result: Ok(out),
                            }
                        }
                        Err(error) => Stage {
                            undos: Vec::new(),
                            completed: Vec::new(),
                            result: Err(StepFailure { step: name, error }),
                        },
                    }
                })
            }),
            plan: vec![PlannedStep {
                name,
                description: String::new(),
                reversible: true,
            }],
            on_compensation_failure: OnCompensationFailure::default(),
        }
    }

    /// The next step: `action` gets the output of the step before and produces a new value; `compensation` undoes it, given that value.
    pub fn then<Next, A, AFut, C, CFut>(
        self,
        name: &'static str,
        action: A,
        compensation: C,
    ) -> Saga<'a, In, Next, E>
    where
        Next: Send + Clone + 'a,
        A: FnOnce(Out) -> AFut + Send + 'a,
        AFut: Future<Output = Result<Next, E>> + Send + 'a,
        C: FnOnce(Next) -> CFut + Send + 'a,
        CFut: Future<Output = Result<(), E>> + Send + 'a,
    {
        self.then_step(name, action, compensation, true)
    }

    fn then_step<Next, A, AFut, C, CFut>(
        self,
        name: &'static str,
        action: A,
        compensation: C,
        reversible: bool,
    ) -> Saga<'a, In, Next, E>
    where
        Next: Send + Clone + 'a,
        A: FnOnce(Out) -> AFut + Send + 'a,
        AFut: Future<Output = Result<Next, E>> + Send + 'a,
        C: FnOnce(Next) -> CFut + Send + 'a,
        CFut: Future<Output = Result<(), E>> + Send + 'a,
    {
        let previous = self.stage;
        let mut plan = self.plan;
        plan.push(PlannedStep {
            name,
            description: String::new(),
            reversible,
        });
        Saga {
            plan,
            stage: Box::new(move |input, journal| {
                Box::pin(async move {
                    let Stage {
                        mut undos,
                        mut completed,
                        result,
                    } = previous(input, journal.clone()).await;
                    let out = match result {
                        Ok(out) => out,
                        Err(failure) => {
                            return Stage {
                                undos,
                                completed,
                                result: Err(failure),
                            };
                        }
                    };
                    match action(out).await {
                        Ok(next) => {
                            if reversible {
                                let kept = next.clone();
                                journal.keep(
                                    &mut undos,
                                    Undo {
                                        step: name,
                                        run: Box::new(move || Box::pin(compensation(kept))),
                                    },
                                );
                            }
                            completed.push(name);
                            Stage {
                                undos,
                                completed,
                                result: Ok(next),
                            }
                        }
                        Err(error) => Stage {
                            undos,
                            completed,
                            result: Err(StepFailure { step: name, error }),
                        },
                    }
                })
            }),
            on_compensation_failure: self.on_compensation_failure,
        }
    }

    /// A step without a compensation. If it succeeds and a later step fails, the outcome cannot be fully compensated, even if the step was read-only.
    pub fn then_irreversible<Next, A, AFut>(
        self,
        name: &'static str,
        action: A,
    ) -> Saga<'a, In, Next, E>
    where
        Next: Send + Clone + 'a,
        A: FnOnce(Out) -> AFut + Send + 'a,
        AFut: Future<Output = Result<Next, E>> + Send + 'a,
    {
        self.then_step(name, action, |_| async { Ok(()) }, false)
    }

    /// Say in words what the step added last does, for [`plan`](Self::plan). Nothing runs differently.
    #[must_use]
    pub fn describe(mut self, description: impl Into<String>) -> Self {
        if let Some(last) = self.plan.last_mut() {
            last.description = description.into();
        }
        self
    }

    /// The steps in the order they run, with their descriptions and whether each can be undone: a dry run. Nothing is run, no closure is called, so it can be
    /// shown to a person and confirmed before [`run`](Self::run). Compensations run in the opposite order.
    #[must_use]
    pub fn plan(&self) -> Vec<PlannedStep> {
        self.plan.clone()
    }

    /// What to do when a compensation fails.
    #[must_use]
    pub fn on_compensation_failure(mut self, policy: OnCompensationFailure) -> Self {
        self.on_compensation_failure = policy;
        self
    }

    /// Run the saga from `input`. On a failed step, the compensations of the steps that succeeded run newest first. A future dropped mid-way leaves its
    /// compensations unrun: run a saga to the end, in a task you do not cancel, or use [`run_guarded`](Self::run_guarded).
    pub async fn run(self, input: In) -> Outcome<Out, E> {
        let policy = self.on_compensation_failure;
        let Stage {
            undos,
            completed,
            result,
        } = (self.stage)(input, Journal::off()).await;
        let (compensated, compensation_failures) = if result.is_err() {
            compensate(undos, policy).await
        } else {
            (Vec::new(), Vec::new())
        };
        Outcome {
            result,
            completed,
            compensated,
            compensation_failures,
        }
    }

    /// [`run`](Self::run), but a future that is **dropped half way** (a cancelled task, a `select!` that went the other way, a timeout) does not leave what was done
    /// undone-able: the compensations of the steps that had succeeded are handed to `on_cancel` as a [`Rollback`], synchronously, from the drop. A drop
    /// cannot wait, so what to do with it is yours: run it on a task (`|r| { tokio::spawn(r.run()); }`), or keep it to run later. Only called when something had
    /// succeeded and the saga had not finished (a saga that ran to its end, or was dropped before its first step succeeded, calls nothing).
    ///
    /// A step or compensation running when dropped is **not** handed over: it may have partly run. Make each safe to cancel and reconcile its effects.
    /// During rollback, the callback receives only the compensations not yet started.
    #[cfg(feature = "std")]
    pub async fn run_guarded<G>(self, input: In, on_cancel: G) -> Outcome<Out, E>
    where
        G: FnOnce(Rollback<'a, E>) + Send,
        E: 'a,
    {
        let policy = self.on_compensation_failure;
        let shared = alloc::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut guard = CancelGuard {
            shared: alloc::sync::Arc::clone(&shared),
            policy,
            on_cancel: Some(on_cancel),
        };
        let Stage {
            undos: _,
            completed,
            result,
        } = (self.stage)(
            input,
            Journal {
                shared: Some(alloc::sync::Arc::clone(&shared)),
            },
        )
        .await;
        let (compensated, compensation_failures) = if result.is_err() {
            compensate_guarded(&shared, policy).await
        } else {
            (Vec::new(), Vec::new())
        };
        guard.on_cancel = None;
        Outcome {
            result,
            completed,
            compensated,
            compensation_failures,
        }
    }
}

/// Run the compensations `next` gives, one after the other, until it has none left or one fails under [`OnCompensationFailure::Stop`]: which steps were
/// undone, and which compensations failed. The one loop behind every rollback.
async fn compensate_each<'a, E>(
    mut next: impl FnMut() -> Option<Undo<'a, E>>,
    policy: OnCompensationFailure,
) -> (Vec<&'static str>, Vec<CompensationFailure<E>>) {
    let (mut compensated, mut failures) = (Vec::new(), Vec::new());
    while let Some(undo) = next() {
        match (undo.run)().await {
            Ok(()) => compensated.push(undo.step),
            Err(error) => {
                failures.push(CompensationFailure {
                    step: undo.step,
                    error,
                });
                if policy == OnCompensationFailure::Stop {
                    break;
                }
            }
        }
    }
    (compensated, failures)
}

/// Run `undos` newest first.
async fn compensate<'a, E>(
    mut undos: Vec<Undo<'a, E>>,
    policy: OnCompensationFailure,
) -> (Vec<&'static str>, Vec<CompensationFailure<E>>) {
    compensate_each(|| undos.pop(), policy).await
}

/// Compensate from the journal, leaving all not-yet-started undos available to the drop guard: each is taken out only when its turn comes.
#[cfg(feature = "std")]
async fn compensate_guarded<'a, E>(
    shared: &std::sync::Mutex<Vec<Undo<'a, E>>>,
    policy: OnCompensationFailure,
) -> (Vec<&'static str>, Vec<CompensationFailure<E>>) {
    let next = || {
        shared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop()
    };
    compensate_each(next, policy).await
}

/// The compensations of the steps of a saga that had succeeded when its future was dropped ([`Saga::run_guarded`]), ready to run.
#[cfg(feature = "std")]
pub struct Rollback<'a, E> {
    undos: Vec<Undo<'a, E>>,
    policy: OnCompensationFailure,
}

#[cfg(feature = "std")]
impl<E> core::fmt::Debug for Rollback<'_, E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Rollback")
            .field("steps", &self.steps())
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "std")]
impl<'a, E> Rollback<'a, E> {
    /// The steps that will be undone, in the order they ran (they are undone the other way round).
    #[must_use]
    pub fn steps(&self) -> Vec<&'static str> {
        self.undos.iter().map(|u| u.step).collect()
    }

    /// Undo them, newest first: which were undone, and which compensations failed.
    pub async fn run(self) -> (Vec<&'static str>, Vec<CompensationFailure<E>>) {
        compensate(self.undos, self.policy).await
    }
}

/// Hands the compensations over when the future of [`Saga::run_guarded`] is dropped before it finished.
#[cfg(feature = "std")]
struct CancelGuard<'a, E, G: FnOnce(Rollback<'a, E>)> {
    shared: alloc::sync::Arc<std::sync::Mutex<Vec<Undo<'a, E>>>>,
    policy: OnCompensationFailure,
    on_cancel: Option<G>,
}

#[cfg(feature = "std")]
impl<'a, E, G: FnOnce(Rollback<'a, E>)> Drop for CancelGuard<'a, E, G> {
    fn drop(&mut self) {
        let Some(on_cancel) = self.on_cancel.take() else {
            return;
        };
        let undos = core::mem::take(
            &mut *self
                .shared
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        if !undos.is_empty() {
            on_cancel(Rollback {
                undos,
                policy: self.policy,
            });
        }
    }
}

/// Run several sagas at the same time, each with its input, and return how each ended, in the order given. They are independent: one failing (and
/// undoing its own steps) does not stop or undo the others. They run on the task that awaits this, taking turns; nothing is spawned.
pub async fn run_all<'a, In, Out, E>(
    sagas: impl IntoIterator<Item = (Saga<'a, In, Out, E>, In)>,
) -> Vec<Outcome<Out, E>>
where
    In: Send + 'a,
    Out: Send + 'a,
    E: Send + 'a,
{
    let mut running: Vec<_> = sagas
        .into_iter()
        .map(|(saga, input)| Box::pin(saga.run(input)))
        .collect();
    let mut done: Vec<Option<Outcome<Out, E>>> = running.iter().map(|_| None).collect();
    core::future::poll_fn(|cx| {
        for (saga, slot) in running.iter_mut().zip(done.iter_mut()) {
            if slot.is_none()
                && let core::task::Poll::Ready(outcome) = saga.as_mut().poll(cx)
            {
                *slot = Some(outcome);
            }
        }
        if done.iter().all(Option::is_some) {
            core::task::Poll::Ready(())
        } else {
            core::task::Poll::Pending
        }
    })
    .await;
    done.into_iter().flatten().collect()
}

/// Run independent sagas together, handing each unfinished saga's pending compensations to `on_cancel` if the batch is dropped.
/// The index is the saga's original position. A running action or compensation cannot be handed over; it must be safe to cancel and reconcile.
/// Completed outcomes are returned in input order only when the entire batch finishes. No tasks are spawned.
#[cfg(feature = "std")]
pub async fn run_all_guarded<'a, In, Out, E, G>(
    sagas: impl IntoIterator<Item = (Saga<'a, In, Out, E>, In)>,
    on_cancel: G,
) -> Vec<Outcome<Out, E>>
where
    In: Send + 'a,
    Out: Send + 'a,
    E: Send + 'a,
    G: Fn(usize, Rollback<'a, E>) + Send + Sync + 'a,
{
    let on_cancel = alloc::sync::Arc::new(on_cancel);
    let mut running: Vec<_> = sagas
        .into_iter()
        .enumerate()
        .map(|(index, (saga, input))| {
            let callback = alloc::sync::Arc::clone(&on_cancel);
            Box::pin(saga.run_guarded(input, move |rollback| callback(index, rollback)))
        })
        .collect();
    let mut done: Vec<Option<Outcome<Out, E>>> = running.iter().map(|_| None).collect();
    core::future::poll_fn(|cx| {
        for (saga, slot) in running.iter_mut().zip(done.iter_mut()) {
            if slot.is_none()
                && let core::task::Poll::Ready(outcome) = saga.as_mut().poll(cx)
            {
                *slot = Some(outcome);
            }
        }
        if done.iter().all(Option::is_some) {
            core::task::Poll::Ready(())
        } else {
            core::task::Poll::Pending
        }
    })
    .await;
    done.into_iter().flatten().collect()
}

impl<In, Out, E> core::fmt::Debug for Saga<'_, In, Out, E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Saga").finish_non_exhaustive()
    }
}

/// The README's examples are compiled and run with the doc tests, so they cannot go stale.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
