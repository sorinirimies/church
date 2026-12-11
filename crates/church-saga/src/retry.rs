//! Retrying and bounding the steps of a saga, without a runtime: the crate is `no_std`, so the waiting is **given** (a `sleep` function you pass in: `tokio::time::sleep`,
//! a hardware timer, anything that returns a future), and the schedule is the one from `church-schedule`.
//!
//! A compensation that failed once usually only needs another try, and the saga cannot give up on undoing: wrap it.
//!
//! ```
//! # #[cfg(feature = "retry")] {
//! use church_saga::{retried, Saga};
//! use church_schedule::Schedule;
//! use std::sync::atomic::{AtomicU32, Ordering};
//! use std::time::Duration;
//!
//! # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
//! let tries = AtomicU32::new(0);
//! let tries = &tries;
//! // the undo fails twice and works the third time; the saga sees only the end of it
//! let undo = retried(
//!     Schedule::constant(Duration::from_millis(1)).take(5),
//!     tokio::time::sleep,
//!     move || async move {
//!         if tries.fetch_add(1, Ordering::SeqCst) < 2 { Err("busy".to_string()) } else { Ok(()) }
//!     },
//! );
//! let outcome = Saga::start("reserve", |n: u32| async move { Ok::<_, String>(n) }, move |_| undo)
//!     .then("charge", |_| async { Err::<u32, _>("declined".to_string()) }, |_| async { Ok(()) })
//!     .run(1)
//!     .await;
//! assert_eq!(outcome.compensated, ["reserve"]);
//! assert_eq!(tries.load(Ordering::SeqCst), 3);
//! # });
//! # }
//! ```

#[cfg(feature = "retry")]
use church_schedule::Schedule;
use core::future::Future;
#[cfg(feature = "retry")]
use core::time::Duration;

#[cfg(feature = "retry")]
/// Call `attempt` until it succeeds or `schedule` has no more delays: after each failure wait the next delay (with `sleep`) and call it again. The first call is at
/// once. The error of the **last** attempt is the one returned. A schedule that never ends tries for ever.
///
/// # Errors
///
/// What the last attempt gave, when every attempt failed.
pub async fn retried<T, E: 'static, F, Fut, S, SFut>(
    schedule: Schedule<E>,
    sleep: S,
    mut attempt: F,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
    S: Fn(Duration) -> SFut,
    SFut: Future<Output = ()>,
{
    let mut next = schedule.start();
    loop {
        match attempt().await {
            Ok(v) => return Ok(v),
            Err(e) => match next(&e) {
                Some(delay) => sleep(delay).await,
                None => return Err(e),
            },
        }
    }
}

/// Why a bounded step ended without finishing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Bounded<E> {
    /// The step failed with its own error.
    Failed(E),
    /// The time given to it ran out first.
    TimedOut,
}

impl<E: core::fmt::Display> core::fmt::Display for Bounded<E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Failed(e) => e.fmt(f),
            Self::TimedOut => f.write_str("the step ran out of time"),
        }
    }
}

/// Run `step`, but give up on it when `timer` finishes first: the timer is a future you make (`tokio::time::sleep(limit)`), so nothing here needs a runtime. A step that
/// ran out of time is dropped where it stood: make it safe to drop (and its effect idempotent), as for any cancelled future.
///
/// # Errors
///
/// [`Bounded::Failed`] with the step's error, or [`Bounded::TimedOut`] when the timer finished first.
pub async fn bounded<T, E, Fut, Timer>(timer: Timer, step: Fut) -> Result<T, Bounded<E>>
where
    Fut: Future<Output = Result<T, E>>,
    Timer: Future<Output = ()>,
{
    let mut step = core::pin::pin!(step);
    let mut timer = core::pin::pin!(timer);
    core::future::poll_fn(|cx| {
        // the step gets its chance first: one that finishes in the poll the timer fires in is a success
        if let core::task::Poll::Ready(r) = step.as_mut().poll(cx) {
            return core::task::Poll::Ready(r.map_err(Bounded::Failed));
        }
        if timer.as_mut().poll(cx).is_ready() {
            return core::task::Poll::Ready(Err(Bounded::TimedOut));
        }
        core::task::Poll::Pending
    })
    .await
}
