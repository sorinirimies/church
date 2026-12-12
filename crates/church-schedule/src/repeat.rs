//! Repeating an operation that succeeds, under a [`Schedule`] whose input is the value the last run produced.

use crate::ConditionNotMet;
use crate::schedule::Schedule;
use std::future::Future;
use std::time::Duration;
use tokio::time::{error::Elapsed, sleep, timeout};

/// Run `op` once, then again as long as the schedule says, waiting between runs; the last value is the answer. A schedule of `n` rounds means `n` more runs.
pub async fn repeat<T, F, Fut>(schedule: &Schedule<T>, op: F) -> T
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    crate::repeat_with_sleep(schedule, op, sleep).await
}

/// Every value produced, in order: the first run and each repeat the schedule allows.
pub async fn repeat_and_collect<T, F, Fut>(schedule: &Schedule<T>, mut op: F) -> Vec<T>
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    repeat_while(schedule, |_| true, &mut op).await
}

/// Run `op` and collect its values for as long as `keep` accepts them (the value that is not accepted is collected too) and the schedule allows.
pub async fn repeat_while<T, F, Fut>(
    schedule: &Schedule<T>,
    keep: impl Fn(&T) -> bool,
    op: F,
) -> Vec<T>
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    crate::repeat_while_with_sleep(schedule, keep, op, sleep).await
}

/// Run `op` until `done` accepts its value (polling), waiting as the schedule says between runs. If the schedule runs out first, [`ConditionNotMet`] carries the
/// last value.
///
/// # Errors
///
/// [`ConditionNotMet`] when the schedule ends before `done` is satisfied.
pub async fn repeat_until<T, F, Fut>(
    schedule: &Schedule<T>,
    done: impl Fn(&T) -> bool,
    op: F,
) -> Result<T, ConditionNotMet<T>>
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    crate::repeat_until_with_sleep(schedule, done, op, sleep).await
}

/// Repeat an operation that can fail. The first failure is returned as it is; a failure in a later run goes to `on_error(error, run_number)` and what that
/// returns is the answer (`run_number` is 1 for the first repeat).
///
/// # Errors
///
/// The error of the first run.
pub async fn repeat_or_else<T, E, F, Fut, G, GFut>(
    schedule: &Schedule<T>,
    op: F,
    on_error: G,
) -> Result<T, E>
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
    G: FnOnce(E, u32) -> GFut,
    GFut: Future<Output = T>,
{
    crate::repeat_or_else_with_sleep(schedule, op, on_error, sleep).await
}

/// [`repeat`] that gives up after `limit` altogether, delays included.
///
/// # Errors
///
/// [`Elapsed`] when `limit` passes before the schedule is done.
pub async fn repeat_with_timeout<T, F, Fut>(
    limit: Duration,
    schedule: &Schedule<T>,
    op: F,
) -> Result<T, Elapsed>
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    timeout(limit, repeat(schedule, op)).await
}
