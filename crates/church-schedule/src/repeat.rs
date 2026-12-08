//! Repeating an operation that succeeds, under a [`Schedule`] whose input is the value the last run produced.

use crate::schedule::Schedule;
use std::future::Future;
use std::time::Duration;
use tokio::time::{error::Elapsed, sleep, timeout};

/// Run `op` once, then again as long as the schedule says, waiting between runs; the last value is the answer. A schedule of `n` rounds means `n` more runs.
pub async fn repeat<T, F, Fut>(schedule: &Schedule<T>, mut op: F) -> T
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    let mut step = schedule.start();
    let mut last = op().await;
    while let Some(delay) = step(&last) {
        sleep(delay).await;
        last = op().await;
    }
    last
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
    mut op: F,
) -> Vec<T>
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    let mut step = schedule.start();
    let mut out = Vec::new();
    loop {
        out.push(op().await);
        let last = out.last().expect("a value was just pushed");
        if !keep(last) {
            return out;
        }
        match step(last) {
            Some(delay) => sleep(delay).await,
            None => return out,
        }
    }
}

/// The condition was still false when the schedule ran out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConditionNotMet<T> {
    /// How many times `op` ran.
    pub attempts: u32,
    /// The last value it produced.
    pub last: T,
}

impl<T> std::fmt::Display for ConditionNotMet<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the condition was not met after {} attempts",
            self.attempts
        )
    }
}

impl<T: std::fmt::Debug> std::error::Error for ConditionNotMet<T> {}

/// Run `op` until `done` accepts its value (polling), waiting as the schedule says between runs. If the schedule runs out first, [`ConditionNotMet`] carries the
/// last value.
///
/// # Errors
///
/// [`ConditionNotMet`] when the schedule ends before `done` is satisfied.
pub async fn repeat_until<T, F, Fut>(
    schedule: &Schedule<T>,
    done: impl Fn(&T) -> bool,
    mut op: F,
) -> Result<T, ConditionNotMet<T>>
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    let mut step = schedule.start();
    let mut attempts = 0u32;
    loop {
        let value = op().await;
        attempts = attempts.saturating_add(1);
        if done(&value) {
            return Ok(value);
        }
        match step(&value) {
            Some(delay) => sleep(delay).await,
            None => {
                return Err(ConditionNotMet {
                    attempts,
                    last: value,
                });
            }
        }
    }
}

/// Repeat an operation that can fail. The first failure is returned as it is; a failure in a later run goes to `on_error(error, run_number)` and what that
/// returns is the answer (`run_number` is 1 for the first repeat).
///
/// # Errors
///
/// The error of the first run.
pub async fn repeat_or_else<T, E, F, Fut, G, GFut>(
    schedule: &Schedule<T>,
    mut op: F,
    on_error: G,
) -> Result<T, E>
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
    G: FnOnce(E, u32) -> GFut,
    GFut: Future<Output = T>,
{
    let mut step = schedule.start();
    let mut last = op().await?;
    let mut run = 0u32;
    while let Some(delay) = step(&last) {
        sleep(delay).await;
        run += 1;
        match op().await {
            Ok(v) => last = v,
            Err(e) => return Ok(on_error(e, run).await),
        }
    }
    Ok(last)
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
