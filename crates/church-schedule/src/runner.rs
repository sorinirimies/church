//! Executor-neutral runners: the caller supplies the wait.
use crate::Schedule;
use alloc::vec::Vec;
use core::future::Future;
use core::time::Duration;

/// Retry until the operation succeeds or the schedule stops. `sleep` supplies the executor's wait.
/// A schedule of `n` rounds allows `n` retries after the first attempt.
///
/// # Errors
///
/// Returns the last operation error when the schedule stops.
pub async fn retry_with_sleep<T, E, F, Fut, S, Sleep>(
    schedule: &Schedule<E>,
    mut op: F,
    mut sleep: S,
) -> Result<T, E>
where
    E: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
    S: FnMut(Duration) -> Sleep,
    Sleep: Future<Output = ()>,
{
    let mut step = schedule.start();
    loop {
        match op().await {
            Ok(value) => return Ok(value),
            Err(error) => match step(&error) {
                Some(delay) => sleep(delay).await,
                None => return Err(error),
            },
        }
    }
}

/// Retry only errors accepted by `should_retry`, using the supplied sleep.
///
/// # Errors
///
/// Returns the first refused error or the final error after the schedule stops.
pub async fn retry_if_with_sleep<T, E, F, Fut, S, Sleep>(
    schedule: &Schedule<E>,
    should_retry: impl Fn(&E) -> bool,
    mut op: F,
    mut sleep: S,
) -> Result<T, E>
where
    E: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
    S: FnMut(Duration) -> Sleep,
    Sleep: Future<Output = ()>,
{
    let mut step = schedule.start();
    loop {
        match op().await {
            Ok(value) => return Ok(value),
            Err(error) if !should_retry(&error) => return Err(error),
            Err(error) => match step(&error) {
                Some(delay) => sleep(delay).await,
                None => return Err(error),
            },
        }
    }
}

/// Retry with a caller-provided sleep, then give the last error to `fallback` if retries run out.
pub async fn retry_or_else_with_sleep<T, E, F, Fut, G, GFut, S, Sleep>(
    schedule: &Schedule<E>,
    op: F,
    fallback: G,
    sleep: S,
) -> T
where
    E: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
    G: FnOnce(E) -> GFut,
    GFut: Future<Output = T>,
    S: FnMut(Duration) -> Sleep,
    Sleep: Future<Output = ()>,
{
    match retry_with_sleep(schedule, op, sleep).await {
        Ok(value) => value,
        Err(error) => fallback(error).await,
    }
}

/// The condition remained false when a repeat schedule stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConditionNotMet<T> {
    /// Number of attempts.
    pub attempts: u32,
    /// Last value produced.
    pub last: T,
}

impl<T> core::fmt::Display for ConditionNotMet<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "the condition was not met after {} attempts",
            self.attempts
        )
    }
}

impl<T: core::fmt::Debug> core::error::Error for ConditionNotMet<T> {}

/// Repeat until `done` accepts the result, using the supplied sleep.
///
/// # Errors
///
/// Returns the last value and attempt count when the schedule stops first.
pub async fn repeat_until_with_sleep<T, F, Fut, S, Sleep>(
    schedule: &Schedule<T>,
    done: impl Fn(&T) -> bool,
    mut op: F,
    mut sleep: S,
) -> Result<T, ConditionNotMet<T>>
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
    S: FnMut(Duration) -> Sleep,
    Sleep: Future<Output = ()>,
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

/// Repeat and collect values while `keep` accepts them, using the supplied sleep. The first rejected value is included.
pub async fn repeat_while_with_sleep<T, F, Fut, S, Sleep>(
    schedule: &Schedule<T>,
    keep: impl Fn(&T) -> bool,
    mut op: F,
    mut sleep: S,
) -> Vec<T>
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
    S: FnMut(Duration) -> Sleep,
    Sleep: Future<Output = ()>,
{
    let mut step = schedule.start();
    let mut values = Vec::new();
    loop {
        let value = op().await;
        let delay = if keep(&value) { step(&value) } else { None };
        values.push(value);
        match delay {
            Some(delay) => sleep(delay).await,
            None => return values,
        }
    }
}

/// Repeat an operation that can fail, using the supplied sleep. The first failure is returned; a later one is passed to `on_error` with the repeat number.
///
/// # Errors
///
/// Returns the error from the first operation.
pub async fn repeat_or_else_with_sleep<T, E, F, Fut, G, GFut, S, Sleep>(
    schedule: &Schedule<T>,
    mut op: F,
    on_error: G,
    mut sleep: S,
) -> Result<T, E>
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
    G: FnOnce(E, u32) -> GFut,
    GFut: Future<Output = T>,
    S: FnMut(Duration) -> Sleep,
    Sleep: Future<Output = ()>,
{
    let mut step = schedule.start();
    let mut last = op().await?;
    let mut run = 0u32;
    while let Some(delay) = step(&last) {
        sleep(delay).await;
        run = run.saturating_add(1);
        match op().await {
            Ok(value) => last = value,
            Err(error) => return Ok(on_error(error, run).await),
        }
    }
    Ok(last)
}

/// Repeat with caller-supplied sleep until complete or `deadline` resolves. Returns `None` when the deadline wins.
/// Completed work wins a tie, but the deadline is checked before each repeat after the first run.
/// Dropping the repeat cancels its active operation.
pub async fn repeat_with_deadline<T, F, Fut, S, Sleep, D>(
    schedule: &Schedule<T>,
    op: F,
    mut sleep: S,
    deadline: D,
) -> Option<T>
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
    S: FnMut(Duration) -> Sleep,
    Sleep: Future<Output = ()>,
    D: Future<Output = ()>,
{
    let mut work = core::pin::pin!(repeat_with_sleep(schedule, op, |delay| {
        let wait = sleep(delay);
        async move {
            wait.await;
            // Even an immediately ready wait must give the deadline a poll before the next run.
            let mut yielded = false;
            core::future::poll_fn(|cx| {
                if yielded {
                    core::task::Poll::Ready(())
                } else {
                    yielded = true;
                    cx.waker().wake_by_ref();
                    core::task::Poll::Pending
                }
            })
            .await;
        }
    }));
    let mut deadline = core::pin::pin!(deadline);
    core::future::poll_fn(|cx| {
        if let core::task::Poll::Ready(value) = work.as_mut().poll(cx) {
            return core::task::Poll::Ready(Some(value));
        }
        if deadline.as_mut().poll(cx).is_ready() {
            return core::task::Poll::Ready(None);
        }
        core::task::Poll::Pending
    })
    .await
}

/// Run once, then repeat according to the schedule; `sleep` supplies the executor's wait.
pub async fn repeat_with_sleep<T, F, Fut, S, Sleep>(
    schedule: &Schedule<T>,
    mut op: F,
    mut sleep: S,
) -> T
where
    T: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
    S: FnMut(Duration) -> Sleep,
    Sleep: Future<Output = ()>,
{
    let mut step = schedule.start();
    let mut last = op().await;
    while let Some(delay) = step(&last) {
        sleep(delay).await;
        last = op().await;
    }
    last
}
