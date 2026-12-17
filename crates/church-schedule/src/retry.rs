//! Retrying an operation that can fail, under a [`Schedule`] whose input is the error of the attempt that just failed.

use crate::schedule::Schedule;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// Run `op`; when it fails, wait as the schedule says and run it again, until it succeeds or the schedule stops, and then return the last error.
///
/// A schedule of `n` rounds means `n` retries: `n + 1` attempts in all.
///
/// # Errors
///
/// The last operation error when the schedule is exhausted.
pub async fn retry<T, E, F, Fut>(schedule: &Schedule<E>, op: F) -> Result<T, E>
where
    E: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    crate::retry_with_sleep(schedule, op, sleep).await
}

/// Like [`retry`], but only an error that `should_retry` accepts is retried; any other is returned at once (and does not use up a round).
///
/// # Errors
///
/// The last operation error when the schedule is exhausted or the predicate refuses it.
pub async fn retry_if<T, E, F, Fut>(
    schedule: &Schedule<E>,
    should_retry: impl Fn(&E) -> bool,
    op: F,
) -> Result<T, E>
where
    E: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    crate::retry_if_with_sleep(schedule, should_retry, op, sleep).await
}

/// Like [`retry`], but when the schedule is used up the last error goes to `fallback` instead of being returned: a default value, a cached answer.
pub async fn retry_or_else<T, E, F, Fut, G, GFut>(schedule: &Schedule<E>, op: F, fallback: G) -> T
where
    E: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
    G: FnOnce(E) -> GFut,
    GFut: Future<Output = T>,
{
    crate::retry_or_else_with_sleep(schedule, op, fallback, sleep).await
}

/// One attempt of a [`retry_with_history`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempt<E> {
    /// 1 for the first attempt.
    pub number: u32,
    /// Whether it failed.
    pub failed: bool,
    /// Its error, for every failed attempt except the last: the last one's error is in [`RetryOutcome::result`] (it is moved there, not copied, so `E` need not be `Clone`).
    pub error: Option<E>,
    /// How long it took.
    pub duration: Duration,
}

/// The end of a [`retry_with_history`].
#[derive(Debug)]
pub struct RetryOutcome<T, E> {
    /// The value of the successful attempt, or the error of the last failed one.
    pub result: Result<T, E>,
    /// Every attempt, in order.
    pub attempts: Vec<Attempt<E>>,
    /// From the start of the first attempt to the end of the last, delays included.
    pub total: Duration,
}

impl<T, E> RetryOutcome<T, E> {
    /// How many attempts were made.
    #[must_use]
    pub fn attempt_count(&self) -> usize {
        self.attempts.len()
    }

    /// Whether it ended in success.
    #[must_use]
    pub fn is_success(&self) -> bool {
        self.result.is_ok()
    }
}

/// Like [`retry`], but returns every attempt with its duration and the total time, instead of only the result.
pub async fn retry_with_history<T, E, F, Fut>(schedule: &Schedule<E>, op: F) -> RetryOutcome<T, E>
where
    E: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let origin = Instant::now();
    retry_with_history_and_clock(schedule, op, || origin.elapsed(), sleep).await
}

/// Record retry history using the supplied monotonic clock and sleep, which must advance consistently.
pub async fn retry_with_history_and_clock<T, E, F, Fut, C, S, Sleep>(
    schedule: &Schedule<E>,
    mut op: F,
    clock: C,
    mut sleep: S,
) -> RetryOutcome<T, E>
where
    E: 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: Fn() -> Duration,
    S: FnMut(Duration) -> Sleep,
    Sleep: Future<Output = ()>,
{
    let started = clock();
    let mut step = schedule.start();
    let mut attempts: Vec<Attempt<E>> = Vec::new();
    loop {
        let begun = clock();
        let out = op().await;
        let duration = clock().saturating_sub(begun);
        let number = u32::try_from(attempts.len() + 1).unwrap_or(u32::MAX);
        match out {
            Ok(v) => {
                attempts.push(Attempt {
                    number,
                    failed: false,
                    error: None,
                    duration,
                });
                return RetryOutcome {
                    result: Ok(v),
                    attempts,
                    total: clock().saturating_sub(started),
                };
            }
            Err(e) => match step(&e) {
                Some(delay) => {
                    attempts.push(Attempt {
                        number,
                        failed: true,
                        error: Some(e),
                        duration,
                    });
                    sleep(delay).await;
                }
                None => {
                    attempts.push(Attempt {
                        number,
                        failed: true,
                        error: None,
                        duration,
                    });
                    return RetryOutcome {
                        result: Err(e),
                        attempts,
                        total: clock().saturating_sub(started),
                    };
                }
            },
        }
    }
}

type Choose<E> = Arc<dyn Fn(&E, u32) -> bool + Send + Sync>;
type DelayFor<E> = Arc<dyn Fn(&E, u32) -> Option<Duration> + Send + Sync>;
type OnRetry<E> = Arc<dyn Fn(&E, u32, Duration) + Send + Sync>;

/// A retry with hooks, for when [`retry`] is not enough: decide per error and per retry number whether to retry, override the delay (a server's `Retry-After`),
/// and observe each retry (logging, metrics).
pub struct Retrier<E> {
    schedule: Schedule<E>,
    should_retry: Option<Choose<E>>,
    delay_for: Option<DelayFor<E>>,
    on_retry: Option<OnRetry<E>>,
}

impl<E> std::fmt::Debug for Retrier<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Retrier").finish_non_exhaustive()
    }
}

impl<E: 'static> Retrier<E> {
    /// A retrier that follows `schedule` and has no hooks.
    #[must_use]
    pub fn new(schedule: Schedule<E>) -> Self {
        Self {
            schedule,
            should_retry: None,
            delay_for: None,
            on_retry: None,
        }
    }

    /// Retry only when `f(error, retry_number)` is true; `retry_number` is 1 for the first retry.
    #[must_use]
    pub fn retry_when(mut self, f: impl Fn(&E, u32) -> bool + Send + Sync + 'static) -> Self {
        self.should_retry = Some(Arc::new(f));
        self
    }

    /// Wait `f(error, retry_number)` instead of what the schedule says, when it answers `Some`.
    #[must_use]
    pub fn delay_from(
        mut self,
        f: impl Fn(&E, u32) -> Option<Duration> + Send + Sync + 'static,
    ) -> Self {
        self.delay_for = Some(Arc::new(f));
        self
    }

    /// Call `f(error, retry_number, delay)` before each wait.
    #[must_use]
    pub fn on_retry(mut self, f: impl Fn(&E, u32, Duration) + Send + Sync + 'static) -> Self {
        self.on_retry = Some(Arc::new(f));
        self
    }

    /// Run `op` under the schedule and the hooks.
    ///
    /// # Errors
    ///
    /// The last operation error, or one refused by the retry hook.
    pub async fn run<T, F, Fut>(&self, op: F) -> Result<T, E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        self.run_with_sleep(op, sleep).await
    }

    /// Run with the given sleep function instead of Tokio's timer.
    ///
    /// # Errors
    ///
    /// The last operation error, or one refused by the retry hook.
    pub async fn run_with_sleep<T, F, Fut, S, Sleep>(&self, mut op: F, mut sleep: S) -> Result<T, E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        S: FnMut(Duration) -> Sleep,
        Sleep: Future<Output = ()>,
    {
        let mut step = self.schedule.start();
        let mut retry_number = 0u32;
        loop {
            match op().await {
                Ok(v) => return Ok(v),
                Err(e) => {
                    retry_number = retry_number.saturating_add(1);
                    if self
                        .should_retry
                        .as_ref()
                        .is_some_and(|f| !f(&e, retry_number))
                    {
                        return Err(e);
                    }
                    let Some(scheduled) = step(&e) else {
                        return Err(e);
                    };
                    let delay = self
                        .delay_for
                        .as_ref()
                        .and_then(|f| f(&e, retry_number))
                        .unwrap_or(scheduled);
                    if let Some(f) = &self.on_retry {
                        f(&e, retry_number, delay);
                    }
                    sleep(delay).await;
                }
            }
        }
    }
}
