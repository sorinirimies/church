//! Retry with exponential backoff, and a shared budget that stops retries from piling on a struggling service. Ported from the Kotlin `RetryBudget` and
//! `retryWithExponentialBackoff`.

use crate::policy::{Policy, Rejected};
use alloc::sync::Arc;
use church_schedule::Schedule;
use church_stm::TVar;
use core::future::Future;
use core::time::Duration;

/// Settings of a [`RetryBudget`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RetryBudgetConfig {
    /// The most tokens the budget holds; each retry costs one.
    pub max_tokens: f64,
    /// Tokens earned by each success (0.1 means ten successes pay for one retry).
    pub token_ratio: f64,
}

impl Default for RetryBudgetConfig {
    fn default() -> Self {
        Self {
            max_tokens: 10.0,
            token_ratio: 0.1,
        }
    }
}

/// A shared allowance of retries: successes fill it, retries drain it. When it is empty, calls fail at once instead of retrying, so a service that is already
/// struggling is not buried under retries.
#[derive(Debug, Clone)]
pub struct RetryBudget {
    config: RetryBudgetConfig,
    tokens: Arc<TVar<f64>>,
}

impl RetryBudget {
    /// A full budget.
    #[must_use]
    pub fn new(config: RetryBudgetConfig) -> Self {
        let config = RetryBudgetConfig {
            max_tokens: if config.max_tokens.is_finite() && config.max_tokens > 0.0 {
                config.max_tokens
            } else {
                1.0
            },
            token_ratio: if config.token_ratio.is_finite() && config.token_ratio > 0.0 {
                config.token_ratio
            } else {
                0.1
            },
        };
        Self {
            tokens: Arc::new(TVar::new(config.max_tokens)),
            config,
        }
    }

    /// A success earns tokens back (up to the maximum).
    pub fn record_success(&self) {
        let cfg = self.config;
        church_stm::atomically_now(|tx| {
            tx.modify(&self.tokens, |t| (t + cfg.token_ratio).min(cfg.max_tokens))
                .map(drop)
        });
    }

    /// Spend one token on a retry; `false` when there is not one.
    #[must_use]
    pub fn try_withdraw(&self) -> bool {
        church_stm::atomically_now(|tx| {
            let t = tx.read(&self.tokens)?;
            if t >= 1.0 {
                tx.write(&self.tokens, t - 1.0);
                Ok(true)
            } else {
                Ok(false)
            }
        })
    }

    /// The tokens now.
    #[must_use]
    pub fn available(&self) -> f64 {
        self.tokens.read_atomic()
    }
}

/// Settings of a [`Retry`] with exponential backoff.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RetryConfig {
    /// Retries after the first attempt.
    pub retries: u32,
    /// The wait before the first retry.
    pub base: Duration,
    /// What the wait is multiplied by after each retry.
    pub factor: f64,
    /// The longest wait.
    pub max_delay: Duration,
    /// Each wait is spread by up to this fraction either way (0.1 is plus or minus 10 %) so that many callers that failed together do not retry together. 0 turns it off.
    pub jitter: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            retries: 3,
            base: Duration::from_millis(200),
            factor: 2.0,
            max_delay: Duration::from_secs(30),
            jitter: 0.1,
        }
    }
}

impl RetryConfig {
    /// The schedule these settings describe: exponential, capped, jittered, at most `retries` retries.
    #[must_use]
    pub fn schedule(&self) -> Schedule<()> {
        Schedule::exponential(self.base, self.factor)
            .capped(self.max_delay)
            .jittered(self.jitter)
            .take(self.retries)
    }
}

#[derive(Clone)]
struct RetryHook(Arc<dyn Fn(u64, Duration) + Send + Sync>);

impl core::fmt::Debug for RetryHook {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("RetryHook(..)")
    }
}

/// Retries a failed call after the delays of a [`Schedule`] (exponential backoff by default), optionally paying each retry from a [`RetryBudget`]. Only the operation's
/// own failures (and timeouts) are retried: a refusal from another policy (a full bulkhead, an open circuit) is returned at once, since retrying it cannot help.
#[derive(Debug, Clone)]
pub struct Retry {
    schedule: Schedule<()>,
    budget: Option<RetryBudget>,
    hook: Option<RetryHook>,
    timer: crate::runtime::TimerHandle,
}

impl Retry {
    /// Exponential backoff as `config` says.
    #[must_use]
    pub fn new(config: RetryConfig) -> Self {
        Self::with_schedule(config.schedule())
    }

    /// Retry as often and as slowly as `schedule` says: any schedule (constant, Fibonacci, a time budget, a combination).
    #[must_use]
    pub fn with_schedule(schedule: Schedule<()>) -> Self {
        Self {
            schedule,
            budget: None,
            hook: None,
            timer: crate::runtime::TimerHandle::default(),
        }
    }

    /// Use a timer for this retry instead of the process-wide timer. Its clock must advance consistently with any deadline clock supplied to `execute_by`.
    #[must_use]
    pub fn with_timer(mut self, timer: impl crate::Timer) -> Self {
        self.timer = crate::runtime::TimerHandle::new(timer);
        self
    }

    /// Observe each admitted retry before it waits. Arguments are the one-based retry number of this call and the scheduled delay.
    /// No hook runs on initial calls, refusals, or retries rejected by the schedule, budget or deadline. A later cancellation can still prevent the retry.
    #[must_use]
    pub fn on_retry(mut self, hook: impl Fn(u64, Duration) + Send + Sync + 'static) -> Self {
        self.hook = Some(RetryHook(Arc::new(hook)));
        self
    }

    /// Pay each retry from `budget`; when it is empty the call is not retried and fails with its last error.
    #[must_use]
    pub fn with_budget(mut self, budget: RetryBudget) -> Self {
        self.budget = Some(budget);
        self
    }
}

impl Retry {
    /// Like [`execute`](Policy::execute), but only the failures `retry_this` says yes to are tried again; any other is returned at once. For errors
    /// that will not go away by waiting: a refused request, a missing record, bad input.
    ///
    /// # Errors
    ///
    /// The operation's last failure, or a refusal from a policy further in.
    pub async fn execute_if<T, E, F, Fut>(
        &self,
        retry_this: impl Fn(&E) -> bool + Send + Sync,
        op: F,
    ) -> Result<T, Rejected<E>>
    where
        F: Fn() -> Fut + Send + Sync,
        Fut: Future<Output = Result<T, Rejected<E>>> + Send,
        T: Send,
        E: Send + Sync,
    {
        self.run(op, |e| retry_this(e)).await
    }

    /// Like [`execute`](Policy::execute), but an answer that `accept` says no to is tried again too, as a failure would be: for a call that succeeds with
    /// something not yet usable (a job still pending, an empty page, a stale read). The schedule, the budget and the hook hold for these retries as for the
    /// others. When the retries run out on such an answer **it is returned as it is** (`Ok`): the caller gets the last thing there was, and can tell by asking
    /// `accept` again.
    ///
    /// # Errors
    ///
    /// The operation's last failure, or a refusal from a policy further in.
    pub async fn execute_until<T, E, F, Fut>(
        &self,
        accept: impl Fn(&T) -> bool + Send + Sync,
        op: F,
    ) -> Result<T, Rejected<E>>
    where
        F: Fn() -> Fut + Send + Sync,
        Fut: Future<Output = Result<T, Rejected<E>>> + Send,
        T: Send,
        E: Send + Sync,
    {
        self.run_by(op, |_| true, accept, None).await
    }

    /// [`execute`](Policy::execute) under a [`Deadline`](church_clock::Deadline): no attempt is started after it, each attempt is dropped when it runs out, and a retry
    /// that would begin only after the deadline is not waited for: the last failure is returned at once (a caller that has given up is not kept waiting for a retry that could
    /// not help). With no time left at all the call is not made ([`Rejected::TimedOut`]).
    ///
    /// # Errors
    ///
    /// The operation's last failure, [`Rejected::TimedOut`] when the deadline ended it, or a refusal from a policy further in.
    pub async fn execute_by<T, E, F, Fut>(
        &self,
        deadline: church_clock::Deadline,
        clock: &crate::clock::SharedClock,
        op: F,
    ) -> Result<T, Rejected<E>>
    where
        F: Fn() -> Fut + Send + Sync,
        Fut: Future<Output = Result<T, Rejected<E>>> + Send,
        T: Send,
        E: Send + Sync,
    {
        self.run_by(op, |_| true, |_| true, Some((deadline, clock)))
            .await
    }

    async fn run<T, E, F, Fut>(
        &self,
        op: F,
        retry_this: impl Fn(&E) -> bool + Send + Sync,
    ) -> Result<T, Rejected<E>>
    where
        F: Fn() -> Fut + Send + Sync,
        Fut: Future<Output = Result<T, Rejected<E>>> + Send,
        T: Send,
        E: Send + Sync,
    {
        self.run_by(op, retry_this, |_| true, None).await
    }

    async fn run_by<T, E, F, Fut>(
        &self,
        op: F,
        retry_this: impl Fn(&E) -> bool + Send + Sync,
        accept: impl Fn(&T) -> bool + Send + Sync,
        by: Option<(church_clock::Deadline, &crate::clock::SharedClock)>,
    ) -> Result<T, Rejected<E>>
    where
        F: Fn() -> Fut + Send + Sync,
        Fut: Future<Output = Result<T, Rejected<E>>> + Send,
        T: Send,
        E: Send + Sync,
    {
        let mut step = self.schedule.start();
        let mut retries = 0u64;
        loop {
            let attempt = match by {
                None => op().await,
                Some((deadline, clock)) => {
                    let left = deadline.remaining(&**clock);
                    if left.is_zero() {
                        return Err(Rejected::TimedOut);
                    }
                    crate::runtime::timeout_with(self.timer.get(), left, op())
                        .await
                        .unwrap_or(Err(Rejected::TimedOut))
                }
            };
            // what is returned if this attempt was the last: its failure, or the answer that was not good enough (the caller gets what there was)
            let last = match attempt {
                Ok(v) if accept(&v) => {
                    if let Some(b) = &self.budget {
                        b.record_success();
                    }
                    return Ok(v);
                }
                Err(Rejected::Failed(e)) if !retry_this(&e) => return Err(Rejected::Failed(e)),
                last @ (Ok(_) | Err(Rejected::Failed(_) | Rejected::TimedOut)) => last,
                Err(e) => return Err(e),
            };
            let Some(delay) = step(&()) else {
                return last;
            };
            // a retry that would begin after the deadline is not waited for
            if let Some((deadline, clock)) = by
                && deadline.remaining(&**clock) <= delay
            {
                return last;
            }
            if let Some(b) = &self.budget
                && !b.try_withdraw()
            {
                // an empty budget ends the retrying and returns the last failure itself, so the cause is not lost
                return last;
            }
            if let Some(hook) = &self.hook {
                retries = retries.saturating_add(1);
                (hook.0)(retries, delay);
            }
            self.timer.sleep(delay).await;
        }
    }
}

impl Policy for Retry {
    fn execute<'a, T, E, F, Fut>(
        &'a self,
        op: F,
    ) -> impl Future<Output = Result<T, Rejected<E>>> + Send + 'a
    where
        F: Fn() -> Fut + Send + Sync + 'a,
        Fut: Future<Output = Result<T, Rejected<E>>> + Send + 'a,
        T: Send + 'a,
        E: Send + Sync + 'a,
    {
        self.run(op, |_| true)
    }
}
