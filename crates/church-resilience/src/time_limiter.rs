//! Time limiter: a call that does not finish within `timeout` is dropped and returns [`Rejected::TimedOut`]. Ported from the Kotlin `TimeLimiter`.
//!
//! Only this limiter's own timeout counts as a timeout: a timeout inside the operation (returned as the operation's own error) counts as a failure.

use crate::policy::{Policy, Rejected};
use alloc::sync::Arc;
use church_stm::TVar;
use core::future::Future;
use core::time::Duration;

/// What a time limiter has counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TimeLimiterStatistics {
    /// Calls made.
    pub total: u64,
    /// Calls that finished in time with `Ok`.
    pub succeeded: u64,
    /// Calls that ran out of time.
    pub timed_out: u64,
    /// Calls that finished in time with an error.
    pub failed: u64,
}

/// A time limiter. Cheap to clone: clones share the same counts.
#[derive(Clone)]
pub struct TimeLimiter {
    timeout: Duration,
    counts: Arc<TVar<TimeLimiterStatistics>>,
    timer: Option<Arc<dyn crate::runtime::Timer>>,
}

impl core::fmt::Debug for TimeLimiter {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("TimeLimiter")
            .field("timeout", &self.timeout)
            .field("custom_timer", &self.timer.is_some())
            .finish_non_exhaustive()
    }
}

impl TimeLimiter {
    /// A limiter that allows each call `timeout`.
    #[must_use]
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout: timeout.max(Duration::from_millis(1)),
            counts: Arc::new(TVar::new(TimeLimiterStatistics::default())),
            timer: None,
        }
    }

    /// Use a timer for this limiter instead of the process-wide timer. Clones share it.
    #[must_use]
    pub fn with_timer(mut self, timer: impl crate::runtime::Timer) -> Self {
        self.timer = Some(Arc::new(timer));
        self
    }

    /// The counts so far.
    #[must_use]
    pub fn statistics(&self) -> TimeLimiterStatistics {
        self.counts.read_atomic()
    }

    fn count(&self, f: impl Fn(&mut TimeLimiterStatistics) + Copy) {
        church_stm::atomically_now(|tx| {
            tx.modify(&self.counts, |mut c| {
                c.total += 1;
                f(&mut c);
                c
            })
            .map(drop)
        });
    }
}

impl Policy for TimeLimiter {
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
        async move {
            let result = if let Some(timer) = &self.timer {
                crate::runtime::timeout_with(timer.as_ref(), self.timeout, op()).await
            } else {
                crate::runtime::timeout(self.timeout, op()).await
            };
            match result {
                Ok(Ok(v)) => {
                    self.count(|c| c.succeeded += 1);
                    Ok(v)
                }
                Ok(Err(e)) => {
                    self.count(|c| c.failed += 1);
                    Err(e)
                }
                Err(_elapsed) => {
                    self.count(|c| c.timed_out += 1);
                    Err(Rejected::TimedOut)
                }
            }
        }
    }
}
