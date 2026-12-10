//! Time limiter: a call that does not finish within `timeout` is dropped and returns [`Rejected::TimedOut`]. Ported from the Kotlin `TimeLimiter`.
//!
//! Only this limiter's own timeout counts as a timeout: a timeout inside the operation (returned as the operation's own error) counts as a failure.

use crate::policy::{Policy, Rejected};
use church_stm::TVar;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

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
#[derive(Debug, Clone)]
pub struct TimeLimiter {
    timeout: Duration,
    counts: Arc<TVar<TimeLimiterStatistics>>,
}

impl TimeLimiter {
    /// A limiter that allows each call `timeout`.
    #[must_use]
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout: timeout.max(Duration::from_millis(1)),
            counts: Arc::new(TVar::new(TimeLimiterStatistics::default())),
        }
    }

    /// The counts so far.
    #[must_use]
    pub fn statistics(&self) -> TimeLimiterStatistics {
        self.counts.read_atomic()
    }

    fn count(&self, f: impl Fn(&mut TimeLimiterStatistics) + Copy) {
        church_stm::atomically_blocking(|tx| {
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
            match crate::runtime::timeout(self.timeout, op()).await {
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
