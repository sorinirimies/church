//! Token-bucket rate limiter: tokens refill at `per_second` up to `burst`; a call takes one. As a [`Policy`] it either refuses a call with no token
//! ([`RateLimiter::refusing`]) or waits for one ([`RateLimiter::waiting`]). Ported from the Kotlin `RateLimiter`.

use crate::clock::SharedClock;
use crate::policy::{Policy, Rejected};
use alloc::sync::Arc;
use church_stm::TVar;
use core::future::Future;
use core::time::Duration;

/// Settings of a [`RateLimiter`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RateLimiterConfig {
    /// Tokens added per second.
    pub per_second: f64,
    /// The most tokens it holds (the size of a burst).
    pub burst: u32,
}

impl Default for RateLimiterConfig {
    fn default() -> Self {
        Self {
            per_second: 10.0,
            burst: 10,
        }
    }
}

/// What a rate limiter has counted.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct RateLimiterStatistics {
    /// Requests that asked for a token. A call that waits for its token is one request, however long it waits.
    pub total: u64,
    /// Requests that got one.
    pub accepted: u64,
    /// Requests that were refused. A waiting limiter refuses none; `total - accepted - rejected` is how many are waiting now.
    pub rejected: u64,
    /// Tokens in the bucket now.
    pub available: f64,
}

#[derive(Debug, Clone, Copy)]
struct Bucket {
    tokens: f64,
    last_ms: u64,
    total: u64,
    accepted: u64,
    rejected: u64,
}

/// What to do when there is no token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Refuse,
    Wait,
}

enum NoToken {
    Refused,
    Wait(u64),
}

/// A rate limiter. Cheap to clone: clones share the same bucket.
#[derive(Clone)]
pub struct RateLimiter {
    config: RateLimiterConfig,
    clock: SharedClock,
    bucket: Arc<TVar<Bucket>>,
    mode: Mode,
    timer: crate::runtime::TimerHandle,
}

impl core::fmt::Debug for RateLimiter {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("RateLimiter")
            .field("config", &self.config)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

impl RateLimiter {
    fn make(config: RateLimiterConfig, clock: SharedClock, mode: Mode) -> Self {
        let config = RateLimiterConfig {
            per_second: if config.per_second.is_finite() && config.per_second > 0.0 {
                config.per_second
            } else {
                1.0
            },
            burst: config.burst.max(1),
        };
        let now = clock.now_ms();
        Self {
            bucket: Arc::new(TVar::new(Bucket {
                tokens: f64::from(config.burst),
                last_ms: now,
                total: 0,
                accepted: 0,
                rejected: 0,
            })),
            config,
            clock,
            mode,
            timer: crate::runtime::TimerHandle::default(),
        }
    }

    /// A limiter that refuses a call when there is no token ([`Rejected::RateLimited`]).
    #[must_use]
    pub fn refusing(config: RateLimiterConfig, clock: SharedClock) -> Self {
        Self::make(config, clock, Mode::Refuse)
    }

    /// A limiter that makes a call wait until there is a token.
    #[must_use]
    pub fn waiting(config: RateLimiterConfig, clock: SharedClock) -> Self {
        Self::make(config, clock, Mode::Wait)
    }

    /// Use a timer for waits on this handle; it must advance consistently with the limiter's clock.
    #[must_use]
    pub fn with_timer(mut self, timer: impl crate::Timer) -> Self {
        self.timer = crate::runtime::TimerHandle::new(timer);
        self
    }

    /// Take `permits` tokens if available, otherwise refuse or return a wait in milliseconds. `first` is false when the same request
    /// asks again after waiting: it was counted when it first asked, and a wait is not a refusal.
    fn take(&self, permits: u32, first: bool) -> Result<(), NoToken> {
        let refusing = self.mode == Mode::Refuse;
        let now = self.clock.now_ms();
        let cfg = self.config;
        let need = f64::from(permits);
        church_stm::atomically_now(|tx| {
            let mut b = tx.read(&self.bucket)?;
            let elapsed = now.saturating_sub(b.last_ms);
            if elapsed > 0 {
                b.tokens =
                    (b.tokens + elapsed as f64 / 1000.0 * cfg.per_second).min(f64::from(cfg.burst));
                b.last_ms = now;
            }
            if first {
                b.total += 1;
            }
            let result = if b.tokens >= need {
                b.tokens -= need;
                b.accepted += 1;
                Ok(())
            } else if refusing {
                b.rejected += 1;
                Err(NoToken::Refused)
            } else {
                // Round up without `f64::ceil`; very small rates can exceed u64::MAX milliseconds.
                let wait = (need - b.tokens) / cfg.per_second * 1000.0;
                let whole = wait as u64;
                let wait_ms = whole.saturating_add(u64::from((whole as f64) < wait));
                Err(NoToken::Wait(wait_ms.max(1)))
            };
            tx.write(&self.bucket, b);
            Ok(result)
        })
    }

    /// Take one token if there is one, without waiting. On a waiting limiter a `false` is counted in `total` only (the caller decides what it means).
    #[must_use]
    pub fn try_acquire(&self) -> bool {
        self.take(1, true).is_ok()
    }

    /// The counts and the tokens now.
    #[must_use]
    pub fn statistics(&self) -> RateLimiterStatistics {
        let b = self.bucket.read_atomic();
        RateLimiterStatistics {
            total: b.total,
            accepted: b.accepted,
            rejected: b.rejected,
            available: b.tokens,
        }
    }
}

impl Policy for RateLimiter {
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
            let mut first = true;
            loop {
                match self.take(1, first) {
                    Ok(()) => break,
                    Err(NoToken::Refused) => return Err(Rejected::RateLimited),
                    Err(NoToken::Wait(wait_ms)) => {
                        self.timer.sleep(Duration::from_millis(wait_ms)).await;
                    }
                }
                first = false;
            }
            op().await
        }
    }
}

/// How a [`SlidingWindowRateLimiter`] limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlidingWindowRateConfig {
    /// Calls allowed in any stretch of `window`.
    pub max_requests: usize,
    /// The length of that stretch.
    pub window: Duration,
}

impl Default for SlidingWindowRateConfig {
    /// 100 calls a minute.
    fn default() -> Self {
        Self {
            max_requests: 100,
            window: Duration::from_secs(60),
        }
    }
}

/// A rate limiter that allows at most N calls in **any** stretch of the window, by remembering when each call was let through. Where a token bucket
/// allows a burst and then a steady trickle, this one never lets more than N through in a window wherever the window is laid, at the price of
/// remembering N times. Cheap to clone: clones share the window.
#[derive(Clone)]
pub struct SlidingWindowRateLimiter {
    config: SlidingWindowRateConfig,
    clock: SharedClock,
    window: church_stm::RateWindow,
    wait: bool,
    timer: crate::runtime::TimerHandle,
}

impl core::fmt::Debug for SlidingWindowRateLimiter {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SlidingWindowRateLimiter")
            .field("config", &self.config)
            .field("wait", &self.wait)
            .finish_non_exhaustive()
    }
}

impl SlidingWindowRateLimiter {
    fn make(config: SlidingWindowRateConfig, clock: SharedClock, wait: bool) -> Self {
        let config = SlidingWindowRateConfig {
            max_requests: config.max_requests.max(1),
            window: config.window.max(Duration::from_millis(1)),
        };
        Self {
            window: church_stm::RateWindow::new(
                u64::try_from(config.window.as_millis()).unwrap_or(u64::MAX),
            ),
            config,
            clock,
            wait,
            timer: crate::runtime::TimerHandle::default(),
        }
    }

    /// A limiter that refuses a call when the window is full ([`Rejected::RateLimited`]).
    #[must_use]
    pub fn refusing(config: SlidingWindowRateConfig, clock: SharedClock) -> Self {
        Self::make(config, clock, false)
    }

    /// A limiter that makes a call wait until the oldest call has left the window.
    #[must_use]
    pub fn waiting(config: SlidingWindowRateConfig, clock: SharedClock) -> Self {
        Self::make(config, clock, true)
    }

    /// Use a timer for waits on this handle; it must advance consistently with the limiter's clock.
    #[must_use]
    pub fn with_timer(mut self, timer: impl crate::Timer) -> Self {
        self.timer = crate::runtime::TimerHandle::new(timer);
        self
    }

    /// Take a place in the window if there is one; how long until there is (at least a millisecond) when not.
    ///
    /// # Errors
    ///
    /// The wait until the oldest call leaves the window.
    pub fn try_acquire(&self) -> Result<(), Duration> {
        let now = self.clock.now_ms();
        church_stm::atomically_now(|tx| {
            self.window
                .acquire_or_wait(tx, self.config.max_requests, now)
        })
        .map_err(Duration::from_millis)
    }

    /// How many calls are in the window now.
    #[must_use]
    pub fn in_window(&self) -> usize {
        let now = self.clock.now_ms();
        church_stm::atomically_now(|tx| self.window.count(tx, now))
    }

    /// Forget every call: the window is empty again.
    pub fn reset(&self) {
        church_stm::atomically_now(|tx| {
            self.window.reset(tx);
            Ok(())
        });
    }
}

impl Policy for SlidingWindowRateLimiter {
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
            while let Err(wait) = self.try_acquire() {
                if !self.wait {
                    return Err(Rejected::RateLimited);
                }
                self.timer.sleep(wait).await;
            }
            op().await
        }
    }
}
