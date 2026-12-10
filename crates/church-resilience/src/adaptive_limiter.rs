//! Adaptive concurrency limit: the number of calls allowed at once grows by `increase_step` after each success and shrinks by `decrease_factor` on a failure (or a call
//! slower than `latency_threshold`), within `[min_limit, max_limit]`: additive increase, multiplicative decrease, as in TCP congestion control. A call over the limit waits
//! (an STM `retry`: no polling) for a slot. A call that another policy in the chain turned away (an open circuit, a full bulkhead, a rate limit) says nothing about
//! the dependency: it gives its slot back and leaves the limit where it was. Ported from the Kotlin `AdaptiveLimiter`.

use crate::clock::SharedClock;
use crate::policy::{Policy, Rejected};
use alloc::sync::Arc;
use church_stm::{TVar, atomically, check};
use core::future::Future;
use core::time::Duration;

/// Settings of an [`AdaptiveLimiter`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AdaptiveLimiterConfig {
    /// The limit it starts at.
    pub initial_limit: u32,
    /// The limit never goes below this.
    pub min_limit: u32,
    /// The limit never goes above this.
    pub max_limit: u32,
    /// How much the limit grows after an on-time success.
    pub increase_step: u32,
    /// What the limit is multiplied by on a failure or an overload (0.5 halves it).
    pub decrease_factor: f64,
    /// A call slower than this counts as an overload even if it succeeded; `None` turns latency detection off.
    pub latency_threshold: Option<Duration>,
}

impl Default for AdaptiveLimiterConfig {
    fn default() -> Self {
        Self {
            initial_limit: 20,
            min_limit: 1,
            max_limit: 200,
            increase_step: 1,
            decrease_factor: 0.5,
            latency_threshold: None,
        }
    }
}

impl AdaptiveLimiterConfig {
    fn sanitized(self) -> Self {
        let min_limit = self.min_limit.max(1);
        let max_limit = self.max_limit.max(min_limit);
        Self {
            initial_limit: self.initial_limit.clamp(min_limit, max_limit),
            min_limit,
            max_limit,
            increase_step: self.increase_step,
            decrease_factor: if self.decrease_factor.is_finite() {
                self.decrease_factor.clamp(0.01, 0.99)
            } else {
                0.5
            },
            latency_threshold: self.latency_threshold,
        }
    }
}

/// What an adaptive limiter has seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AdaptiveLimiterStatistics {
    /// The limit now.
    pub limit: u32,
    /// Calls running now.
    pub in_flight: u32,
    /// Calls admitted so far.
    pub total: u64,
    /// Times the limit was cut.
    pub overloads: u64,
}

#[derive(Debug, Clone, Copy)]
struct State {
    limit: u32,
    in_flight: u32,
    total: u64,
    overloads: u64,
}

/// An adaptive concurrency limiter. Cheap to clone: clones share the same limit.
#[derive(Clone)]
pub struct AdaptiveLimiter {
    config: AdaptiveLimiterConfig,
    clock: SharedClock,
    state: Arc<TVar<State>>,
}

impl core::fmt::Debug for AdaptiveLimiter {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("AdaptiveLimiter")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl AdaptiveLimiter {
    /// A limiter at its initial limit.
    #[must_use]
    pub fn new(config: AdaptiveLimiterConfig, clock: SharedClock) -> Self {
        let config = config.sanitized();
        Self {
            state: Arc::new(TVar::new(State {
                limit: config.initial_limit,
                in_flight: 0,
                total: 0,
                overloads: 0,
            })),
            config,
            clock,
        }
    }

    /// The numbers now.
    #[must_use]
    pub fn statistics(&self) -> AdaptiveLimiterStatistics {
        let s = self.state.read_atomic();
        AdaptiveLimiterStatistics {
            limit: s.limit,
            in_flight: s.in_flight,
            total: s.total,
            overloads: s.overloads,
        }
    }

    async fn acquire(&self) {
        atomically(|tx| {
            let mut s = tx.read(&self.state)?;
            check(s.in_flight < s.limit)?; // wait for a slot: a retry, woken by a release
            s.in_flight += 1;
            s.total += 1;
            tx.write(&self.state, s);
            Ok(())
        })
        .await;
    }

    /// Give the slot back and adjust the limit in one step.
    fn release(&self, verdict: Verdict) {
        let cfg = self.config;
        church_stm::atomically_now(|tx| {
            let mut s = tx.read(&self.state)?;
            s.in_flight = s.in_flight.saturating_sub(1);
            match verdict {
                Verdict::Overloaded => {
                    s.overloads += 1;
                    // `as` rounds toward zero, which for a product that is never negative is rounding down
                    let cut = f64::from(s.limit) * cfg.decrease_factor;
                    s.limit = (cut as u32).max(cfg.min_limit);
                }
                Verdict::Healthy => {
                    s.limit = s.limit.saturating_add(cfg.increase_step).min(cfg.max_limit);
                }
                Verdict::Unknown => {}
            }
            tx.write(&self.state, s);
            Ok(())
        });
    }
}

/// What a finished call says about the dependency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    /// It answered in time: the limit may grow.
    Healthy,
    /// It failed or was slow: the limit is cut.
    Overloaded,
    /// The call never reached it (refused by another policy, or dropped): the limit stays.
    Unknown,
}

/// Gives the slot back, leaving the limit alone, when a running call is dropped.
struct SlotGuard<'a> {
    limiter: &'a AdaptiveLimiter,
    armed: bool,
}

impl Drop for SlotGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.limiter.release(Verdict::Unknown);
        }
    }
}

impl Policy for AdaptiveLimiter {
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
            self.acquire().await;
            let mut guard = SlotGuard {
                limiter: self,
                armed: true,
            };
            let started = self.clock.now_ms();
            let result = op().await;
            guard.armed = false;
            let took = Duration::from_millis(self.clock.now_ms().saturating_sub(started));
            let slow = self.config.latency_threshold.is_some_and(|t| took > t);
            // the dependency failing or being slow is an overload; a refusal from some other policy never reached it, and is evidence of nothing
            let verdict = match &result {
                Err(Rejected::Failed(_) | Rejected::TimedOut) => Verdict::Overloaded,
                Err(Rejected::Full | Rejected::RateLimited | Rejected::CircuitOpen) => {
                    Verdict::Unknown
                }
                Ok(_) if slow => Verdict::Overloaded,
                Ok(_) => Verdict::Healthy,
            };
            self.release(verdict);
            result
        }
    }
}
