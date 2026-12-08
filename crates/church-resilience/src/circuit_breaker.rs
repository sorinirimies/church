//! Circuit breaker: after `failure_threshold` failures in a row it opens and refuses calls; after `reset_timeout` it lets a few trial calls through (half open);
//! `half_open_success_threshold` successes close it again, and any failure while half open opens it again. Ported from the Kotlin `CircuitBreaker`.
//!
//! The whole state (state, counters, time of the last failure, trial calls in flight) is one STM variable, so a decision and the change it causes are one step: two
//! callers cannot both take the last trial slot, and a failure cannot be counted against a state that has already changed.

use crate::clock::SharedClock;
use crate::policy::{Policy, Rejected};
use church_stm::TVar;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// The state of a breaker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    /// Normal: calls go through.
    Closed,
    /// Broken: calls are refused.
    Open,
    /// Testing recovery: a few trial calls go through.
    HalfOpen,
}

/// Settings of a [`CircuitBreaker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CircuitBreakerConfig {
    /// Failures in a row (while closed) that open the breaker.
    pub failure_threshold: u32,
    /// How long it stays open before trial calls are allowed.
    pub reset_timeout: Duration,
    /// Successes while half open that close it.
    pub half_open_success_threshold: u32,
    /// Trial calls allowed at the same time while half open.
    pub half_open_max_calls: u32,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 5,
            reset_timeout: Duration::from_secs(30),
            half_open_success_threshold: 2,
            half_open_max_calls: 3,
        }
    }
}

impl CircuitBreakerConfig {
    /// The settings with every number made at least 1 (a threshold of 0 would open or close on nothing).
    #[must_use]
    pub fn sanitized(self) -> Self {
        Self {
            failure_threshold: self.failure_threshold.max(1),
            reset_timeout: self.reset_timeout.max(Duration::from_millis(1)),
            half_open_success_threshold: self.half_open_success_threshold.max(1),
            half_open_max_calls: self.half_open_max_calls.max(1),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Inner {
    state: CircuitState,
    failures: u32,
    successes: u32,
    last_failure_ms: Option<u64>,
    in_flight: u32,
}

/// A circuit breaker. Cheap to clone: clones share the same state.
#[derive(Clone)]
pub struct CircuitBreaker {
    config: CircuitBreakerConfig,
    clock: SharedClock,
    inner: Arc<TVar<Inner>>,
}

impl std::fmt::Debug for CircuitBreaker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CircuitBreaker")
            .field("config", &self.config)
            .field("state", &self.state())
            .finish_non_exhaustive()
    }
}

/// How a call was admitted.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Admission {
    Closed,
    Trial,
    Refused,
}

impl CircuitBreaker {
    /// A closed breaker.
    #[must_use]
    pub fn new(config: CircuitBreakerConfig, clock: SharedClock) -> Self {
        Self {
            config: config.sanitized(),
            clock,
            inner: Arc::new(TVar::new(Inner {
                state: CircuitState::Closed,
                failures: 0,
                successes: 0,
                last_failure_ms: None,
                in_flight: 0,
            })),
        }
    }

    /// The state now (an open breaker whose timeout has passed reads as half open only once a call arrives).
    #[must_use]
    pub fn state(&self) -> CircuitState {
        self.inner.read_atomic().state
    }

    /// Failures counted in a row while closed.
    #[must_use]
    pub fn failures(&self) -> u32 {
        self.inner.read_atomic().failures
    }

    /// Open the breaker now, whatever it was.
    pub fn trip(&self) {
        let now = self.clock.now_ms();
        church_stm::atomically_blocking(|tx| {
            let mut s = tx.read(&self.inner)?;
            s.state = CircuitState::Open;
            s.last_failure_ms = Some(now);
            s.in_flight = 0;
            tx.write(&self.inner, s);
            Ok(())
        });
    }

    /// Close the breaker and forget its counts.
    pub fn reset(&self) {
        church_stm::atomically_blocking(|tx| {
            tx.write(
                &self.inner,
                Inner {
                    state: CircuitState::Closed,
                    failures: 0,
                    successes: 0,
                    last_failure_ms: None,
                    in_flight: 0,
                },
            );
            Ok(())
        });
    }

    /// Decide whether a call may go through, moving open to half open when the timeout has passed, in one transaction.
    async fn admit(&self) -> Admission {
        let now = self.clock.now_ms();
        let timeout_ms = u64::try_from(self.config.reset_timeout.as_millis()).unwrap_or(u64::MAX);
        let max_trials = self.config.half_open_max_calls;
        church_stm::atomically(|tx| {
            let mut s = tx.read(&self.inner)?;
            if s.state == CircuitState::Open
                && s.last_failure_ms
                    .is_some_and(|t| now.saturating_sub(t) >= timeout_ms)
            {
                s.state = CircuitState::HalfOpen;
                s.successes = 0;
                s.in_flight = 0;
            }
            let admission = match s.state {
                CircuitState::Closed => Admission::Closed,
                CircuitState::Open => Admission::Refused,
                CircuitState::HalfOpen if s.in_flight < max_trials => {
                    s.in_flight += 1;
                    Admission::Trial
                }
                CircuitState::HalfOpen => Admission::Refused,
            };
            tx.write(&self.inner, s);
            Ok(admission)
        })
        .await
    }

    /// Record how a call ended, and move the state if that decides it.
    async fn record(&self, admission: Admission, ok: bool) {
        let now = self.clock.now_ms();
        let cfg = self.config;
        church_stm::atomically(|tx| {
            let mut s = tx.read(&self.inner)?;
            if admission == Admission::Trial {
                s.in_flight = s.in_flight.saturating_sub(1);
            }
            match (s.state, ok) {
                (CircuitState::Closed, true) => s.failures = 0,
                (CircuitState::Closed, false) => {
                    s.failures += 1;
                    s.last_failure_ms = Some(now);
                    if s.failures >= cfg.failure_threshold {
                        s.state = CircuitState::Open;
                    }
                }
                (CircuitState::HalfOpen, true) if admission == Admission::Trial => {
                    s.successes += 1;
                    if s.successes >= cfg.half_open_success_threshold {
                        s = Inner {
                            state: CircuitState::Closed,
                            failures: 0,
                            successes: 0,
                            last_failure_ms: None,
                            in_flight: 0,
                        };
                    }
                }
                (CircuitState::HalfOpen, false) if admission == Admission::Trial => {
                    s.successes = 0;
                    s.last_failure_ms = Some(now);
                    s.state = CircuitState::Open;
                    s.in_flight = 0;
                }
                // a call admitted while closed that finishes after the state moved on does not decide the new state
                _ => {}
            }
            tx.write(&self.inner, s);
            Ok(())
        })
        .await;
    }
}

impl Policy for CircuitBreaker {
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
            let admission = self.admit().await;
            if admission == Admission::Refused {
                return Err(Rejected::CircuitOpen);
            }
            // a call dropped before it finishes counts as nothing: it frees its trial slot but is neither a success nor a failure
            let mut guard = TrialGuard {
                breaker: self,
                armed: admission == Admission::Trial,
            };
            let result = op().await;
            guard.armed = false;
            // only the operation's own failures count against the breaker; a refusal from an inner policy (full, rate limited) is not the dependency's fault
            let counts_as_failure = matches!(result, Err(Rejected::Failed(_) | Rejected::TimedOut));
            let ok = result.is_ok();
            if ok || counts_as_failure {
                self.record(admission, ok).await;
            } else if admission == Admission::Trial {
                self.release_trial();
            }
            result
        }
    }
}

impl CircuitBreaker {
    fn release_trial(&self) {
        church_stm::atomically_blocking(|tx| {
            let mut s = tx.read(&self.inner)?;
            s.in_flight = s.in_flight.saturating_sub(1);
            tx.write(&self.inner, s);
            Ok(())
        });
    }
}

struct TrialGuard<'a> {
    breaker: &'a CircuitBreaker,
    armed: bool,
}

impl Drop for TrialGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.breaker.release_trial();
        }
    }
}
