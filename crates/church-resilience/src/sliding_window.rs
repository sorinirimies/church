//! Sliding-window circuit breaker: opens on a failure *rate* over the last N calls instead of a count of failures in a row.
//!
//! Counting failures in a row is blind to a steady, serious error rate: a service failing one call in three never trips a breaker that wants five in a row. A window
//! asks "what fraction of the last N calls failed?". Otherwise it behaves like [`CircuitBreaker`](crate::CircuitBreaker): closed, open (fail fast), half open (a few trial
//! calls), with the same timeout and success-threshold rules. Ported from the Kotlin `SlidingWindowCircuitBreaker`.

use crate::circuit_breaker::{CircuitState, Listeners};
use crate::clock::SharedClock;
use crate::policy::{Policy, Rejected};
use church_stm::TVar;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// Settings of a [`SlidingWindowCircuitBreaker`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SlidingWindowConfig {
    /// How many of the most recent calls the failure rate is taken over.
    pub window_size: usize,
    /// No decision before this many calls are in the window (so the first failure does not open it).
    pub minimum_calls: usize,
    /// Open when this fraction of the calls in the window failed: in `(0, 1]`.
    pub failure_rate_threshold: f64,
    /// How long it stays open before trial calls are allowed.
    pub reset_timeout: Duration,
    /// Successes while half open that close it.
    pub half_open_success_threshold: u32,
    /// Trial calls allowed at the same time while half open.
    pub half_open_max_calls: u32,
}

impl Default for SlidingWindowConfig {
    fn default() -> Self {
        Self {
            window_size: 100,
            minimum_calls: 10,
            failure_rate_threshold: 0.5,
            reset_timeout: Duration::from_secs(30),
            half_open_success_threshold: 2,
            half_open_max_calls: 3,
        }
    }
}

impl SlidingWindowConfig {
    /// The settings made usable: every count at least 1, the minimum no larger than the window, the threshold within `(0, 1]` (a threshold that is not a number is 0.5).
    #[must_use]
    pub fn sanitized(self) -> Self {
        let window_size = self.window_size.max(1);
        Self {
            window_size,
            minimum_calls: self.minimum_calls.clamp(1, window_size),
            failure_rate_threshold: if self.failure_rate_threshold.is_finite() {
                self.failure_rate_threshold.clamp(f64::MIN_POSITIVE, 1.0)
            } else {
                0.5
            },
            reset_timeout: self.reset_timeout.max(Duration::from_millis(1)),
            half_open_success_threshold: self.half_open_success_threshold.max(1),
            half_open_max_calls: self.half_open_max_calls.max(1),
        }
    }
}

/// What a sliding-window breaker has seen.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SlidingWindowStatistics {
    /// The state now.
    pub state: CircuitState,
    /// Calls in the window.
    pub calls_in_window: usize,
    /// How many of them failed.
    pub failures_in_window: usize,
    /// `failures_in_window / calls_in_window`, or 0 for an empty window.
    pub failure_rate: f64,
}

#[derive(Debug, Clone)]
struct Inner {
    state: CircuitState,
    /// `true` is a success. Only calls made while closed are recorded.
    outcomes: VecDeque<bool>,
    half_open_successes: u32,
    opened_at_ms: Option<u64>,
    in_flight: u32,
}

impl Inner {
    fn fresh() -> Self {
        Self {
            state: CircuitState::Closed,
            outcomes: VecDeque::new(),
            half_open_successes: 0,
            opened_at_ms: None,
            in_flight: 0,
        }
    }

    fn failure_rate(&self) -> (usize, usize, f64) {
        let failed = self.outcomes.iter().filter(|ok| !**ok).count();
        let n = self.outcomes.len();
        (
            n,
            failed,
            if n == 0 {
                0.0
            } else {
                failed as f64 / n as f64
            },
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Admission {
    Closed,
    Trial,
    Refused,
}

/// A circuit breaker that opens on a failure rate. Cheap to clone: clones share the same window and state.
#[derive(Clone)]
pub struct SlidingWindowCircuitBreaker {
    config: SlidingWindowConfig,
    clock: SharedClock,
    inner: Arc<TVar<Inner>>,
    listeners: Listeners,
}

impl std::fmt::Debug for SlidingWindowCircuitBreaker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlidingWindowCircuitBreaker")
            .field("config", &self.config)
            .field("state", &self.state())
            .finish_non_exhaustive()
    }
}

impl SlidingWindowCircuitBreaker {
    /// A closed breaker with an empty window.
    #[must_use]
    pub fn new(config: SlidingWindowConfig, clock: SharedClock) -> Self {
        Self {
            config: config.sanitized(),
            clock,
            inner: Arc::new(TVar::new(Inner::fresh())),
            listeners: Listeners::default(),
        }
    }

    /// Call `listener(old, new)` every time the state changes.
    pub fn add_listener(
        &self,
        listener: impl Fn(CircuitState, CircuitState) + Send + Sync + 'static,
    ) {
        self.listeners.add(Arc::new(listener));
    }

    /// The state now.
    #[must_use]
    pub fn state(&self) -> CircuitState {
        self.inner.read_atomic().state
    }

    /// The window and its failure rate.
    #[must_use]
    pub fn statistics(&self) -> SlidingWindowStatistics {
        let s = self.inner.read_atomic();
        let (calls, failed, rate) = s.failure_rate();
        SlidingWindowStatistics {
            state: s.state,
            calls_in_window: calls,
            failures_in_window: failed,
            failure_rate: rate,
        }
    }

    /// Open the breaker now, whatever it was.
    pub fn trip(&self) {
        let now = self.clock.now_ms();
        let change = church_stm::atomically_blocking(|tx| {
            let mut s = tx.read(&self.inner)?;
            let old = s.state;
            s.state = CircuitState::Open;
            s.opened_at_ms = Some(now);
            s.in_flight = 0;
            tx.write(&self.inner, s);
            Ok((old != CircuitState::Open).then_some((old, CircuitState::Open)))
        });
        self.listeners.notify(change);
    }

    /// Close the breaker and empty the window.
    pub fn reset(&self) {
        let change = church_stm::atomically_blocking(|tx| {
            let old = tx.read(&self.inner)?.state;
            tx.write(&self.inner, Inner::fresh());
            Ok((old != CircuitState::Closed).then_some((old, CircuitState::Closed)))
        });
        self.listeners.notify(change);
    }

    async fn admit(&self) -> Admission {
        let now = self.clock.now_ms();
        let timeout_ms = u64::try_from(self.config.reset_timeout.as_millis()).unwrap_or(u64::MAX);
        let max_trials = self.config.half_open_max_calls;
        let (admission, change) = church_stm::atomically(|tx| {
            let mut s = tx.read(&self.inner)?;
            let mut change = None;
            if s.state == CircuitState::Open
                && s.opened_at_ms
                    .is_some_and(|t| now.saturating_sub(t) >= timeout_ms)
            {
                s.state = CircuitState::HalfOpen;
                s.half_open_successes = 0;
                s.in_flight = 0;
                change = Some((CircuitState::Open, CircuitState::HalfOpen));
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
            Ok((admission, change))
        })
        .await;
        self.listeners.notify(change);
        admission
    }

    async fn record(&self, admission: Admission, ok: bool) {
        let now = self.clock.now_ms();
        let cfg = self.config;
        let change = church_stm::atomically(|tx| {
            let mut s = tx.read(&self.inner)?;
            let before = s.state;
            if admission == Admission::Trial {
                s.in_flight = s.in_flight.saturating_sub(1);
            }
            match (s.state, admission) {
                (CircuitState::Closed, Admission::Closed) => {
                    s.outcomes.push_back(ok);
                    while s.outcomes.len() > cfg.window_size {
                        s.outcomes.pop_front();
                    }
                    let (calls, _, rate) = s.failure_rate();
                    if calls >= cfg.minimum_calls && rate >= cfg.failure_rate_threshold {
                        s.state = CircuitState::Open;
                        s.opened_at_ms = Some(now);
                    }
                }
                (CircuitState::HalfOpen, Admission::Trial) if ok => {
                    s.half_open_successes += 1;
                    if s.half_open_successes >= cfg.half_open_success_threshold {
                        s = Inner::fresh();
                    }
                }
                (CircuitState::HalfOpen, Admission::Trial) => {
                    s.half_open_successes = 0;
                    s.opened_at_ms = Some(now);
                    s.state = CircuitState::Open;
                    s.in_flight = 0;
                }
                // a call admitted in an earlier state that finishes after the state moved on does not decide the new state
                _ => {}
            }
            let after = s.state;
            tx.write(&self.inner, s);
            Ok((before != after).then_some((before, after)))
        })
        .await;
        self.listeners.notify(change);
    }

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
    breaker: &'a SlidingWindowCircuitBreaker,
    armed: bool,
}

impl Drop for TrialGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.breaker.release_trial();
        }
    }
}

impl Policy for SlidingWindowCircuitBreaker {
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
            let mut guard = TrialGuard {
                breaker: self,
                armed: admission == Admission::Trial,
            };
            let result = op().await;
            guard.armed = false;
            // only the operation's own failures count; another policy's refusal is not the dependency's fault
            let counts = matches!(
                result,
                Ok(_) | Err(Rejected::Failed(_) | Rejected::TimedOut)
            );
            if counts {
                self.record(admission, result.is_ok()).await;
            } else if admission == Admission::Trial {
                self.release_trial();
            }
            result
        }
    }
}
