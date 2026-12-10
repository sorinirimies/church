//! Sliding-window circuit breaker: opens on a failure *rate* over the last N calls instead of a count of failures in a row.
//!
//! Counting failures in a row is blind to a steady, serious error rate: a service failing one call in three never trips a breaker that wants five in a row. A window
//! asks "what fraction of the last N calls failed?". Otherwise it behaves like [`CircuitBreaker`](crate::CircuitBreaker): closed, open (fail fast), half open (a few trial
//! calls), with the same timeout and success-threshold rules. Ported from the Kotlin `SlidingWindowCircuitBreaker`.

use crate::breaker_core::{Machine, Recorded, Recovery, Rule};
use crate::circuit_breaker::CircuitState;
use crate::clock::SharedClock;
use crate::policy::{Policy, Rejected};
use alloc::collections::VecDeque;
use alloc::sync::Arc;
use core::future::Future;
use core::time::Duration;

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

/// Opens when enough of the last `window_size` calls failed.
#[derive(Debug, Clone, Copy)]
struct FailureRate {
    window_size: usize,
    minimum_calls: usize,
    threshold: f64,
}

/// The calls in a window, how many failed, and that as a fraction (0 for an empty window).
fn failure_rate(outcomes: &VecDeque<bool>) -> (usize, usize, f64) {
    let failed = outcomes.iter().filter(|ok| !**ok).count();
    let n = outcomes.len();
    let rate = if n == 0 {
        0.0
    } else {
        failed as f64 / n as f64
    };
    (n, failed, rate)
}

impl Rule for FailureRate {
    /// The outcomes of the most recent calls made while closed; `true` is a success.
    type Counts = VecDeque<bool>;

    fn record(&self, outcomes: &mut VecDeque<bool>, ok: bool) -> Recorded {
        outcomes.push_back(ok);
        while outcomes.len() > self.window_size {
            outcomes.pop_front();
        }
        let (calls, _, rate) = failure_rate(outcomes);
        if calls >= self.minimum_calls && rate >= self.threshold {
            Recorded::Open
        } else {
            Recorded::Counted
        }
    }
}

/// A circuit breaker that opens on a failure rate. Cheap to clone: clones share the same window and state.
#[derive(Clone)]
pub struct SlidingWindowCircuitBreaker {
    config: SlidingWindowConfig,
    machine: Machine<FailureRate>,
}

impl core::fmt::Debug for SlidingWindowCircuitBreaker {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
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
        let config = config.sanitized();
        Self {
            config,
            machine: Machine::new(
                FailureRate {
                    window_size: config.window_size,
                    minimum_calls: config.minimum_calls,
                    threshold: config.failure_rate_threshold,
                },
                Recovery {
                    reset_timeout: config.reset_timeout,
                    success_threshold: config.half_open_success_threshold,
                    max_calls: config.half_open_max_calls,
                },
                clock,
            ),
        }
    }

    /// Call `listener(old, new)` every time the state changes.
    pub fn add_listener(
        &self,
        listener: impl Fn(CircuitState, CircuitState) + Send + Sync + 'static,
    ) {
        self.machine.add_listener(Arc::new(listener));
    }

    /// The state now.
    #[must_use]
    pub fn state(&self) -> CircuitState {
        self.machine.state()
    }

    /// The window and its failure rate.
    #[must_use]
    pub fn statistics(&self) -> SlidingWindowStatistics {
        let (state, outcomes) = self.machine.snapshot();
        let (calls, failed, rate) = failure_rate(&outcomes);
        SlidingWindowStatistics {
            state,
            calls_in_window: calls,
            failures_in_window: failed,
            failure_rate: rate,
        }
    }

    /// Open the breaker now, whatever it was.
    pub fn trip(&self) {
        self.machine.trip();
    }

    /// Close the breaker and empty the window.
    pub fn reset(&self) {
        self.machine.reset();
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
        self.machine.run(op)
    }
}
