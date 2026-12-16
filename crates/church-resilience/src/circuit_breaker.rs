//! Circuit breaker: after `failure_threshold` failures in a row it opens and refuses calls; after `reset_timeout` it lets a few trial calls through (half open);
//! `half_open_success_threshold` successes close it again, and any failure while half open opens it again. Ported from the Kotlin `CircuitBreaker`.
//!
//! The states, the trial calls and the listeners are the shared breaker core (`breaker_core`); this file adds the rule "so many failures in a row".

use crate::breaker_core::{Machine, Recorded, Recovery, Rule};
use crate::clock::SharedClock;
use crate::policy::{Policy, Rejected};
use alloc::sync::Arc;
use core::future::Future;
use core::time::Duration;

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

/// A function told when a breaker changes state: `(old, new)`. It runs on the thread that caused the change, after the change is made; a panic in it is
/// contained (it cannot break the breaker) and a listener must not block.
pub type StateListener = Arc<dyn Fn(CircuitState, CircuitState) + Send + Sync>;

/// Opens after `threshold` failures in a row; a success forgets them.
#[derive(Debug, Clone, Copy)]
struct InARow {
    threshold: u32,
}

impl Rule for InARow {
    /// Failures in a row.
    type Counts = u32;

    fn record(&self, failures: &mut u32, ok: bool) -> Recorded {
        if ok {
            // nothing to forget: a success through a healthy breaker writes nothing
            if *failures == 0 {
                return Recorded::Unchanged;
            }
            *failures = 0;
            return Recorded::Counted;
        }
        *failures = failures.saturating_add(1);
        if *failures >= self.threshold {
            Recorded::Open
        } else {
            Recorded::Counted
        }
    }
}

/// A circuit breaker. Cheap to clone: clones share the same state.
#[derive(Clone)]
pub struct CircuitBreaker {
    config: CircuitBreakerConfig,
    machine: Machine<InARow>,
}

impl core::fmt::Debug for CircuitBreaker {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("CircuitBreaker")
            .field("config", &self.config)
            .field("state", &self.state())
            .finish_non_exhaustive()
    }
}

impl CircuitBreaker {
    /// A closed breaker.
    #[must_use]
    pub fn new(config: CircuitBreakerConfig, clock: SharedClock) -> Self {
        let config = config.sanitized();
        Self {
            config,
            machine: Machine::new(
                InARow {
                    threshold: config.failure_threshold,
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

    /// Count a call that took **at least `threshold`** as a failure, even when it succeeded: a dependency that answers, but too slowly, opens the breaker like one
    /// that fails (and a slow trial call while half open opens it again). The caller still gets the slow call's answer; only the count differs. Time is the
    /// breaker's clock. This does not cut a call short: for that, put a [`TimeLimiter`](crate::TimeLimiter) inside, whose timeouts count as failures already.
    #[must_use]
    pub fn slow_calls_fail(mut self, threshold: Duration) -> Self {
        self.machine.slow_calls_fail(threshold);
        self
    }

    /// Call `listener(old, new)` every time the state changes (closed to open, open to half open, and so on), including by [`trip`](Self::trip) and [`reset`](Self::reset).
    pub fn add_listener(
        &self,
        listener: impl Fn(CircuitState, CircuitState) + Send + Sync + 'static,
    ) {
        self.machine.add_listener(Arc::new(listener));
    }

    /// The state now (an open breaker whose timeout has passed reads as half open only once a call arrives).
    #[must_use]
    pub fn state(&self) -> CircuitState {
        self.machine.state()
    }

    /// Failures counted in a row while closed.
    #[must_use]
    pub fn failures(&self) -> u32 {
        self.machine.snapshot().1
    }

    /// Open the breaker now, whatever it was.
    pub fn trip(&self) {
        self.machine.trip();
    }

    /// Close the breaker and forget its counts.
    pub fn reset(&self) {
        self.machine.reset();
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
        self.machine.run(op)
    }
}
