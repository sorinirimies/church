//! Numbers out of the policies, through a trait: a [`Metrics`] is whatever receives counters, gauges and timings (Prometheus, StatsD, a log line, a test), so the crate
//! depends on none of them. [`PolicyExt::metered`](crate::PolicyExt::metered) counts every call by how it ended and times it; the `report_*` functions write a pattern's own
//! statistics (a bulkhead's free slots, a breaker's state) as gauges when you ask, for a scrape or a timer.
//!
//! Names are `church_` plus what is counted; labels say which policy (`policy`) and how a call ended (`outcome`).

use crate::bulkhead::Bulkhead;
use crate::cache::Cache;
use crate::circuit_breaker::{CircuitBreaker, CircuitState};
use crate::policy::Outcome;
use crate::rate_limiter::RateLimiter;
use crate::time_limiter::TimeLimiter;
#[cfg(feature = "std")]
use alloc::{string::String, vec::Vec};
use core::time::Duration;

/// A place to send numbers. Cheap and quick: it is called on the path of every call.
pub trait Metrics: Send + Sync {
    /// Add `delta` to the counter `name` with `labels`.
    fn counter(&self, name: &str, labels: &[(&str, &str)], delta: u64);
    /// Set the gauge `name` with `labels` to `value`.
    fn gauge(&self, name: &str, labels: &[(&str, &str)], value: f64);
    /// Record that something took `elapsed` (a histogram, a summary).
    fn timing(&self, name: &str, labels: &[(&str, &str)], elapsed: Duration);
}

impl Outcome {
    /// The word for a label: `succeeded`, `failed`, `full`, `rate_limited`, `circuit_open`, `timed_out`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Full => "full",
            Self::RateLimited => "rate_limited",
            Self::CircuitOpen => "circuit_open",
            Self::TimedOut => "timed_out",
        }
    }
}

/// What [`PolicyExt::metered`](crate::PolicyExt::metered) does for one call: a count and a timing, labelled with the policy and how the call ended.
pub(crate) fn record_call(
    metrics: &dyn Metrics,
    policy: &str,
    outcome: Outcome,
    elapsed: Duration,
) {
    let labels = [("policy", policy), ("outcome", outcome.as_str())];
    metrics.counter("church_calls_total", &labels, 1);
    metrics.timing("church_call_duration", &labels, elapsed);
}

/// A bulkhead's numbers as gauges: calls asked, succeeded, failed, rejected (all so far) and the slots free now.
pub fn report_bulkhead(metrics: &dyn Metrics, name: &str, bulkhead: &Bulkhead) {
    let s = bulkhead.statistics();
    let labels = [("bulkhead", name)];
    metrics.gauge("church_bulkhead_calls_total", &labels, s.total as f64);
    metrics.gauge(
        "church_bulkhead_succeeded_total",
        &labels,
        s.succeeded as f64,
    );
    metrics.gauge("church_bulkhead_failed_total", &labels, s.failed as f64);
    metrics.gauge("church_bulkhead_rejected_total", &labels, s.rejected as f64);
    metrics.gauge("church_bulkhead_available", &labels, s.available as f64);
}

/// A circuit breaker's state (0 closed, 1 half open, 2 open) and the failures counted in a row.
pub fn report_circuit_breaker(metrics: &dyn Metrics, name: &str, breaker: &CircuitBreaker) {
    let labels = [("breaker", name)];
    let state = match breaker.state() {
        CircuitState::Closed => 0.0,
        CircuitState::HalfOpen => 1.0,
        CircuitState::Open => 2.0,
    };
    metrics.gauge("church_circuit_breaker_state", &labels, state);
    metrics.gauge(
        "church_circuit_breaker_failures",
        &labels,
        f64::from(breaker.failures()),
    );
}

/// A rate limiter's numbers: requests, accepted, rejected (so far) and the tokens in the bucket.
pub fn report_rate_limiter(metrics: &dyn Metrics, name: &str, limiter: &RateLimiter) {
    let s = limiter.statistics();
    let labels = [("limiter", name)];
    metrics.gauge(
        "church_rate_limiter_requests_total",
        &labels,
        s.total as f64,
    );
    metrics.gauge(
        "church_rate_limiter_accepted_total",
        &labels,
        s.accepted as f64,
    );
    metrics.gauge(
        "church_rate_limiter_rejected_total",
        &labels,
        s.rejected as f64,
    );
    metrics.gauge("church_rate_limiter_tokens", &labels, s.available);
}

/// A time limiter's numbers: calls, succeeded, timed out and failed (so far).
pub fn report_time_limiter(metrics: &dyn Metrics, name: &str, limiter: &TimeLimiter) {
    let s = limiter.statistics();
    let labels = [("limiter", name)];
    metrics.gauge("church_time_limiter_calls_total", &labels, s.total as f64);
    metrics.gauge(
        "church_time_limiter_succeeded_total",
        &labels,
        s.succeeded as f64,
    );
    metrics.gauge(
        "church_time_limiter_timed_out_total",
        &labels,
        s.timed_out as f64,
    );
    metrics.gauge("church_time_limiter_failed_total", &labels, s.failed as f64);
}

/// A cache's numbers: hits, misses, evictions (so far), the entries held and the hit rate.
pub fn report_cache<K, V>(metrics: &dyn Metrics, name: &str, cache: &Cache<K, V>)
where
    K: core::hash::Hash + Eq + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    let s = cache.statistics();
    let labels = [("cache", name)];
    metrics.gauge("church_cache_hits_total", &labels, s.hits as f64);
    metrics.gauge("church_cache_misses_total", &labels, s.misses as f64);
    metrics.gauge("church_cache_evictions_total", &labels, s.evictions as f64);
    metrics.gauge("church_cache_size", &labels, s.size as f64);
    metrics.gauge("church_cache_hit_rate", &labels, s.hit_rate);
}

/// A [`Metrics`] that keeps what it is given in memory: for a test, for a status page, or as the thing to read from when no metrics system is wanted.
#[cfg(feature = "std")]
#[derive(Debug, Default)]
pub struct RecordingMetrics {
    counters: std::sync::Mutex<std::collections::BTreeMap<String, u64>>,
    gauges: std::sync::Mutex<std::collections::BTreeMap<String, f64>>,
    timings: std::sync::Mutex<std::collections::BTreeMap<String, Vec<Duration>>>,
}

#[cfg(feature = "std")]
fn key(name: &str, labels: &[(&str, &str)]) -> String {
    let mut sorted: Vec<_> = labels.to_vec();
    sorted.sort_unstable();
    let mut out = String::from(name);
    for (k, v) in sorted {
        out.push('|');
        out.push_str(k);
        out.push('=');
        out.push_str(v);
    }
    out
}

#[cfg(feature = "std")]
impl RecordingMetrics {
    /// Nothing recorded.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The counter `name` with exactly `labels` (in any order): 0 when nothing was added.
    #[must_use]
    pub fn counter_value(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
        self.counters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key(name, labels))
            .copied()
            .unwrap_or(0)
    }

    /// The gauge `name` with exactly `labels`: what it was last set to.
    #[must_use]
    pub fn gauge_value(&self, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
        self.gauges
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key(name, labels))
            .copied()
    }

    /// Every timing recorded under `name` with exactly `labels`, in order.
    #[must_use]
    pub fn timings(&self, name: &str, labels: &[(&str, &str)]) -> Vec<Duration> {
        self.timings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key(name, labels))
            .cloned()
            .unwrap_or_default()
    }
}

#[cfg(feature = "std")]
impl Metrics for RecordingMetrics {
    fn counter(&self, name: &str, labels: &[(&str, &str)], delta: u64) {
        let mut c = self
            .counters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let v = c.entry(key(name, labels)).or_insert(0);
        *v = v.saturating_add(delta);
    }
    fn gauge(&self, name: &str, labels: &[(&str, &str)], value: f64) {
        self.gauges
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key(name, labels), value);
    }
    fn timing(&self, name: &str, labels: &[(&str, &str)], elapsed: Duration) {
        self.timings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(key(name, labels))
            .or_default()
            .push(elapsed);
    }
}
