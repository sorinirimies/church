//! Resilience settings in a TOML file: every pattern that has settings, by name, built once and looked up by name, so an operator can tune them without a rebuild. Ported from the Kotlin `ResilienceConfig` (which reads JSON and Java-style properties; here it is TOML, and a misspelt key is an error rather than ignored).
//!
//! ```toml
//! [circuit_breakers.payments]
//! failure_threshold = 3
//! reset_timeout = "10s"
//!
//! [bulkheads.db]
//! max_concurrent = 8
//! max_wait = "500ms"
//!
//! [rate_limiters.api]
//! per_second = 50
//! burst = 100
//!
//! wait = true              # sleep for a token instead of refusing
//!
//! [time_limiters.search]
//! timeout = "2s"
//!
//! [sliding_window_circuit_breakers.search]
//! window_size = 50
//! failure_rate_threshold = 0.4
//!
//! [adaptive_limiters.db]
//! initial_limit = 10
//! latency_threshold = "250ms"
//!
//! [retries.payments]
//! retries = 4
//! base = "100ms"
//!
//! [hedges.search]
//! delay = "80ms"
//! ```
//!
//! Every key is optional and falls back to the pattern's default. Durations are a number with a unit: `ms`, `s`, `m` or `h` (`"250ms"`, `"1.5s"`, `"2m"`).

use crate::{
    AdaptiveLimiter, AdaptiveLimiterConfig, Bulkhead, BulkheadConfig, CircuitBreaker,
    CircuitBreakerConfig, Hedge, HedgeConfig, RateLimiter, RateLimiterConfig, Retry, RetryConfig,
    SlidingWindowCircuitBreaker, SlidingWindowConfig, TimeLimiter, system_clock,
};
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;
use std::time::Duration;

/// A configuration that could not be read or used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// The TOML is malformed, has an unknown key, or a value of the wrong type or a bad duration. Carries the parser's message.
    Parse(String),
    /// A lookup by name found nothing.
    Unknown {
        /// What was looked up: `circuit breaker`, `bulkhead`, `rate limiter`, `time limiter`, `sliding-window circuit breaker`, `adaptive limiter`, `retry` or `hedge`.
        kind: &'static str,
        /// The name asked for.
        name: String,
    },
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Parse(m) => write!(f, "invalid resilience configuration: {m}"),
            Self::Unknown { kind, name } => {
                write!(f, "no {kind} configured with the name {name:?}")
            }
        }
    }
}

impl std::error::Error for ConfigError {}

/// `"250ms"`, `"1.5s"`, `"2m"`, `"1h"`.
fn parse_duration(text: &str) -> Result<Duration, String> {
    let t = text.trim();
    let (number, unit) = t.split_at(t.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(t.len()));
    let value: f64 = number.trim().parse().map_err(|_| {
        format!("{text:?} is not a duration (use for example \"250ms\", \"1.5s\", \"2m\")")
    })?;
    let per_unit = match unit {
        "ms" => 0.001,
        "s" => 1.0,
        "m" => 60.0,
        "h" => 3600.0,
        _ => return Err(format!("{text:?} has no unit: use ms, s, m or h")),
    };
    Duration::try_from_secs_f64(value * per_unit)
        .map_err(|_| format!("{text:?} is not a valid length of time"))
}

fn duration<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    let text = String::deserialize(d)?;
    parse_duration(&text).map_err(serde::de::Error::custom)
}

fn opt_duration<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
    Option::<String>::deserialize(d)?
        .map(|t| parse_duration(&t).map_err(serde::de::Error::custom))
        .transpose()
}

/// A circuit breaker's settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CircuitBreakerSettings {
    /// Failures in a row that open it.
    pub failure_threshold: u32,
    /// How long it stays open.
    #[serde(deserialize_with = "duration")]
    pub reset_timeout: Duration,
    /// Successes while half open that close it.
    pub half_open_success_threshold: u32,
    /// Trial calls at the same time while half open.
    pub half_open_max_calls: u32,
}

impl Default for CircuitBreakerSettings {
    fn default() -> Self {
        let d = CircuitBreakerConfig::default();
        Self {
            failure_threshold: d.failure_threshold,
            reset_timeout: d.reset_timeout,
            half_open_success_threshold: d.half_open_success_threshold,
            half_open_max_calls: d.half_open_max_calls,
        }
    }
}

impl CircuitBreakerSettings {
    /// The settings as the pattern's own configuration.
    #[must_use]
    pub fn to_config(self) -> CircuitBreakerConfig {
        CircuitBreakerConfig {
            failure_threshold: self.failure_threshold,
            reset_timeout: self.reset_timeout,
            half_open_success_threshold: self.half_open_success_threshold,
            half_open_max_calls: self.half_open_max_calls,
        }
    }
}

/// A bulkhead's settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BulkheadSettings {
    /// Calls that run at the same time.
    pub max_concurrent: usize,
    /// Calls that may wait for a slot.
    pub max_waiting: usize,
    /// How long a call waits; absent waits as long as it takes.
    #[serde(deserialize_with = "opt_duration")]
    pub max_wait: Option<Duration>,
}

impl Default for BulkheadSettings {
    fn default() -> Self {
        let d = BulkheadConfig::default();
        Self {
            max_concurrent: d.max_concurrent,
            max_waiting: d.max_waiting,
            max_wait: d.max_wait,
        }
    }
}

impl BulkheadSettings {
    /// The settings as the pattern's own configuration.
    #[must_use]
    pub fn to_config(self) -> BulkheadConfig {
        BulkheadConfig {
            max_concurrent: self.max_concurrent,
            max_waiting: self.max_waiting,
            max_wait: self.max_wait,
        }
    }
}

/// A rate limiter's settings.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RateLimiterSettings {
    /// Tokens added per second.
    pub per_second: f64,
    /// The size of a burst.
    pub burst: u32,
    /// `true`: a call with no token sleeps until there is one. `false` (the default): it is refused with `RateLimited`.
    pub wait: bool,
}

impl Default for RateLimiterSettings {
    fn default() -> Self {
        let d = RateLimiterConfig::default();
        Self {
            per_second: d.per_second,
            burst: d.burst,
            wait: false,
        }
    }
}

impl RateLimiterSettings {
    /// The settings as the pattern's own configuration.
    #[must_use]
    pub fn to_config(self) -> RateLimiterConfig {
        RateLimiterConfig {
            per_second: self.per_second,
            burst: self.burst,
        }
    }
}

/// A time limiter's settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TimeLimiterSettings {
    /// The time each call is allowed.
    #[serde(deserialize_with = "duration")]
    pub timeout: Duration,
}

impl Default for TimeLimiterSettings {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
        }
    }
}

/// A sliding-window circuit breaker's settings.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SlidingWindowSettings {
    /// How many of the most recent calls the failure rate is taken over.
    pub window_size: usize,
    /// No decision before this many calls are in the window.
    pub minimum_calls: usize,
    /// Open when this fraction of the calls in the window failed: in `(0, 1]`.
    pub failure_rate_threshold: f64,
    /// How long it stays open.
    #[serde(deserialize_with = "duration")]
    pub reset_timeout: Duration,
    /// Successes while half open that close it.
    pub half_open_success_threshold: u32,
    /// Trial calls at the same time while half open.
    pub half_open_max_calls: u32,
}

impl Default for SlidingWindowSettings {
    fn default() -> Self {
        let d = SlidingWindowConfig::default();
        Self {
            window_size: d.window_size,
            minimum_calls: d.minimum_calls,
            failure_rate_threshold: d.failure_rate_threshold,
            reset_timeout: d.reset_timeout,
            half_open_success_threshold: d.half_open_success_threshold,
            half_open_max_calls: d.half_open_max_calls,
        }
    }
}

impl SlidingWindowSettings {
    /// The settings as the pattern's own configuration.
    #[must_use]
    pub fn to_config(self) -> SlidingWindowConfig {
        SlidingWindowConfig {
            window_size: self.window_size,
            minimum_calls: self.minimum_calls,
            failure_rate_threshold: self.failure_rate_threshold,
            reset_timeout: self.reset_timeout,
            half_open_success_threshold: self.half_open_success_threshold,
            half_open_max_calls: self.half_open_max_calls,
        }
    }
}

/// An adaptive limiter's settings.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AdaptiveLimiterSettings {
    /// The limit it starts at.
    pub initial_limit: u32,
    /// The limit never goes below this.
    pub min_limit: u32,
    /// The limit never goes above this.
    pub max_limit: u32,
    /// How much the limit grows after an on-time success.
    pub increase_step: u32,
    /// What the limit is multiplied by on a failure or an overload.
    pub decrease_factor: f64,
    /// A call slower than this counts as an overload; absent turns latency detection off.
    #[serde(deserialize_with = "opt_duration")]
    pub latency_threshold: Option<Duration>,
}

impl Default for AdaptiveLimiterSettings {
    fn default() -> Self {
        let d = AdaptiveLimiterConfig::default();
        Self {
            initial_limit: d.initial_limit,
            min_limit: d.min_limit,
            max_limit: d.max_limit,
            increase_step: d.increase_step,
            decrease_factor: d.decrease_factor,
            latency_threshold: d.latency_threshold,
        }
    }
}

impl AdaptiveLimiterSettings {
    /// The settings as the pattern's own configuration.
    #[must_use]
    pub fn to_config(self) -> AdaptiveLimiterConfig {
        AdaptiveLimiterConfig {
            initial_limit: self.initial_limit,
            min_limit: self.min_limit,
            max_limit: self.max_limit,
            increase_step: self.increase_step,
            decrease_factor: self.decrease_factor,
            latency_threshold: self.latency_threshold,
        }
    }
}

/// A retry's settings: exponential backoff.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetrySettings {
    /// Retries after the first attempt.
    pub retries: u32,
    /// The wait before the first retry.
    #[serde(deserialize_with = "duration")]
    pub base: Duration,
    /// What the wait is multiplied by after each retry.
    pub factor: f64,
    /// The longest wait.
    #[serde(deserialize_with = "duration")]
    pub max_delay: Duration,
    /// Each wait is spread by up to this fraction either way; 0 turns it off.
    pub jitter: f64,
}

impl Default for RetrySettings {
    fn default() -> Self {
        let d = RetryConfig::default();
        Self {
            retries: d.retries,
            base: d.base,
            factor: d.factor,
            max_delay: d.max_delay,
            jitter: d.jitter,
        }
    }
}

impl RetrySettings {
    /// The settings as the pattern's own configuration.
    #[must_use]
    pub fn to_config(self) -> RetryConfig {
        RetryConfig {
            retries: self.retries,
            base: self.base,
            factor: self.factor,
            max_delay: self.max_delay,
            jitter: self.jitter,
        }
    }
}

/// A hedge's settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HedgeSettings {
    /// How long to wait for an attempt before starting the next one.
    #[serde(deserialize_with = "duration")]
    pub delay: Duration,
    /// Extra attempts beyond the first.
    pub max_hedges: u32,
}

impl Default for HedgeSettings {
    fn default() -> Self {
        let d = HedgeConfig::default();
        Self {
            delay: d.delay,
            max_hedges: d.max_hedges,
        }
    }
}

impl HedgeSettings {
    /// The settings as the pattern's own configuration.
    #[must_use]
    pub fn to_config(self) -> HedgeConfig {
        HedgeConfig {
            delay: self.delay,
            max_hedges: self.max_hedges,
        }
    }
}

/// The whole configuration: settings by name for each pattern.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ResilienceConfig {
    /// Circuit breakers by name.
    pub circuit_breakers: BTreeMap<String, CircuitBreakerSettings>,
    /// Bulkheads by name.
    pub bulkheads: BTreeMap<String, BulkheadSettings>,
    /// Rate limiters by name.
    pub rate_limiters: BTreeMap<String, RateLimiterSettings>,
    /// Time limiters by name.
    pub time_limiters: BTreeMap<String, TimeLimiterSettings>,
    /// Sliding-window circuit breakers by name.
    pub sliding_window_circuit_breakers: BTreeMap<String, SlidingWindowSettings>,
    /// Adaptive limiters by name.
    pub adaptive_limiters: BTreeMap<String, AdaptiveLimiterSettings>,
    /// Retries by name.
    pub retries: BTreeMap<String, RetrySettings>,
    /// Hedges by name.
    pub hedges: BTreeMap<String, HedgeSettings>,
}

/// Build one pattern per name.
fn built<S, P>(settings: &BTreeMap<String, S>, make: impl Fn(&S) -> P) -> BTreeMap<String, P> {
    settings
        .iter()
        .map(|(name, s)| (name.clone(), make(s)))
        .collect()
}

impl ResilienceConfig {
    /// Read a configuration from TOML text.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Parse`] with the parser's message and position.
    pub fn from_toml(text: &str) -> Result<Self, ConfigError> {
        toml::from_str(text).map_err(|e| ConfigError::Parse(e.to_string()))
    }

    /// Read a configuration from a TOML file.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Parse`] when the file cannot be read (with the path and the reason) or is not a valid configuration.
    pub fn from_file(path: impl AsRef<std::path::Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .map_err(|e| ConfigError::Parse(format!("cannot read {}: {e}", path.display())))?;
        Self::from_toml(&text)
    }

    /// Build the patterns for `self` **from those of `previous`** (built for `previous_config`): a pattern whose settings did not change is the same instance, with its
    /// state, and only what was added or changed is built new. What a reload does; see [`Reload`] for the report.
    #[must_use]
    pub fn build_from(
        &self,
        previous_config: &Self,
        previous: &ResilienceInstances,
    ) -> (ResilienceInstances, Reload) {
        let mut r = Reload::default();
        let instances = ResilienceInstances {
            circuit_breakers: merged(
                "circuit_breakers",
                &previous_config.circuit_breakers,
                &previous.circuit_breakers,
                &self.circuit_breakers,
                |s| CircuitBreaker::new(s.to_config(), system_clock()),
                &mut r,
            ),
            bulkheads: merged(
                "bulkheads",
                &previous_config.bulkheads,
                &previous.bulkheads,
                &self.bulkheads,
                |s| Bulkhead::new(s.to_config()),
                &mut r,
            ),
            rate_limiters: merged(
                "rate_limiters",
                &previous_config.rate_limiters,
                &previous.rate_limiters,
                &self.rate_limiters,
                |s| {
                    if s.wait {
                        RateLimiter::waiting(s.to_config(), system_clock())
                    } else {
                        RateLimiter::refusing(s.to_config(), system_clock())
                    }
                },
                &mut r,
            ),
            time_limiters: merged(
                "time_limiters",
                &previous_config.time_limiters,
                &previous.time_limiters,
                &self.time_limiters,
                |s| TimeLimiter::new(s.timeout),
                &mut r,
            ),
            sliding_window_circuit_breakers: merged(
                "sliding_window_circuit_breakers",
                &previous_config.sliding_window_circuit_breakers,
                &previous.sliding_window_circuit_breakers,
                &self.sliding_window_circuit_breakers,
                |s| SlidingWindowCircuitBreaker::new(s.to_config(), system_clock()),
                &mut r,
            ),
            adaptive_limiters: merged(
                "adaptive_limiters",
                &previous_config.adaptive_limiters,
                &previous.adaptive_limiters,
                &self.adaptive_limiters,
                |s| AdaptiveLimiter::new(s.to_config(), system_clock()),
                &mut r,
            ),
            retries: merged(
                "retries",
                &previous_config.retries,
                &previous.retries,
                &self.retries,
                |s| Retry::new(s.to_config()),
                &mut r,
            ),
            hedges: merged(
                "hedges",
                &previous_config.hedges,
                &previous.hedges,
                &self.hedges,
                |s| Hedge::new(s.to_config()),
                &mut r,
            ),
        };
        (instances, r)
    }

    /// Build the patterns (on the real clock).
    #[must_use]
    pub fn build(&self) -> ResilienceInstances {
        ResilienceInstances {
            circuit_breakers: built(&self.circuit_breakers, |s| {
                CircuitBreaker::new(s.to_config(), system_clock())
            }),
            bulkheads: built(&self.bulkheads, |s| Bulkhead::new(s.to_config())),
            rate_limiters: built(&self.rate_limiters, |s| {
                if s.wait {
                    RateLimiter::waiting(s.to_config(), system_clock())
                } else {
                    RateLimiter::refusing(s.to_config(), system_clock())
                }
            }),
            time_limiters: built(&self.time_limiters, |s| TimeLimiter::new(s.timeout)),
            sliding_window_circuit_breakers: built(&self.sliding_window_circuit_breakers, |s| {
                SlidingWindowCircuitBreaker::new(s.to_config(), system_clock())
            }),
            adaptive_limiters: built(&self.adaptive_limiters, |s| {
                AdaptiveLimiter::new(s.to_config(), system_clock())
            }),
            retries: built(&self.retries, |s| Retry::new(s.to_config())),
            hedges: built(&self.hedges, |s| Hedge::new(s.to_config())),
        }
    }
}

/// What a reload changed, by `kind/name` (for example `circuit_breakers/payments`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reload {
    /// In the new configuration and not in the old: built new.
    pub added: Vec<String>,
    /// In the old and not in the new: dropped (calls already holding one go on with it).
    pub removed: Vec<String>,
    /// In both with different settings: built new, so its state (a breaker's failures, a limiter's tokens) starts afresh.
    pub changed: Vec<String>,
    /// In both with the same settings: **the same instance as before**, with its state.
    pub kept: Vec<String>,
}

impl Reload {
    /// Whether anything is different from before.
    #[must_use]
    pub fn is_change(&self) -> bool {
        !(self.added.is_empty() && self.removed.is_empty() && self.changed.is_empty())
    }
}

/// The patterns of one kind for a new configuration: an instance whose settings did not change is carried over (it keeps its state), the others are built.
fn merged<S: PartialEq, P: Clone>(
    kind: &str,
    old_settings: &BTreeMap<String, S>,
    old: &BTreeMap<String, P>,
    new_settings: &BTreeMap<String, S>,
    make: impl Fn(&S) -> P,
    report: &mut Reload,
) -> BTreeMap<String, P> {
    let mut out = BTreeMap::new();
    for (name, settings) in new_settings {
        let label = format!("{kind}/{name}");
        match (old_settings.get(name), old.get(name)) {
            (Some(was), Some(instance)) if was == settings => {
                report.kept.push(label);
                out.insert(name.clone(), instance.clone());
            }
            (Some(_), _) => {
                report.changed.push(label);
                out.insert(name.clone(), make(settings));
            }
            _ => {
                report.added.push(label);
                out.insert(name.clone(), make(settings));
            }
        }
    }
    for name in old_settings
        .keys()
        .filter(|n| !new_settings.contains_key(*n))
    {
        report.removed.push(format!("{kind}/{name}"));
    }
    out
}

/// The patterns built from a [`ResilienceConfig`], by name. Clones of what it hands out share state with it.
#[derive(Debug, Clone)]
pub struct ResilienceInstances {
    circuit_breakers: BTreeMap<String, CircuitBreaker>,
    bulkheads: BTreeMap<String, Bulkhead>,
    rate_limiters: BTreeMap<String, RateLimiter>,
    time_limiters: BTreeMap<String, TimeLimiter>,
    sliding_window_circuit_breakers: BTreeMap<String, SlidingWindowCircuitBreaker>,
    adaptive_limiters: BTreeMap<String, AdaptiveLimiter>,
    retries: BTreeMap<String, Retry>,
    hedges: BTreeMap<String, Hedge>,
}

fn names<V>(map: &BTreeMap<String, V>) -> Vec<&str> {
    map.keys().map(String::as_str).collect()
}

fn find<'a, V>(
    map: &'a BTreeMap<String, V>,
    kind: &'static str,
    name: &str,
) -> Result<&'a V, ConfigError> {
    map.get(name).ok_or_else(|| ConfigError::Unknown {
        kind,
        name: name.to_string(),
    })
}

impl ResilienceInstances {
    /// The circuit breaker called `name`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Unknown`] when none is configured with that name (the same for the other lookups).
    pub fn circuit_breaker(&self, name: &str) -> Result<&CircuitBreaker, ConfigError> {
        find(&self.circuit_breakers, "circuit breaker", name)
    }

    /// The bulkhead called `name`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Unknown`] when none is configured with that name.
    pub fn bulkhead(&self, name: &str) -> Result<&Bulkhead, ConfigError> {
        find(&self.bulkheads, "bulkhead", name)
    }

    /// The rate limiter called `name`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Unknown`] when none is configured with that name.
    pub fn rate_limiter(&self, name: &str) -> Result<&RateLimiter, ConfigError> {
        find(&self.rate_limiters, "rate limiter", name)
    }

    /// The time limiter called `name`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Unknown`] when none is configured with that name.
    pub fn time_limiter(&self, name: &str) -> Result<&TimeLimiter, ConfigError> {
        find(&self.time_limiters, "time limiter", name)
    }

    /// The sliding-window circuit breaker called `name`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Unknown`] when none is configured with that name.
    pub fn sliding_window_circuit_breaker(
        &self,
        name: &str,
    ) -> Result<&SlidingWindowCircuitBreaker, ConfigError> {
        find(
            &self.sliding_window_circuit_breakers,
            "sliding-window circuit breaker",
            name,
        )
    }

    /// The adaptive limiter called `name`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Unknown`] when none is configured with that name.
    pub fn adaptive_limiter(&self, name: &str) -> Result<&AdaptiveLimiter, ConfigError> {
        find(&self.adaptive_limiters, "adaptive limiter", name)
    }

    /// The retry called `name`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Unknown`] when none is configured with that name.
    pub fn retry(&self, name: &str) -> Result<&Retry, ConfigError> {
        find(&self.retries, "retry", name)
    }

    /// The hedge called `name`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Unknown`] when none is configured with that name.
    pub fn hedge(&self, name: &str) -> Result<&Hedge, ConfigError> {
        find(&self.hedges, "hedge", name)
    }

    /// The names of the circuit breakers.
    #[must_use]
    pub fn circuit_breaker_names(&self) -> Vec<&str> {
        names(&self.circuit_breakers)
    }

    /// The names of the bulkheads.
    #[must_use]
    pub fn bulkhead_names(&self) -> Vec<&str> {
        names(&self.bulkheads)
    }

    /// The names of the rate limiters.
    #[must_use]
    pub fn rate_limiter_names(&self) -> Vec<&str> {
        names(&self.rate_limiters)
    }

    /// The names of the time limiters.
    #[must_use]
    pub fn time_limiter_names(&self) -> Vec<&str> {
        names(&self.time_limiters)
    }

    /// The names of the sliding-window circuit breakers.
    #[must_use]
    pub fn sliding_window_circuit_breaker_names(&self) -> Vec<&str> {
        names(&self.sliding_window_circuit_breakers)
    }

    /// The names of the adaptive limiters.
    #[must_use]
    pub fn adaptive_limiter_names(&self) -> Vec<&str> {
        names(&self.adaptive_limiters)
    }

    /// The names of the retries.
    #[must_use]
    pub fn retry_names(&self) -> Vec<&str> {
        names(&self.retries)
    }

    /// The names of the hedges.
    #[must_use]
    pub fn hedge_names(&self) -> Vec<&str> {
        names(&self.hedges)
    }
}
