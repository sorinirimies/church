//! Resilience settings in a TOML file: named circuit breakers, bulkheads, rate limiters and time limiters, built once and looked up by name, so an operator can tune them without a
//! rebuild. Ported from the Kotlin `ResilienceConfig` (which reads JSON and Java-style properties; here it is TOML, and a misspelt key is an error rather than ignored).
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
//! [time_limiters.search]
//! timeout = "2s"
//! ```
//!
//! Every key is optional and falls back to the pattern's default. Durations are a number with a unit: `ms`, `s`, `m` or `h` (`"250ms"`, `"1.5s"`, `"2m"`).

use crate::{
    Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, RateLimiter, RateLimiterConfig,
    TimeLimiter, system_clock,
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
        /// `circuit breaker`, `bulkhead`, `rate limiter` or `time limiter`.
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
}

impl Default for RateLimiterSettings {
    fn default() -> Self {
        let d = RateLimiterConfig::default();
        Self {
            per_second: d.per_second,
            burst: d.burst,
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

    /// Build the patterns (on the real clock).
    #[must_use]
    pub fn build(&self) -> ResilienceInstances {
        ResilienceInstances {
            circuit_breakers: self
                .circuit_breakers
                .iter()
                .map(|(n, s)| {
                    (
                        n.clone(),
                        CircuitBreaker::new(s.to_config(), system_clock()),
                    )
                })
                .collect(),
            bulkheads: self
                .bulkheads
                .iter()
                .map(|(n, s)| (n.clone(), Bulkhead::new(s.to_config())))
                .collect(),
            rate_limiters: self
                .rate_limiters
                .iter()
                .map(|(n, s)| {
                    (
                        n.clone(),
                        RateLimiter::refusing(s.to_config(), system_clock()),
                    )
                })
                .collect(),
            time_limiters: self
                .time_limiters
                .iter()
                .map(|(n, s)| (n.clone(), TimeLimiter::new(s.timeout)))
                .collect(),
        }
    }
}

/// The patterns built from a [`ResilienceConfig`], by name. Clones of what it hands out share state with it.
#[derive(Debug, Clone)]
pub struct ResilienceInstances {
    circuit_breakers: BTreeMap<String, CircuitBreaker>,
    bulkheads: BTreeMap<String, Bulkhead>,
    rate_limiters: BTreeMap<String, RateLimiter>,
    time_limiters: BTreeMap<String, TimeLimiter>,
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

    /// The names of the circuit breakers.
    #[must_use]
    pub fn circuit_breaker_names(&self) -> Vec<&str> {
        self.circuit_breakers.keys().map(String::as_str).collect()
    }

    /// The names of the bulkheads.
    #[must_use]
    pub fn bulkhead_names(&self) -> Vec<&str> {
        self.bulkheads.keys().map(String::as_str).collect()
    }

    /// The names of the rate limiters.
    #[must_use]
    pub fn rate_limiter_names(&self) -> Vec<&str> {
        self.rate_limiters.keys().map(String::as_str).collect()
    }

    /// The names of the time limiters.
    #[must_use]
    pub fn time_limiter_names(&self) -> Vec<&str> {
        self.time_limiters.keys().map(String::as_str).collect()
    }
}
