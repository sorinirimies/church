//! Composable resilience for async Rust, built on software transactional memory ([`church_stm`]): where several counters must change together, or a caller must wait
//! for room without polling, that is what the STM is for.
//!
//! The patterns are ported from [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit). Each implements [`Policy`], so they compose:
//! `retry.then(breaker).then(rate_limiter).then(bulkhead)`.

// `Policy::execute` returns `impl Future + Send` on purpose: an `async fn` in a trait does not promise that its future is `Send`, and a policy must work on a
// multi-threaded runtime, where tasks are spawned.
#![allow(
    clippy::manual_async_fn,
    reason = "the returned future must be Send, which an async fn in a trait does not promise"
)]
#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

mod adaptive_limiter;
mod breaker_core;
mod bulkhead;
mod cache;
mod chaos;
mod circuit_breaker;
mod clock;
#[cfg(feature = "config")]
mod config;
mod deadline;
mod failover;
mod hedge;
mod metrics;
mod policy;
mod rate_limiter;
#[cfg(feature = "redis")]
mod redis_store;
#[cfg(feature = "config")]
mod reload;
mod retry;
mod runtime;
mod shared_state;
mod sliding_window;
#[cfg(feature = "stream")]
mod stream;
mod sync;
mod time_limiter;
#[cfg(feature = "tower")]
mod tower;

pub use adaptive_limiter::{AdaptiveLimiter, AdaptiveLimiterConfig, AdaptiveLimiterStatistics};
pub use bulkhead::{Bulkhead, BulkheadConfig, BulkheadStatistics};
pub use cache::{
    Cache, CacheConfig, CacheListener, CacheStatistics, EvictionReason, EvictionStrategy,
    LoadingCache,
};
pub use chaos::{Chaos, ChaosConfig, ChaosError};
pub use church_clock::Deadline;
pub use circuit_breaker::{CircuitBreaker, CircuitBreakerConfig, CircuitState, StateListener};
pub use clock::{Clock, ManualClock, SharedClock, system_clock};
#[cfg(feature = "std")]
pub use clock::{EpochClock, SystemClock, epoch_clock};
#[cfg(feature = "tokio")]
pub use clock::{TokioClock, tokio_clock};
#[cfg(feature = "config")]
pub use config::{
    AdaptiveLimiterSettings, BulkheadSettings, CircuitBreakerSettings, ConfigError, HedgeSettings,
    RateLimiterSettings, Reload, ResilienceConfig, ResilienceInstances, RetrySettings,
    SlidingWindowSettings, TimeLimiterSettings,
};
pub use deadline::DeadlineLimit;
#[cfg(feature = "tokio")]
pub use failover::HealthProbe;
pub use failover::{
    AttemptFailure, Failover, FailoverAttempt, FailoverBuilder, FailoverConfigError,
    FailoverExhausted, FailoverRegistry, ProviderStatistics,
};
pub use hedge::{Hedge, HedgeConfig, TimedHedge};
#[cfg(feature = "std")]
pub use metrics::RecordingMetrics;
pub use metrics::{
    Metrics, report_bulkhead, report_cache, report_circuit_breaker, report_rate_limiter,
    report_time_limiter,
};
pub use policy::{
    BoxFuture, DynPolicy, Identity, Observed, Outcome, Policy, PolicyExt, Rejected, Then,
};
pub use rate_limiter::{
    RateLimiter, RateLimiterConfig, RateLimiterStatistics, SlidingWindowRateConfig,
    SlidingWindowRateLimiter,
};
#[cfg(feature = "redis")]
pub use redis_store::RedisSharedStateStore;
#[cfg(feature = "config")]
pub use reload::ConfigHandle;
pub use retry::{Retry, RetryBudget, RetryBudgetConfig, RetryConfig};
#[cfg(feature = "tokio")]
pub use runtime::TokioTimer;
pub use runtime::{Timer, set_timer};
pub use shared_state::{
    DistributedCircuitBreaker, DistributedRateLimiter, InMemorySharedStateStore, OnStoreError,
    SharedStateStore,
};
pub use sliding_window::{
    SlidingWindowCircuitBreaker, SlidingWindowConfig, SlidingWindowStatistics,
};
#[cfg(feature = "stream")]
pub use stream::through_policy;
pub use time_limiter::{TimeLimiter, TimeLimiterStatistics};
#[cfg(feature = "tower")]
pub use tower::{PolicyLayer, PolicyService};

/// The README's examples are compiled and run with the doc tests, so they cannot go stale.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
