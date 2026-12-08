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

mod adaptive_limiter;
mod bulkhead;
mod cache;
mod circuit_breaker;
mod clock;
mod failover;
mod hedge;
mod policy;
mod rate_limiter;
mod retry;
mod shared_state;
mod sliding_window;
mod time_limiter;

pub use adaptive_limiter::{AdaptiveLimiter, AdaptiveLimiterConfig, AdaptiveLimiterStatistics};
pub use bulkhead::{Bulkhead, BulkheadConfig, BulkheadStatistics};
pub use cache::{
    Cache, CacheConfig, CacheListener, CacheStatistics, EvictionReason, EvictionStrategy,
    LoadingCache,
};
pub use circuit_breaker::{CircuitBreaker, CircuitBreakerConfig, CircuitState, StateListener};
pub use clock::{
    Clock, EpochClock, ManualClock, SharedClock, SystemClock, epoch_clock, system_clock,
};
pub use failover::{
    AttemptFailure, Failover, FailoverAttempt, FailoverBuilder, FailoverConfigError,
    FailoverExhausted, FailoverRegistry, HealthProbe, ProviderStatistics,
};
pub use hedge::{Hedge, HedgeConfig};
pub use policy::{BoxFuture, Identity, Policy, PolicyExt, Rejected, Then};
pub use rate_limiter::{RateLimiter, RateLimiterConfig, RateLimiterStatistics};
pub use retry::{Retry, RetryBudget, RetryBudgetConfig, RetryConfig};
pub use shared_state::{
    DistributedCircuitBreaker, DistributedRateLimiter, InMemorySharedStateStore, OnStoreError,
    SharedStateStore,
};
pub use sliding_window::{
    SlidingWindowCircuitBreaker, SlidingWindowConfig, SlidingWindowStatistics,
};
pub use time_limiter::{TimeLimiter, TimeLimiterStatistics};
