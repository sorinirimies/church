//! Sharing resilience state between processes: a minimal key-value [`SharedStateStore`] (back it with Redis, a database, anything with compare-and-set), an in-memory
//! implementation, and a rate limiter and a circuit breaker whose counters live in the store, so every instance of a service shares one budget and one view of a dependency's health.
//! Ported from the Kotlin `SharedStateStore` and `DistributedPatterns`.
//!
//! The values stored are plain strings in the **same formats as the Kotlin library** (`rl:<key>` holds `start:count`; `cb:<key>` holds `State:failures:openedAt:successes` with the
//! state spelled `Closed`, `Open` or `HalfOpen`), so a Rust and a Kotlin service can share one store. That was written from reading the Kotlin source and is tested here with strings in
//! that format, not against a running Kotlin service.
//!
//! Every instance must agree on the time: use [`epoch_clock`](crate::epoch_clock) and keep clocks synchronised to well within the window or reset timeout.

use crate::circuit_breaker::{CircuitBreakerConfig, CircuitState};
use crate::clock::SharedClock;
#[cfg(feature = "std")]
use crate::clock::epoch_clock;
use crate::policy::{Policy, Rejected};
use crate::sync::{String, ToString, format};
use alloc::sync::Arc;
use church_stm::TMap;
use core::convert::Infallible;
use core::future::Future;
use core::time::Duration;

/// A key-value store shared by every instance, with an atomic compare-and-set. Values are strings so any backend can hold them.
pub trait SharedStateStore: Send + Sync {
    /// What a backend can fail with (a network error). [`Infallible`] for a store that cannot fail.
    type Error: core::error::Error + Send + Sync + 'static;

    /// The value at `key`, if any.
    fn get(&self, key: &str) -> impl Future<Output = Result<Option<String>, Self::Error>> + Send;

    /// Set `key` to `value`.
    fn set(&self, key: &str, value: &str) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Set `key` to `new` only if it now holds `expected` (`None` meaning "absent"); whether it did. Atomic: of several instances racing with the same `expected`, one wins.
    fn compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        new: &str,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;

    /// Remove `key`.
    fn remove(&self, key: &str) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// A store in this process's memory: for tests, and for a single instance that wants the same code path. Cheap to clone: clones share the entries.
#[derive(Clone, Debug, Default)]
pub struct InMemorySharedStateStore {
    entries: TMap<String, String>,
}

impl InMemorySharedStateStore {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn map(&self) -> &TMap<String, String> {
        &self.entries
    }
}

impl SharedStateStore for InMemorySharedStateStore {
    type Error = Infallible;

    async fn get(&self, key: &str) -> Result<Option<String>, Infallible> {
        let k = key.to_string();
        Ok(church_stm::atomically(|tx| self.map().get(tx, &k)).await)
    }

    async fn set(&self, key: &str, value: &str) -> Result<(), Infallible> {
        let (k, v) = (key.to_string(), value.to_string());
        church_stm::atomically(|tx| self.map().insert(tx, k.clone(), v.clone()).map(drop)).await;
        Ok(())
    }

    async fn compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        new: &str,
    ) -> Result<bool, Infallible> {
        let (k, n) = (key.to_string(), new.to_string());
        Ok(church_stm::atomically(|tx| {
            if self.map().get(tx, &k)?.as_deref() == expected {
                self.map().insert(tx, k.clone(), n.clone())?;
                Ok(true)
            } else {
                Ok(false)
            }
        })
        .await)
    }

    async fn remove(&self, key: &str) -> Result<(), Infallible> {
        let k = key.to_string();
        church_stm::atomically(|tx| self.map().remove(tx, &k).map(drop)).await;
        Ok(())
    }
}

/// Apply `transform` to the value at `key` with a compare-and-set loop. `transform` returns `None` to leave the value alone, or the new value and a result. Retries when another
/// instance changed the value in between (yielding to the runtime each time, so a busy loop cannot starve it).
async fn cas_loop<S: SharedStateStore, R>(
    store: &S,
    key: &str,
    mut transform: impl FnMut(Option<&str>) -> Option<(String, R)>,
    unchanged: impl Fn(Option<&str>) -> R,
) -> Result<R, S::Error> {
    loop {
        let current = store.get(key).await?;
        let Some((next, result)) = transform(current.as_deref()) else {
            return Ok(unchanged(current.as_deref()));
        };
        if store
            .compare_and_set(key, current.as_deref(), &next)
            .await?
        {
            return Ok(result);
        }
        crate::runtime::yield_now().await;
    }
}

/// What to do when the store itself fails (it is down, it timed out).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnStoreError {
    /// Let the call run as if the limiter or breaker were not there: availability over protection. The default: a broken coordination store should not take the service down.
    #[default]
    FailOpen,
    /// Refuse the call: protection over availability.
    FailClosed,
}

/// A fixed-window rate limiter whose counter is in a [`SharedStateStore`]: every instance sharing the store shares one budget of `max_requests` per `window`.
pub struct DistributedRateLimiter<S> {
    store: Arc<S>,
    key: String,
    max_requests: u64,
    window_ms: u64,
    clock: SharedClock,
    on_store_error: OnStoreError,
}

impl<S> Clone for DistributedRateLimiter<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            key: self.key.clone(),
            max_requests: self.max_requests,
            window_ms: self.window_ms,
            clock: Arc::clone(&self.clock),
            on_store_error: self.on_store_error,
        }
    }
}

impl<S> core::fmt::Debug for DistributedRateLimiter<S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("DistributedRateLimiter")
            .field("key", &self.key)
            .field("max_requests", &self.max_requests)
            .field("window_ms", &self.window_ms)
            .finish_non_exhaustive()
    }
}

impl<S: SharedStateStore> DistributedRateLimiter<S> {
    /// A limiter on `key` (stored as `rl:<key>`), on the wall clock. A `max_requests` of 0 becomes 1 and a zero `window` 1 ms.
    #[cfg(feature = "std")]
    #[must_use]
    pub fn new(store: Arc<S>, key: &str, max_requests: u64, window: Duration) -> Self {
        Self::with_clock(store, key, max_requests, window, epoch_clock())
    }

    /// Like `new` (available with `std`), with a clock of your own (a [`ManualClock`](crate::ManualClock) in tests).
    #[must_use]
    pub fn with_clock(
        store: Arc<S>,
        key: &str,
        max_requests: u64,
        window: Duration,
        clock: SharedClock,
    ) -> Self {
        Self {
            store,
            key: format!("rl:{key}"),
            max_requests: max_requests.max(1),
            window_ms: u64::try_from(window.as_millis()).unwrap_or(u64::MAX).max(1),
            clock,
            on_store_error: OnStoreError::default(),
        }
    }

    /// What to do when the store fails (default: [`OnStoreError::FailOpen`]).
    #[must_use]
    pub fn on_store_error(mut self, mode: OnStoreError) -> Self {
        self.on_store_error = mode;
        self
    }

    /// Take one request from the shared budget; whether there was one.
    ///
    /// # Errors
    ///
    /// The store's error.
    pub async fn try_acquire(&self) -> Result<bool, S::Error> {
        let now = self.clock.now_ms();
        let (max, window) = (self.max_requests, self.window_ms);
        cas_loop(
            &*self.store,
            &self.key,
            |current| {
                let mut parts = current.map(|c| c.splitn(2, ':'));
                let start = parts
                    .as_mut()
                    .and_then(|p| p.next())
                    .and_then(|s| s.parse::<u64>().ok());
                let count = parts
                    .as_mut()
                    .and_then(|p| p.next())
                    .and_then(|s| s.parse::<u64>().ok());
                match (start, count) {
                    // nothing stored, unreadable, or the window is over: a new window with this request in it
                    (Some(s), Some(_)) if now.saturating_sub(s) < window && count >= Some(max) => {
                        None
                    }
                    (Some(s), Some(c)) if now.saturating_sub(s) < window => {
                        Some((format!("{s}:{}", c.saturating_add(1)), true))
                    }
                    _ => Some((format!("{now}:1"), true)),
                }
            },
            |_| false,
        )
        .await
    }
}

impl<S: SharedStateStore + 'static> Policy for DistributedRateLimiter<S> {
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
            let allowed = match self.try_acquire().await {
                Ok(a) => a,
                Err(_) => self.on_store_error == OnStoreError::FailOpen,
            };
            if allowed {
                op().await
            } else {
                Err(Rejected::RateLimited)
            }
        }
    }
}

/// The breaker state as it is kept in the store: `State:failures:openedAt:successes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Snapshot {
    state: CircuitState,
    failures: u32,
    opened_at: u64,
    successes: u32,
}

impl Snapshot {
    fn closed() -> Self {
        Self {
            state: CircuitState::Closed,
            failures: 0,
            opened_at: 0,
            successes: 0,
        }
    }

    fn encode(self) -> String {
        let name = match self.state {
            CircuitState::Closed => "Closed",
            CircuitState::Open => "Open",
            CircuitState::HalfOpen => "HalfOpen",
        };
        format!(
            "{name}:{}:{}:{}",
            self.failures, self.opened_at, self.successes
        )
    }

    /// A missing, unreadable or unknown value is a closed breaker, as in the Kotlin version.
    fn decode(raw: Option<&str>) -> Self {
        let Some(raw) = raw else {
            return Self::closed();
        };
        let mut p = raw.split(':');
        let state = match p.next() {
            Some("Closed") => CircuitState::Closed,
            Some("Open") => CircuitState::Open,
            Some("HalfOpen") => CircuitState::HalfOpen,
            _ => return Self::closed(),
        };
        Self {
            state,
            failures: p.next().and_then(|s| s.parse().ok()).unwrap_or(0),
            opened_at: p.next().and_then(|s| s.parse().ok()).unwrap_or(0),
            successes: p.next().and_then(|s| s.parse().ok()).unwrap_or(0),
        }
    }
}

/// A circuit breaker whose state is in a [`SharedStateStore`]: when one instance opens it, every instance sees it open. It uses `failure_threshold`, `reset_timeout` and
/// `half_open_success_threshold` of the [`CircuitBreakerConfig`] (`half_open_max_calls` does not apply: nothing in a shared store can count calls in flight cheaply).
pub struct DistributedCircuitBreaker<S> {
    store: Arc<S>,
    key: String,
    config: CircuitBreakerConfig,
    clock: SharedClock,
    on_store_error: OnStoreError,
}

impl<S> Clone for DistributedCircuitBreaker<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            key: self.key.clone(),
            config: self.config,
            clock: Arc::clone(&self.clock),
            on_store_error: self.on_store_error,
        }
    }
}

impl<S> core::fmt::Debug for DistributedCircuitBreaker<S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("DistributedCircuitBreaker")
            .field("key", &self.key)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<S: SharedStateStore> DistributedCircuitBreaker<S> {
    /// A breaker on `key` (stored as `cb:<key>`), on the wall clock.
    #[cfg(feature = "std")]
    #[must_use]
    pub fn new(store: Arc<S>, key: &str, config: CircuitBreakerConfig) -> Self {
        Self::with_clock(store, key, config, epoch_clock())
    }

    /// Like `new` (available with `std`), with a clock of your own.
    #[must_use]
    pub fn with_clock(
        store: Arc<S>,
        key: &str,
        config: CircuitBreakerConfig,
        clock: SharedClock,
    ) -> Self {
        Self {
            store,
            key: format!("cb:{key}"),
            config: config.sanitized(),
            clock,
            on_store_error: OnStoreError::default(),
        }
    }

    /// What to do when the store fails (default: [`OnStoreError::FailOpen`]: the call runs unprotected).
    #[must_use]
    pub fn on_store_error(mut self, mode: OnStoreError) -> Self {
        self.on_store_error = mode;
        self
    }

    fn reset_elapsed(&self, s: &Snapshot) -> bool {
        let ms = u64::try_from(self.config.reset_timeout.as_millis()).unwrap_or(u64::MAX);
        self.clock.now_ms().saturating_sub(s.opened_at) >= ms
    }

    /// The state now (an open breaker whose timeout has passed reads as half open).
    ///
    /// # Errors
    ///
    /// The store's error.
    pub async fn current_state(&self) -> Result<CircuitState, S::Error> {
        let snap = Snapshot::decode(self.store.get(&self.key).await?.as_deref());
        Ok(
            if snap.state == CircuitState::Open && self.reset_elapsed(&snap) {
                CircuitState::HalfOpen
            } else {
                snap.state
            },
        )
    }

    async fn update(
        &self,
        transform: impl Fn(Snapshot) -> Option<Snapshot>,
    ) -> Result<(), S::Error> {
        cas_loop(
            &*self.store,
            &self.key,
            |raw| {
                let before = Snapshot::decode(raw);
                transform(before)
                    .filter(|after| *after != before)
                    .map(|after| (after.encode(), ()))
            },
            |_| (),
        )
        .await
    }

    async fn admit(&self) -> Result<bool, S::Error> {
        self.update(|s| {
            (s.state == CircuitState::Open && self.reset_elapsed(&s)).then(|| Snapshot {
                state: CircuitState::HalfOpen,
                ..Snapshot::closed()
            })
        })
        .await?;
        let snap = Snapshot::decode(self.store.get(&self.key).await?.as_deref());
        Ok(snap.state != CircuitState::Open)
    }

    async fn record_success(&self) -> Result<(), S::Error> {
        let need = self.config.half_open_success_threshold;
        self.update(|s| match s.state {
            CircuitState::Closed => (s.failures > 0).then(Snapshot::closed),
            CircuitState::HalfOpen if s.successes.saturating_add(1) >= need => {
                Some(Snapshot::closed())
            }
            CircuitState::HalfOpen => Some(Snapshot {
                successes: s.successes.saturating_add(1),
                ..s
            }),
            CircuitState::Open => None,
        })
        .await
    }

    async fn record_failure(&self) -> Result<(), S::Error> {
        let now = self.clock.now_ms();
        let limit = self.config.failure_threshold;
        self.update(|s| match s.state {
            CircuitState::Closed if s.failures.saturating_add(1) >= limit => Some(Snapshot {
                state: CircuitState::Open,
                opened_at: now,
                ..Snapshot::closed()
            }),
            CircuitState::Closed => Some(Snapshot {
                failures: s.failures.saturating_add(1),
                ..s
            }),
            CircuitState::HalfOpen => Some(Snapshot {
                state: CircuitState::Open,
                opened_at: now,
                ..Snapshot::closed()
            }),
            CircuitState::Open => None,
        })
        .await
    }

    /// Open it for every instance now.
    ///
    /// # Errors
    ///
    /// The store's error.
    pub async fn trip(&self) -> Result<(), S::Error> {
        let snap = Snapshot {
            state: CircuitState::Open,
            opened_at: self.clock.now_ms(),
            ..Snapshot::closed()
        };
        self.store.set(&self.key, &snap.encode()).await
    }

    /// Close it for every instance.
    ///
    /// # Errors
    ///
    /// The store's error.
    pub async fn reset(&self) -> Result<(), S::Error> {
        self.store.remove(&self.key).await
    }
}

impl<S: SharedStateStore + 'static> Policy for DistributedCircuitBreaker<S> {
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
            let admitted = match self.admit().await {
                Ok(a) => a,
                Err(_) => self.on_store_error == OnStoreError::FailOpen,
            };
            if !admitted {
                return Err(Rejected::CircuitOpen);
            }
            let result = op().await;
            // only the operation's own failures count; recording is best effort (a failing store must not turn a good answer into an error)
            let _ = match &result {
                Ok(_) => self.record_success().await,
                Err(Rejected::Failed(_) | Rejected::TimedOut) => self.record_failure().await,
                Err(_) => Ok(()),
            };
            result
        }
    }
}
