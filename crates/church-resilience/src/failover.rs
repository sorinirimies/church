//! Failover: try a prioritised list of named providers, falling to the next one when a provider's circuit is open or the provider fails.
//!
//! Each provider has its own [`CircuitBreaker`]. A provider that keeps failing trips open, so later calls skip it at once instead of paying its time-out again, and the breaker's own
//! half-open timeout re-probes it, so the failover **heals back to the preferred provider** by itself. [`Failover::start_health_probing`] also probes open providers in the
//! background so the preferred one is back in use as soon as it recovers rather than when the next caller happens to arrive. Ported from the Kotlin `Failover`.

use crate::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig, CircuitState};
use crate::clock::{SharedClock, system_clock};
use crate::policy::{Policy, Rejected};
use crate::sync::AtomicU64;
use crate::sync::HashSet;
use crate::sync::{Box, String, ToString, Vec};
use alloc::sync::Arc;
use church_stm::TMap;
use core::any::Any;
use core::future::Future;
use core::pin::Pin;
use core::sync::atomic::Ordering;
use core::time::Duration;

type Operation<T, E> =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<T, E>> + Send>> + Send + Sync>;

struct Provider<T, E> {
    name: String,
    breaker: CircuitBreaker,
    op: Operation<T, E>,
    successes: AtomicU64,
    failures: AtomicU64,
    skipped: AtomicU64,
}

/// Why a provider did not give the answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptFailure<E> {
    /// Its circuit was open, so it was not even tried.
    CircuitOpen,
    /// It was tried and failed with this error.
    Failed(E),
}

/// One provider that was tried or skipped on the way to an exhausted failover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailoverAttempt<E> {
    /// The provider's name.
    pub provider: String,
    /// Why it did not answer.
    pub failure: AttemptFailure<E>,
}

/// Every provider was skipped or failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailoverExhausted<E> {
    /// What happened with each provider, in priority order.
    pub attempts: Vec<FailoverAttempt<E>>,
}

impl<E: core::fmt::Display> core::fmt::Display for FailoverExhausted<E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "all failover providers unavailable: ")?;
        for (i, a) in self.attempts.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            match &a.failure {
                AttemptFailure::CircuitOpen => write!(f, "{} (circuit open)", a.provider)?,
                AttemptFailure::Failed(e) => write!(f, "{} (failed: {e})", a.provider)?,
            }
        }
        Ok(())
    }
}

impl<E: core::fmt::Debug + core::fmt::Display> core::error::Error for FailoverExhausted<E> {}

/// A [`FailoverBuilder`] was given something unusable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailoverConfigError {
    /// A provider name was empty or only spaces.
    BlankName,
    /// Two providers had this name.
    DuplicateName(String),
    /// There were no providers.
    NoProviders,
}

impl core::fmt::Display for FailoverConfigError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::BlankName => write!(f, "a failover provider name must not be blank"),
            Self::DuplicateName(n) => write!(f, "duplicate failover provider name: {n:?}"),
            Self::NoProviders => write!(f, "a failover needs at least one provider"),
        }
    }
}

impl core::error::Error for FailoverConfigError {}

/// What a provider has done.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderStatistics {
    /// The provider's name.
    pub name: String,
    /// Its circuit now.
    pub state: CircuitState,
    /// Calls it answered.
    pub successes: u64,
    /// Calls it failed.
    pub failures: u64,
    /// Calls that skipped it because its circuit was open.
    pub skipped: u64,
}

/// Builds a [`Failover`]: add providers in priority order.
pub struct FailoverBuilder<T, E> {
    providers: Vec<Provider<T, E>>,
    clock: SharedClock,
    error: Option<FailoverConfigError>,
}

impl<T, E> core::fmt::Debug for FailoverBuilder<T, E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("FailoverBuilder")
            .field("providers", &self.providers.len())
            .finish_non_exhaustive()
    }
}

impl<T, E> Default for FailoverBuilder<T, E>
where
    T: Send + 'static,
    E: Send + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<T, E> FailoverBuilder<T, E>
where
    T: Send + 'static,
    E: Send + 'static,
{
    /// A builder that uses the real clock.
    #[must_use]
    pub fn new() -> Self {
        Self {
            providers: Vec::new(),
            clock: system_clock(),
            error: None,
        }
    }

    /// Use this clock for every provider's breaker (so tests move time by hand).
    #[must_use]
    pub fn clock(mut self, clock: SharedClock) -> Self {
        self.clock = clock;
        self
    }

    /// Add a provider with the default breaker settings. Providers are tried in the order they are added.
    #[must_use]
    pub fn provider<F, Fut>(self, name: &str, op: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T, E>> + Send + 'static,
    {
        self.provider_with(name, CircuitBreakerConfig::default(), op)
    }

    /// Add a provider with its own breaker settings.
    #[must_use]
    pub fn provider_with<F, Fut>(mut self, name: &str, breaker: CircuitBreakerConfig, op: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T, E>> + Send + 'static,
    {
        if name.trim().is_empty() {
            self.error.get_or_insert(FailoverConfigError::BlankName);
        } else if self.providers.iter().any(|p| p.name == name) {
            self.error
                .get_or_insert(FailoverConfigError::DuplicateName(name.to_string()));
        } else {
            self.providers.push(Provider {
                name: name.to_string(),
                breaker: CircuitBreaker::new(breaker, Arc::clone(&self.clock)),
                op: Arc::new(move || Box::pin(op())),
                successes: AtomicU64::new(0),
                failures: AtomicU64::new(0),
                skipped: AtomicU64::new(0),
            });
        }
        self
    }

    /// The failover.
    ///
    /// # Errors
    ///
    /// A [`FailoverConfigError`] for a blank or duplicate name, or no providers.
    pub fn build(self) -> Result<Failover<T, E>, FailoverConfigError> {
        if let Some(e) = self.error {
            return Err(e);
        }
        if self.providers.is_empty() {
            return Err(FailoverConfigError::NoProviders);
        }
        Ok(Failover {
            providers: Arc::new(self.providers),
        })
    }
}

/// A prioritised list of providers of the same thing. Cheap to clone: clones share the providers and their breakers.
pub struct Failover<T, E> {
    providers: Arc<Vec<Provider<T, E>>>,
}

impl<T, E> Clone for Failover<T, E> {
    fn clone(&self) -> Self {
        Self {
            providers: Arc::clone(&self.providers),
        }
    }
}

impl<T, E> core::fmt::Debug for Failover<T, E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Failover")
            .field(
                "providers",
                &self
                    .providers
                    .iter()
                    .map(|p| p.name.as_str())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl<T, E> Failover<T, E>
where
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    /// Start building one.
    #[must_use]
    pub fn builder() -> FailoverBuilder<T, E> {
        FailoverBuilder::new()
    }

    /// The providers' names, in priority order.
    #[must_use]
    pub fn provider_names(&self) -> Vec<String> {
        self.providers.iter().map(|p| p.name.clone()).collect()
    }

    /// The circuit of one provider; `None` for a name that is not here.
    #[must_use]
    pub fn state_of(&self, name: &str) -> Option<CircuitState> {
        self.providers
            .iter()
            .find(|p| p.name == name)
            .map(|p| p.breaker.state())
    }

    /// What every provider has done.
    #[must_use]
    pub fn statistics(&self) -> Vec<ProviderStatistics> {
        self.providers
            .iter()
            .map(|p| ProviderStatistics {
                name: p.name.clone(),
                state: p.breaker.state(),
                successes: p.successes.load(Ordering::Relaxed),
                failures: p.failures.load(Ordering::Relaxed),
                skipped: p.skipped.load(Ordering::Relaxed),
            })
            .collect()
    }

    /// Run the providers in priority order and return the first answer. A provider whose circuit is open is skipped without being called.
    ///
    /// # Errors
    ///
    /// [`FailoverExhausted`] naming why every provider did not answer.
    pub async fn execute(&self) -> Result<T, FailoverExhausted<E>> {
        let mut attempts = Vec::new();
        for p in self.providers.iter() {
            let r: Result<T, Rejected<E>> = p
                .breaker
                .execute(|| {
                    let fut = (p.op)();
                    async move { fut.await.map_err(Rejected::Failed) }
                })
                .await;
            match r {
                Ok(v) => {
                    p.successes.fetch_add(1, Ordering::Relaxed);
                    return Ok(v);
                }
                Err(Rejected::CircuitOpen) => {
                    p.skipped.fetch_add(1, Ordering::Relaxed);
                    attempts.push(FailoverAttempt {
                        provider: p.name.clone(),
                        failure: AttemptFailure::CircuitOpen,
                    });
                }
                Err(Rejected::Failed(e)) => {
                    p.failures.fetch_add(1, Ordering::Relaxed);
                    attempts.push(FailoverAttempt {
                        provider: p.name.clone(),
                        failure: AttemptFailure::Failed(e),
                    });
                }
                // the breaker produces no other refusal, and the operation cannot return one
                Err(_) => {}
            }
        }
        Err(FailoverExhausted { attempts })
    }

    /// Probe the open providers every `interval`, for ever: a future to run on the executor in use (spawn it, or race it against a shutdown signal).
    /// Each probe is the provider's own call, admitted by its breaker as a half-open trial once the reset timeout has passed, so a recovered preferred
    /// provider is back in use without waiting for a caller.
    pub fn health_probing(&self, interval: Duration) -> impl Future<Output = ()> + Send + 'static
    where
        T: Sync,
    {
        self.probe_with_timer(interval, crate::runtime::TimerHandle::default())
    }

    /// Probe with an instance timer instead of the process-wide timer. Its time must advance consistently with the breakers' clocks.
    pub fn health_probing_with_timer(
        &self,
        interval: Duration,
        timer: impl crate::Timer,
    ) -> impl Future<Output = ()> + Send + 'static
    where
        T: Sync,
    {
        self.probe_with_timer(interval, crate::runtime::TimerHandle::new(timer))
    }

    fn probe_with_timer(
        &self,
        interval: Duration,
        timer: crate::runtime::TimerHandle,
    ) -> impl Future<Output = ()> + Send + 'static
    where
        T: Sync,
    {
        let providers = Arc::clone(&self.providers);
        let interval = interval.max(Duration::from_millis(1));
        async move {
            loop {
                timer.sleep(interval).await;
                for p in providers.iter() {
                    if p.breaker.state() != CircuitState::Open {
                        continue;
                    }
                    let r: Result<T, Rejected<E>> = p
                        .breaker
                        .execute(|| {
                            let fut = (p.op)();
                            async move { fut.await.map_err(Rejected::Failed) }
                        })
                        .await;
                    match r {
                        Ok(_) => {
                            p.successes.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(Rejected::Failed(_)) => {
                            p.failures.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(_) => {}
                    }
                }
            }
        }
    }

    /// [`health_probing`](Self::health_probing) on a tokio task. Stop it with [`HealthProbe::stop`] or by dropping the handle.
    #[cfg(feature = "tokio")]
    pub fn start_health_probing(&self, interval: Duration) -> HealthProbe
    where
        T: Sync,
    {
        HealthProbe {
            task: tokio::spawn(self.health_probing(interval)),
        }
    }
}

/// A running background probe; dropping it stops the probing.
#[cfg(feature = "tokio")]
#[derive(Debug)]
pub struct HealthProbe {
    task: tokio::task::JoinHandle<()>,
}

#[cfg(feature = "tokio")]
impl HealthProbe {
    /// Stop probing.
    pub fn stop(&self) {
        self.task.abort();
    }

    /// Whether the probe is still running.
    #[must_use]
    pub fn is_running(&self) -> bool {
        !self.task.is_finished()
    }
}

#[cfg(feature = "tokio")]
impl Drop for HealthProbe {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Failovers by name, shared across a program: one place to get "the payments failover". Created on first use, type-checked on every use.
#[derive(Clone)]
pub struct FailoverRegistry {
    map: TMap<String, Arc<dyn Any + Send + Sync>>,
}

impl core::fmt::Debug for FailoverRegistry {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("FailoverRegistry")
            .field("names", &self.names())
            .finish()
    }
}

impl Default for FailoverRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl FailoverRegistry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self { map: TMap::new() }
    }

    /// The failover called `name`, built with `build` the first time. Two callers racing for a new name get the same one (the loser's is discarded). `None` when `name` holds a
    /// failover of other types than `T` and `E`.
    ///
    /// # Errors
    ///
    /// The builder's [`FailoverConfigError`] when `name` is new and `build` fails.
    pub fn get_or_create<T, E>(
        &self,
        name: &str,
        build: impl FnOnce(FailoverBuilder<T, E>) -> FailoverBuilder<T, E>,
    ) -> Result<Option<Failover<T, E>>, FailoverConfigError>
    where
        T: Send + 'static,
        E: Send + Sync + 'static,
    {
        let key = name.to_string();
        // one look decides "there with these types", "there with others" or "absent": two looks could see it absent and then present, when another
        // thread registers it in between, and report its types as wrong
        if let Some(present) = church_stm::atomically_now(|tx| self.map.get(tx, &key)) {
            return Ok(present.downcast_ref::<Failover<T, E>>().cloned());
        }
        // built outside the transaction: building has no effect worth undoing, but a transaction must not run it many times
        let fresh = build(FailoverBuilder::new()).build()?;
        let stored: Arc<dyn Any + Send + Sync> = Arc::new(fresh);
        let winner = church_stm::atomically_now(|tx| match self.map.get(tx, &key)? {
            Some(present) => Ok(present),
            None => {
                self.map.insert(tx, key.clone(), Arc::clone(&stored))?;
                Ok(Arc::clone(&stored))
            }
        });
        Ok(winner.downcast_ref::<Failover<T, E>>().cloned())
    }

    /// The failover called `name`, if it exists and has these types.
    #[must_use]
    pub fn get<T, E>(&self, name: &str) -> Option<Failover<T, E>>
    where
        T: Send + 'static,
        E: Send + 'static,
    {
        let key = name.to_string();
        church_stm::atomically_now(|tx| self.map.get(tx, &key))
            .and_then(|a| a.downcast_ref::<Failover<T, E>>().cloned())
    }

    /// Whether a failover is registered under `name`, of any types.
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        let key = name.to_string();
        church_stm::atomically_now(|tx| self.map.contains_key(tx, &key))
    }

    /// Forget the failover called `name`; whether there was one.
    pub fn remove(&self, name: &str) -> bool {
        let key = name.to_string();
        church_stm::atomically_now(|tx| self.map.remove(tx, &key)).is_some()
    }

    /// The names registered.
    #[must_use]
    pub fn names(&self) -> HashSet<String> {
        church_stm::atomically_now(|tx| self.map.entries(tx))
            .into_iter()
            .map(|(k, _)| k)
            .collect()
    }
}
