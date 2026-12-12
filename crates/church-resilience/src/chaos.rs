//! Chaos: inject latency and failures into an operation, to prove the policies around it (and the code that calls them) cope. Put it **inside** a retry or breaker to test them:
//! `breaker.execute(|| async { chaos.run(|| real_call()).await.map_err(Rejected::Failed) })`. Seed the generator and the "random" failures are the same on every run.
//! Ported from the Kotlin `chaos`. (It is a wrapper, not a `Policy`, because its error type is its own.)

use alloc::sync::Arc;
use church_schedule::Rng;
use church_stm::TVar;
use core::future::Future;
use core::time::Duration;

/// The error of a simulated failure when no other error is configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ChaosError;

impl core::fmt::Display for ChaosError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "simulated failure injected by chaos")
    }
}

impl core::error::Error for ChaosError {}

/// What a [`Chaos`] injects.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ChaosConfig {
    /// The chance (0.0 to 1.0) that a call fails instead of running. Out of range is clamped.
    pub failure_rate: f64,
    /// Latency added before every call.
    pub latency: Duration,
    /// Up to this much more, at random, on top of `latency`.
    pub latency_jitter: Duration,
}

impl Default for ChaosConfig {
    fn default() -> Self {
        Self {
            failure_rate: 0.0,
            latency: Duration::ZERO,
            latency_jitter: Duration::ZERO,
        }
    }
}

/// A policy that makes calls slow and/or failing on purpose. A failed call does not run the operation and returns the configured error.
#[derive(Clone)]
pub struct Chaos<E> {
    config: ChaosConfig,
    /// The generator, shared by the clones: each draw is one transaction, so two callers never get the same number.
    rng: TVar<Rng>,
    error: Arc<dyn Fn() -> E + Send + Sync>,
    timer: crate::runtime::TimerHandle,
}

impl<E> core::fmt::Debug for Chaos<E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Chaos")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<E> Chaos<E> {
    /// Inject `config`; a failure is the error `error()` makes. Random, different on every run.
    #[must_use]
    pub fn new(config: ChaosConfig, error: impl Fn() -> E + Send + Sync + 'static) -> Self {
        Self::build(config, Rng::from_entropy(), error)
    }

    /// [`new`](Self::new) with a seed: the same calls fail on every run.
    #[must_use]
    pub fn seeded(
        config: ChaosConfig,
        seed: u64,
        error: impl Fn() -> E + Send + Sync + 'static,
    ) -> Self {
        Self::build(config, Rng::seeded(seed), error)
    }

    fn build(config: ChaosConfig, rng: Rng, error: impl Fn() -> E + Send + Sync + 'static) -> Self {
        let rate = if config.failure_rate.is_nan() {
            0.0
        } else {
            config.failure_rate.clamp(0.0, 1.0)
        };
        Self {
            config: ChaosConfig {
                failure_rate: rate,
                ..config
            },
            rng: TVar::new(rng),
            error: Arc::new(error),
            timer: crate::runtime::TimerHandle::default(),
        }
    }

    /// Use a timer for injected latency on this handle instead of the process-wide timer.
    #[must_use]
    pub fn with_timer(mut self, timer: impl crate::Timer) -> Self {
        self.timer = crate::runtime::TimerHandle::new(timer);
        self
    }

    fn draw(&self) -> f64 {
        church_stm::atomically_now(|tx| {
            let mut rng = tx.read(&self.rng)?;
            let drawn = rng.next_f64();
            tx.write(&self.rng, rng);
            Ok(drawn)
        })
    }
}

impl Chaos<ChaosError> {
    /// Inject `config` with the plain [`ChaosError`].
    #[must_use]
    pub fn with_default_error(config: ChaosConfig) -> Self {
        Self::new(config, || ChaosError)
    }
}

impl<E> Chaos<E> {
    /// Run `op` with the latency and failures injected: wait, then either fail with the configured error (without running `op`) or run it.
    ///
    /// # Errors
    ///
    /// The configured error on a simulated failure, else whatever `op` returns.
    pub async fn run<T, Fut>(&self, op: impl FnOnce() -> Fut) -> Result<T, E>
    where
        Fut: Future<Output = Result<T, E>>,
    {
        let c = self.config;
        if !c.latency.is_zero() || !c.latency_jitter.is_zero() {
            let jitter = if c.latency_jitter.is_zero() {
                Duration::ZERO
            } else {
                c.latency_jitter.mul_f64(self.draw())
            };
            self.timer.sleep(c.latency.saturating_add(jitter)).await;
        }
        if self.draw() < c.failure_rate {
            return Err((self.error)());
        }
        op().await
    }
}
