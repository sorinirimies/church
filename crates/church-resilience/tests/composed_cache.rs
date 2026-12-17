//! A real public policy chain under paused Tokio time and the shared ManualClock.
#![cfg(feature = "tokio")]

use church_clock::{Clock, ManualClock};
use church_resilience::{
    BoxFuture, Bulkhead, BulkheadConfig, Cache, CacheConfig, CircuitBreaker, CircuitBreakerConfig,
    CircuitState, Hedge, HedgeConfig, Policy, PolicyExt, Rejected, Retry, TimeLimiter, Timer,
};
use church_schedule::Schedule;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

/// The manual clock moves when a paused-Tokio timer actually fires, not when it is constructed.
#[derive(Clone)]
struct PausedTimer {
    start: tokio::time::Instant,
    clock: ManualClock,
}

impl Timer for PausedTimer {
    fn sleep(&self, delay: Duration) -> BoxFuture<'static, ()> {
        let timer = self.clone();
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            let elapsed = u64::try_from(timer.start.elapsed().as_millis()).expect("test duration");
            timer.clock.set_ms(elapsed.max(timer.clock.now_ms()));
        })
    }

    fn now(&self) -> Duration {
        Duration::from_millis(self.clock.now_ms())
    }
}

#[tokio::test(start_paused = true)]
async fn cached_retry_breaker_bulkhead_timeout_and_hedge_share_time() {
    let clock = ManualClock::new();
    let timer = PausedTimer {
        start: tokio::time::Instant::now(),
        clock: clock.clone(),
    };
    let retry = Retry::with_schedule(Schedule::constant(Duration::from_millis(20)).take(1))
        .with_timer(timer.clone());
    let breaker = CircuitBreaker::new(CircuitBreakerConfig::default(), Arc::new(clock.clone()));
    let bulkhead = Bulkhead::new(BulkheadConfig::default()).with_timer(timer.clone());
    let timeout = TimeLimiter::new(Duration::from_millis(100)).with_timer(timer.clone());
    let hedge = Hedge::new(HedgeConfig {
        delay: Duration::from_millis(10),
        max_hedges: 1,
    })
    .with_timer(timer);
    let policy = retry
        .then(breaker.clone())
        .then(bulkhead)
        .then(timeout.clone())
        .then(hedge);
    let cache = Cache::new(
        CacheConfig {
            ttl: Some(Duration::from_secs(1)),
            ..CacheConfig::default()
        },
        Arc::new(clock.clone()),
    );
    let calls = AtomicUsize::new(0);

    let result = cache
        .get_or_load("item", || async {
            policy
                .execute(|| async {
                    match calls.fetch_add(1, Ordering::SeqCst) {
                        0 | 1 => Err(Rejected::Failed("down")),
                        2 => core::future::pending().await,
                        _ => Ok(42),
                    }
                })
                .await
        })
        .await;
    assert_eq!(result, Ok(42));
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(clock.now_ms(), 30);
    assert_eq!(breaker.state(), CircuitState::Closed);
    assert_eq!(breaker.failures(), 0);
    let stats = timeout.statistics();
    assert_eq!((stats.total, stats.failed, stats.succeeded), (2, 1, 1));
    let cached = cache
        .get_or_load("item", || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Err::<i32, _>(Rejected::Failed("unexpected reload"))
        })
        .await;
    assert_eq!(cached, Ok(42));
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}
