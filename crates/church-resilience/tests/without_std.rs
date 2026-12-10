//! The crate built without the standard library (`--no-default-features`), run on the host: a timer given with `set_timer`, and
//! `system_clock()` reading that timer. CI runs it with `cargo test -p church-resilience --no-default-features --test without_std`.
#![cfg(not(feature = "std"))]

use church_resilience::{
    BoxFuture, Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, CircuitState,
    Policy, PolicyExt, RateLimiter, RateLimiterConfig, Rejected, Retry, RetryConfig, TimeLimiter,
    Timer, set_timer, system_clock,
};
use std::sync::Once;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

/// A stand-in for a chip's timer (Embassy's `Timer::after`).
struct ChipTimer(Instant);

impl Timer for ChipTimer {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            smol::Timer::after(duration).await;
        })
    }
    fn now(&self) -> Duration {
        self.0.elapsed()
    }
}

fn setup() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| assert!(set_timer(ChipTimer(Instant::now()))));
}

#[test]
fn the_policies_work_without_the_standard_library() {
    setup();
    smol::block_on(async {
        // retry, through a breaker, under a time limit, through a bulkhead: the usual chain
        let breaker = CircuitBreaker::new(
            CircuitBreakerConfig {
                failure_threshold: 5,
                ..CircuitBreakerConfig::default()
            },
            system_clock(),
        );
        let chain = Retry::new(RetryConfig {
            retries: 3,
            base: Duration::from_millis(10),
            factor: 2.0,
            max_delay: Duration::from_millis(50),
            jitter: 0.0,
        })
        .then(breaker.clone())
        .then(TimeLimiter::new(Duration::from_millis(200)))
        .then(Bulkhead::new(BulkheadConfig::default()));
        let calls = AtomicU32::new(0);
        let started = Instant::now();
        let r = chain
            .execute(|| async {
                if calls.fetch_add(1, Ordering::SeqCst) < 2 {
                    Err(Rejected::Failed("sensor busy"))
                } else {
                    Ok(21)
                }
            })
            .await;
        assert_eq!(r, Ok(21));
        assert!(
            started.elapsed() >= Duration::from_millis(30),
            "the retry waited on the timer"
        );
        assert_eq!(breaker.state(), CircuitState::Closed);

        // the system clock is the timer's: a waiting limiter of 20 a second makes the third call wait
        let limiter = RateLimiter::waiting(
            RateLimiterConfig {
                per_second: 20.0,
                burst: 1,
            },
            system_clock(),
        );
        let started = Instant::now();
        for _ in 0..3 {
            let r: Result<u8, Rejected<&str>> = limiter.execute(|| async { Ok(1) }).await;
            assert_eq!(r, Ok(1));
        }
        assert!(started.elapsed() >= Duration::from_millis(80));
    });
}
