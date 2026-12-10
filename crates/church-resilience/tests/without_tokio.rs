//! The crate built without tokio (`--no-default-features`), on smol: the policies that wait (retry, time limiter, hedge, bulkhead, rate limiter,
//! failover's probing) sleep on the timer given to `set_timer`. CI runs it with
//! `cargo test -p church-resilience --no-default-features --features std --test without_tokio`.
#![cfg(all(feature = "std", not(feature = "tokio")))]

use church_resilience::{
    BoxFuture, Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, Hedge, HedgeConfig,
    ManualClock, Outcome, Policy, PolicyExt, RateLimiter, RateLimiterConfig, Rejected, Retry,
    RetryConfig, TimeLimiter, Timer, set_timer,
};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

/// smol's timer.
struct SmolTimer(Instant);

impl Timer for SmolTimer {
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
    ONCE.call_once(|| assert!(set_timer(SmolTimer(Instant::now()))));
}

#[test]
fn retry_time_limit_and_hedge_wait_on_smol() {
    setup();
    smol::block_on(async {
        // a retry that backs off: two failures, then success, after two waits of 20 ms
        let calls = AtomicU32::new(0);
        let retry = Retry::new(RetryConfig {
            retries: 3,
            base: Duration::from_millis(20),
            factor: 1.0,
            max_delay: Duration::from_millis(20),
            jitter: 0.0,
        });
        let started = Instant::now();
        let r = retry
            .execute(|| async {
                if calls.fetch_add(1, Ordering::SeqCst) < 2 {
                    Err(Rejected::Failed("down"))
                } else {
                    Ok(7)
                }
            })
            .await;
        assert_eq!(r, Ok(7));
        assert!(started.elapsed() >= Duration::from_millis(40), "it waited");

        // a time limit that cuts a slow call off
        let limit = TimeLimiter::new(Duration::from_millis(30));
        let started = Instant::now();
        let slow: Result<u8, Rejected<&str>> = limit
            .execute(|| async {
                smol::Timer::after(Duration::from_secs(5)).await;
                Ok(1)
            })
            .await;
        assert_eq!(slow, Err(Rejected::TimedOut));
        assert!(started.elapsed() < Duration::from_secs(1));

        // a hedge: the first attempt hangs, the second (after 20 ms) answers
        let attempts = AtomicU32::new(0);
        let hedge = Hedge::new(HedgeConfig {
            delay: Duration::from_millis(20),
            max_hedges: 1,
        });
        let r = hedge
            .execute(|| async {
                if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    smol::Timer::after(Duration::from_secs(5)).await;
                }
                Ok::<u8, Rejected<&str>>(2)
            })
            .await;
        assert_eq!(r, Ok(2));
    });
}

#[test]
fn a_bulkhead_a_breaker_and_a_waiting_rate_limiter_on_smol_threads() {
    setup();
    let bulkhead = Bulkhead::new(BulkheadConfig {
        max_concurrent: 2,
        max_waiting: 100,
        max_wait: Some(Duration::from_secs(5)),
    });
    let inside = Arc::new(AtomicU32::new(0));
    let most = Arc::new(AtomicU32::new(0));
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let (b, inside, most) = (bulkhead.clone(), Arc::clone(&inside), Arc::clone(&most));
            std::thread::spawn(move || {
                smol::block_on(async {
                    b.execute(|| async {
                        let n = inside.fetch_add(1, Ordering::SeqCst) + 1;
                        most.fetch_max(n, Ordering::SeqCst);
                        smol::Timer::after(Duration::from_millis(10)).await;
                        inside.fetch_sub(1, Ordering::SeqCst);
                        Ok::<(), Rejected<&str>>(())
                    })
                    .await
                })
            })
        })
        .collect();
    for t in tasks {
        assert_eq!(t.join().expect("a caller"), Ok(()));
    }
    assert_eq!(
        most.load(Ordering::SeqCst),
        2,
        "never more than two at once"
    );

    smol::block_on(async {
        let breaker = CircuitBreaker::new(
            CircuitBreakerConfig {
                failure_threshold: 2,
                ..CircuitBreakerConfig::default()
            },
            Arc::new(ManualClock::new()),
        );
        let heard: Arc<Mutex<Vec<Outcome>>> = Arc::default();
        let log = Arc::clone(&heard);
        let watched = breaker
            .clone()
            .observed(move |o, _| log.lock().unwrap().push(o));
        for _ in 0..3 {
            let _ = watched
                .execute(|| async { Err::<u8, _>(Rejected::Failed("x")) })
                .await;
        }
        assert_eq!(
            *heard.lock().unwrap(),
            [Outcome::Failed, Outcome::Failed, Outcome::CircuitOpen]
        );

        // 20 a second, a burst of one: the third call waits about 100 ms
        let limiter = RateLimiter::waiting(
            RateLimiterConfig {
                per_second: 20.0,
                burst: 1,
            },
            church_resilience::system_clock(),
        );
        let started = Instant::now();
        for _ in 0..3 {
            let r: Result<u8, Rejected<&str>> = limiter.execute(|| async { Ok(1) }).await;
            assert_eq!(r, Ok(1));
        }
        assert!(started.elapsed() >= Duration::from_millis(80));
    });
}
