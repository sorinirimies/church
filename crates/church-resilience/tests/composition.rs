//! What the Kotlin kit's `Policy.kt` has beyond `a.then(b)`: a chain built from a list, a retry that looks at the error, a listener on any policy,
//! and a rate limiter with a sliding window.
#![cfg(feature = "tokio")]

use church_resilience::{
    Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, DynPolicy, Identity,
    ManualClock, Outcome, Policy, PolicyExt, Rejected, Retry, RetryConfig, SlidingWindowRateConfig,
    SlidingWindowRateLimiter, TimeLimiter,
};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn retry(retries: u32) -> Retry {
    Retry::new(RetryConfig {
        retries,
        base: Duration::from_millis(10),
        factor: 1.0,
        max_delay: Duration::from_millis(10),
        jitter: 0.0,
    })
}

/// An operation that fails with "down" for its first `fail` calls.
fn flaky(
    fail: u32,
    calls: &Arc<AtomicU32>,
) -> impl Fn() -> std::future::Ready<Result<u32, Rejected<String>>> + Send + Sync + use<> {
    let calls = Arc::clone(calls);
    move || {
        let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
        std::future::ready(if n <= fail {
            Err(Rejected::Failed("down".to_string()))
        } else {
            Ok(n)
        })
    }
}

#[tokio::test(start_paused = true)]
async fn a_chain_built_from_a_list_behaves_like_the_same_chain_written_out() {
    let clock = Arc::new(ManualClock::new());
    let breaker = || {
        CircuitBreaker::new(
            CircuitBreakerConfig {
                failure_threshold: 3,
                ..CircuitBreakerConfig::default()
            },
            clock.clone(),
        )
    };
    let (dyn_breaker, static_breaker) = (breaker(), breaker());
    let chain = DynPolicy::combine([
        retry(5).boxed(),
        dyn_breaker.clone().boxed(),
        Bulkhead::new(BulkheadConfig::default()).boxed(),
    ]);
    let written = retry(5)
        .then(static_breaker.clone())
        .then(Bulkhead::new(BulkheadConfig::default()));

    // two failures, then it works: both retry through the breaker and get the third call's answer
    let (c1, c2) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    assert_eq!(chain.execute(flaky(2, &c1)).await, Ok(3));
    assert_eq!(written.execute(flaky(2, &c2)).await, Ok(3));
    // it never works: the breaker opens at the third failure, and the retry does not retry a refusal
    let (c1, c2) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    assert_eq!(
        chain.execute(flaky(99, &c1)).await,
        Err(Rejected::CircuitOpen)
    );
    assert_eq!(
        written.execute(flaky(99, &c2)).await,
        Err(Rejected::CircuitOpen)
    );
    assert_eq!(
        (c1.load(Ordering::SeqCst), c2.load(Ordering::SeqCst)),
        (3, 3)
    );
    assert_eq!(dyn_breaker.state(), static_breaker.state());
    assert!(format!("{chain:?}").contains("DynPolicy"));
}

#[tokio::test(start_paused = true)]
async fn the_order_of_the_list_is_the_order_of_wrapping_and_an_empty_list_does_nothing() {
    // retry outside a time limit: each attempt gets its own 50 ms, so the third (fast) one answers
    let attempts = Arc::new(AtomicU32::new(0));
    let slow_twice = || {
        let attempts = Arc::clone(&attempts);
        move || {
            let n = attempts.fetch_add(1, Ordering::SeqCst);
            async move {
                if n < 2 {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Ok::<u32, Rejected<String>>(n)
            }
        }
    };
    let limit = || TimeLimiter::new(Duration::from_millis(50)).boxed();
    let retry_outside = DynPolicy::combine([retry(3).boxed(), limit()]);
    assert_eq!(retry_outside.execute(slow_twice()).await, Ok(2));
    // the time limit outside the retry: 50 ms for everything, which the first slow attempt uses up
    attempts.store(0, Ordering::SeqCst);
    let limit_outside = DynPolicy::combine([limit(), retry(3).boxed()]);
    assert_eq!(
        limit_outside.execute(slow_twice()).await,
        Err(Rejected::TimedOut)
    );

    let nothing = DynPolicy::combine([]);
    assert_eq!(
        nothing
            .execute(|| async { Ok::<_, Rejected<String>>("as it is") })
            .await,
        Ok("as it is")
    );
    assert_eq!(
        Identity
            .boxed()
            .execute(|| async { Err::<u8, _>(Rejected::Failed(7u64)) })
            .await,
        Err(Rejected::Failed(7))
    );
    // every kind of refusal comes back out as it went in
    for refusal in [
        Rejected::Full,
        Rejected::RateLimited,
        Rejected::CircuitOpen,
        Rejected::TimedOut,
    ] {
        let r = refusal.clone();
        let out: Result<u8, Rejected<String>> = nothing
            .execute(move || std::future::ready(Err(r.clone())))
            .await;
        assert_eq!(out, Err(refusal));
    }
    // a chain is a policy to put in another chain
    let nested = DynPolicy::combine([retry_outside.clone(), nothing]);
    assert_eq!(
        nested
            .clone()
            .execute(|| async { Ok::<u8, Rejected<String>>(1) })
            .await,
        Ok(1)
    );
}

#[derive(Debug, Clone, PartialEq)]
enum ApiError {
    Unavailable,
    NotFound,
}

#[tokio::test(start_paused = true)]
async fn a_retry_that_looks_at_the_error_gives_up_at_once_on_what_waiting_cannot_fix() {
    let calls = AtomicU32::new(0);
    let failing_with = |e: ApiError| {
        calls.store(0, Ordering::SeqCst);
        let calls = &calls;
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err::<u8, _>(Rejected::Failed(e.clone())))
        }
    };
    let transient = |e: &ApiError| *e == ApiError::Unavailable;
    let r = retry(3);
    let start = tokio::time::Instant::now();
    assert_eq!(
        r.execute_if(transient, failing_with(ApiError::NotFound))
            .await,
        Err(Rejected::Failed(ApiError::NotFound))
    );
    assert_eq!(
        (calls.load(Ordering::SeqCst), start.elapsed()),
        (1, Duration::ZERO)
    );
    assert_eq!(
        r.execute_if(transient, failing_with(ApiError::Unavailable))
            .await,
        Err(Rejected::Failed(ApiError::Unavailable))
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        4,
        "the first call and three retries"
    );
    // a time-out is always worth another try, a refusal from another policy never
    calls.store(0, Ordering::SeqCst);
    let out: Result<u8, Rejected<ApiError>> = r
        .execute_if(transient, || {
            calls.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err(Rejected::TimedOut))
        })
        .await;
    assert_eq!(
        (out, calls.load(Ordering::SeqCst)),
        (Err(Rejected::TimedOut), 4)
    );
    let out: Result<u8, Rejected<ApiError>> = r
        .execute_if(transient, || std::future::ready(Err(Rejected::Full)))
        .await;
    assert_eq!(out, Err(Rejected::Full));
    assert_eq!(
        r.execute_if(transient, || std::future::ready(
            Ok::<u8, Rejected<ApiError>>(5)
        ))
        .await,
        Ok(5)
    );
}

#[tokio::test(start_paused = true)]
async fn a_listener_on_any_policy_hears_how_each_call_ended_and_how_long_it_took() {
    let heard: Arc<Mutex<Vec<(Outcome, Duration)>>> = Arc::default();
    let log = Arc::clone(&heard);
    let policy = TimeLimiter::new(Duration::from_millis(100))
        .then(Bulkhead::new(BulkheadConfig::default()))
        .observed(move |outcome, took| log.lock().unwrap().push((outcome, took)));
    let _ = policy
        .execute(|| async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            Ok::<u8, Rejected<String>>(1)
        })
        .await;
    let _ = policy
        .execute(|| async { Err::<u8, _>(Rejected::Failed("no".to_string())) })
        .await;
    let _ = policy
        .execute(|| async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok::<u8, Rejected<String>>(1)
        })
        .await;
    for refusal in [Rejected::Full, Rejected::RateLimited, Rejected::CircuitOpen] {
        let _: Result<u8, Rejected<String>> = policy
            .execute(move || std::future::ready(Err(refusal.clone())))
            .await;
    }
    let ms = Duration::from_millis;
    assert_eq!(
        *heard.lock().unwrap(),
        [
            (Outcome::Succeeded, ms(30)),
            (Outcome::Failed, ms(0)),
            (Outcome::TimedOut, ms(100)),
            (Outcome::Full, ms(0)),
            (Outcome::RateLimited, ms(0)),
            (Outcome::CircuitOpen, ms(0)),
        ]
    );
    assert!(
        !Outcome::Succeeded.is_refusal()
            && !Outcome::Failed.is_refusal()
            && Outcome::Full.is_refusal()
    );
    assert!(format!("{policy:?}").contains("Observed"));
    // a listener that panics spoils nothing
    let loud = Identity.observed(|_, _| panic!("a bad listener"));
    assert_eq!(
        loud.execute(|| async { Ok::<u8, Rejected<String>>(9) })
            .await,
        Ok(9)
    );
}

#[tokio::test(start_paused = true)]
async fn a_sliding_window_never_lets_more_through_than_its_limit_wherever_the_window_is_laid() {
    let clock = ManualClock::new();
    let config = SlidingWindowRateConfig {
        max_requests: 3,
        window: Duration::from_secs(1),
    };
    let l = SlidingWindowRateLimiter::refusing(config, Arc::new(clock.clone()));
    let call = || l.execute(|| async { Ok::<u8, Rejected<String>>(1) });
    // three at 0, 400 and 800 ms
    for _ in 0..3 {
        assert_eq!(call().await, Ok(1));
        clock.advance_ms(400);
    }
    // 1200 ms: the call of 0 has left, those of 400 and 800 have not: one place
    assert_eq!(l.in_window(), 2);
    assert_eq!(call().await, Ok(1));
    assert_eq!(call().await, Err(Rejected::RateLimited));
    // the next place is when the call of 400 leaves, at 1400
    assert_eq!(l.try_acquire(), Err(Duration::from_millis(200)));
    clock.advance_ms(200);
    assert_eq!(l.try_acquire(), Ok(()));
    l.reset();
    assert_eq!(l.in_window(), 0);
    assert!(format!("{l:?}").contains("max_requests: 3"));
    assert_eq!(SlidingWindowRateConfig::default().max_requests, 100);

    // the waiting kind sleeps until there is a place; nonsense settings are made usable
    struct TokioClock(tokio::time::Instant);
    impl church_resilience::Clock for TokioClock {
        fn now_ms(&self) -> u64 {
            u64::try_from(self.0.elapsed().as_millis()).unwrap_or(u64::MAX)
        }
    }
    let patient = SlidingWindowRateLimiter::waiting(
        SlidingWindowRateConfig {
            max_requests: 0,
            window: Duration::from_millis(100),
        },
        Arc::new(TokioClock(tokio::time::Instant::now())),
    );
    let start = tokio::time::Instant::now();
    for _ in 0..3 {
        assert_eq!(
            patient
                .execute(|| async { Ok::<u8, Rejected<String>>(1) })
                .await,
            Ok(1)
        );
    }
    assert_eq!(
        start.elapsed(),
        Duration::from_millis(200),
        "one per window: 0, 100, 200"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callers_racing_for_a_sliding_window_get_exactly_its_limit() {
    let l = SlidingWindowRateLimiter::refusing(
        SlidingWindowRateConfig {
            max_requests: 25,
            window: Duration::from_secs(600),
        },
        Arc::new(ManualClock::new()),
    );
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let l = l.clone();
            tokio::spawn(async move { (0..20).filter(|_| l.try_acquire().is_ok()).count() })
        })
        .collect();
    let mut granted = 0;
    for t in tasks {
        granted += t.await.unwrap();
    }
    assert_eq!((granted, l.in_window()), (25, 25));
}
