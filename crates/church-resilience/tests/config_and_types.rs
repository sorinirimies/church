//! Defaults, config sanitizing, the `Rejected` type, clocks, `Debug`, and cancellation of a waiting call: the parts of the API the pattern tests do not reach.
#![cfg(feature = "tokio")]

use church_resilience::{
    AdaptiveLimiter, AdaptiveLimiterConfig, Bulkhead, BulkheadConfig, CircuitBreaker,
    CircuitBreakerConfig, Clock, HedgeConfig, ManualClock, Policy, RateLimiter, RateLimiterConfig,
    Rejected, Retry, RetryBudget, RetryBudgetConfig, RetryConfig, SystemClock, system_clock,
};
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

type Out<T> = Result<T, Rejected<String>>;

#[test]
fn the_system_clock_moves_forward_and_a_manual_clock_moves_only_when_told() {
    let c = SystemClock::new();
    let a = c.now_ms();
    std::thread::sleep(Duration::from_millis(15));
    assert!(c.now_ms() >= a + 10, "real time passes");
    assert!(
        system_clock().now_ms() < 5_000,
        "a fresh clock starts near zero"
    );
    assert!(SystemClock::default().now_ms() < 5_000);
    let m = ManualClock::new();
    let shared = m.clone();
    assert_eq!(m.now_ms(), 0);
    m.advance_ms(40);
    shared.set_ms(1_000);
    assert_eq!(m.now_ms(), 1_000, "clones share one time");
}

#[test]
fn a_rejection_says_what_happened_and_only_a_failure_carries_the_operations_error() {
    let cases: [(Rejected<std::io::Error>, &str); 4] = [
        (Rejected::Full, "full"),
        (Rejected::RateLimited, "rate limited"),
        (Rejected::CircuitOpen, "circuit is open"),
        (Rejected::TimedOut, "timed out"),
    ];
    for (r, text) in cases {
        assert!(r.to_string().contains(text), "{r}");
        assert!(r.source().is_none(), "a policy's own refusal has no cause");
        assert!(r.into_failed().is_none());
    }
    let failed: Rejected<std::io::Error> = Rejected::Failed(std::io::Error::other("disk gone"));
    assert_eq!(failed.to_string(), "disk gone");
    assert!(
        failed.source().is_some(),
        "the operation's error is the cause"
    );
    assert_eq!(
        failed.into_failed().map(|e| e.to_string()),
        Some("disk gone".to_string())
    );
}

#[test]
fn defaults_are_the_documented_numbers() {
    let b = BulkheadConfig::default();
    assert_eq!(
        (b.max_concurrent, b.max_waiting, b.max_wait),
        (10, 10, None)
    );
    let c = CircuitBreakerConfig::default();
    assert_eq!(
        (
            c.failure_threshold,
            c.half_open_success_threshold,
            c.half_open_max_calls
        ),
        (5, 2, 3)
    );
    assert_eq!(c.reset_timeout, Duration::from_secs(30));
    let a = AdaptiveLimiterConfig::default();
    assert_eq!(
        (a.initial_limit, a.min_limit, a.max_limit, a.increase_step),
        (20, 1, 200, 1)
    );
    assert!((a.decrease_factor - 0.5).abs() < 1e-9 && a.latency_threshold.is_none());
    let r = RateLimiterConfig::default();
    assert_eq!((r.burst, r.per_second as u32), (10, 10));
    let t = RetryConfig::default();
    assert_eq!(
        (t.retries, t.base, t.max_delay),
        (3, Duration::from_millis(200), Duration::from_secs(30))
    );
    let g = RetryBudgetConfig::default();
    assert!((g.max_tokens - 10.0).abs() < 1e-9 && (g.token_ratio - 0.1).abs() < 1e-9);
    let h = HedgeConfig::default();
    assert_eq!((h.delay, h.max_hedges), (Duration::from_millis(100), 1));
}

#[tokio::test]
async fn nonsense_settings_are_made_safe_instead_of_breaking_the_pattern() {
    // a breaker that opens on 0 failures or never leaves half open would be useless: every number is at least 1
    let s = CircuitBreakerConfig {
        failure_threshold: 0,
        reset_timeout: Duration::ZERO,
        half_open_success_threshold: 0,
        half_open_max_calls: 0,
    }
    .sanitized();
    assert_eq!(
        (
            s.failure_threshold,
            s.half_open_success_threshold,
            s.half_open_max_calls
        ),
        (1, 1, 1)
    );
    assert!(s.reset_timeout >= Duration::from_millis(1));
    // an adaptive limiter whose bounds are backwards or whose factor is NaN still has a usable range
    let l = AdaptiveLimiter::new(
        AdaptiveLimiterConfig {
            initial_limit: 500,
            min_limit: 0,
            max_limit: 0,
            increase_step: 1,
            decrease_factor: f64::NAN,
            latency_threshold: None,
        },
        Arc::new(ManualClock::new()),
    );
    assert_eq!(
        l.statistics().limit,
        1,
        "min and max became 1; the start is clamped into them"
    );
    let _: Out<u32> = l
        .execute(|| async { Err(Rejected::Failed("x".into())) })
        .await;
    assert_eq!(l.statistics().limit, 1, "never below the minimum");
    // a rate limiter with a rate of zero, NaN or a burst of zero still lets one call through
    for per_second in [0.0, f64::NAN, -3.0] {
        let rl = RateLimiter::refusing(
            RateLimiterConfig {
                per_second,
                burst: 0,
            },
            Arc::new(ManualClock::new()),
        );
        assert!(rl.try_acquire(), "burst 0 became 1");
        assert!(!rl.try_acquire());
    }
    // a retry budget with silly numbers falls back to usable ones
    let b = RetryBudget::new(RetryBudgetConfig {
        max_tokens: f64::NAN,
        token_ratio: -1.0,
    });
    assert!((b.available() - 1.0).abs() < 1e-9);
    assert!(b.try_withdraw());
    assert!(!b.try_withdraw());
    b.record_success();
    assert!(
        (b.available() - 0.1).abs() < 1e-9,
        "the default ratio was used"
    );
}

#[tokio::test]
async fn a_retry_never_waits_longer_than_its_maximum_delay() {
    let cfg = RetryConfig {
        retries: 6,
        base: Duration::from_millis(50),
        factor: 10.0,
        max_delay: Duration::from_millis(60),
        jitter: 0.0,
    };
    let started = std::time::Instant::now();
    let r: Out<u32> = Retry::new(cfg)
        .execute(|| async { Err(Rejected::Failed("no".into())) })
        .await;
    assert!(r.is_err());
    // six retries at the cap of 60 ms would be 360 ms; uncapped (50 ms x 10^n) it would be minutes
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_call_cancelled_while_waiting_in_the_bulkhead_gives_its_place_in_line_back() {
    let b = Bulkhead::new(BulkheadConfig {
        max_concurrent: 1,
        max_waiting: 1,
        max_wait: None,
    });
    let gate = Arc::new(Notify::new());
    let (b1, g1) = (b.clone(), Arc::clone(&gate));
    let holder = tokio::spawn(async move {
        b1.execute(move || {
            let g = Arc::clone(&g1);
            async move {
                g.notified().await;
                Ok::<(), Rejected<String>>(())
            }
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let b2 = b.clone();
    let waiter = tokio::spawn(async move {
        b2.execute(|| async { Ok::<(), Rejected<String>>(()) })
            .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    // one running, one waiting: the line is full
    let full: Out<()> = b.execute(|| async { Ok(()) }).await;
    assert_eq!(full, Err(Rejected::Full));
    waiter.abort();
    let _ = waiter.await;
    // the cancelled waiter left the line, so there is room for another
    let (b3, g3) = (b.clone(), Arc::clone(&gate));
    let next = tokio::spawn(async move {
        b3.execute(move || {
            let g = Arc::clone(&g3);
            async move {
                g.notified().await;
                Ok::<(), Rejected<String>>(())
            }
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        !next.is_finished(),
        "it is waiting in the place the cancelled call gave up, not refused"
    );
    gate.notify_waiters();
    tokio::time::sleep(Duration::from_millis(20)).await;
    gate.notify_waiters();
    holder.await.expect("holder").expect("ok");
    next.await.expect("next").expect("ok");
}

#[test]
fn debug_output_names_the_pattern_and_does_not_need_the_operations_types() {
    let clock = Arc::new(ManualClock::new());
    let cases = [
        format!(
            "{:?}",
            CircuitBreaker::new(CircuitBreakerConfig::default(), clock.clone())
        ),
        format!(
            "{:?}",
            RateLimiter::waiting(RateLimiterConfig::default(), clock.clone())
        ),
        format!(
            "{:?}",
            AdaptiveLimiter::new(AdaptiveLimiterConfig::default(), clock)
        ),
        format!("{:?}", Retry::new(RetryConfig::default())),
        format!("{:?}", Bulkhead::new(BulkheadConfig::default())),
    ];
    for (text, name) in cases.iter().zip([
        "CircuitBreaker",
        "RateLimiter",
        "AdaptiveLimiter",
        "Retry",
        "Bulkhead",
    ]) {
        assert!(text.contains(name), "{text}");
    }
}
