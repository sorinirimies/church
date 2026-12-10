//! Chaos: failure rate, latency, jitter, seeding, and use inside a retry and a breaker.
#![cfg(feature = "tokio")]

use church_resilience::{
    Chaos, ChaosConfig, ChaosError, CircuitBreaker, CircuitBreakerConfig, CircuitState,
    ManualClock, Policy, Rejected,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

fn cfg(rate: f64) -> ChaosConfig {
    ChaosConfig {
        failure_rate: rate,
        ..ChaosConfig::default()
    }
}

#[tokio::test]
async fn a_zero_rate_never_fails_and_a_rate_of_one_always_fails_without_running_the_operation() {
    let never = Chaos::with_default_error(cfg(0.0));
    let ran = AtomicU32::new(0);
    for _ in 0..200 {
        let r = never
            .run(|| async {
                ran.fetch_add(1, Ordering::SeqCst);
                Ok::<_, ChaosError>(1)
            })
            .await;
        assert_eq!(r, Ok(1));
    }
    assert_eq!(ran.load(Ordering::SeqCst), 200);
    let always = Chaos::with_default_error(cfg(1.0));
    for _ in 0..200 {
        let r = always
            .run(|| async {
                ran.fetch_add(1, Ordering::SeqCst);
                Ok::<_, ChaosError>(1)
            })
            .await;
        assert_eq!(r, Err(ChaosError));
    }
    assert_eq!(
        ran.load(Ordering::SeqCst),
        200,
        "a simulated failure does not run the operation"
    );
    assert!(ChaosError.to_string().contains("simulated"));
}

#[tokio::test]
async fn a_rate_out_of_range_or_not_a_number_is_made_sensible() {
    assert!(
        Chaos::with_default_error(cfg(7.0))
            .run(|| async { Ok::<_, ChaosError>(()) })
            .await
            .is_err(),
        "clamped to 1"
    );
    assert!(
        Chaos::with_default_error(cfg(-3.0))
            .run(|| async { Ok::<_, ChaosError>(()) })
            .await
            .is_ok(),
        "clamped to 0"
    );
    assert!(
        Chaos::with_default_error(cfg(f64::NAN))
            .run(|| async { Ok::<_, ChaosError>(()) })
            .await
            .is_ok(),
        "NaN is 0"
    );
}

#[tokio::test]
async fn the_same_seed_fails_the_same_calls_and_the_rate_is_roughly_right() {
    async fn pattern(seed: u64) -> Vec<bool> {
        let c = Chaos::seeded(cfg(0.3), seed, || "boom");
        let mut v = Vec::new();
        for _ in 0..1000 {
            v.push(c.run(|| async { Ok::<_, &str>(()) }).await.is_err());
        }
        v
    }
    let a = pattern(42).await;
    assert_eq!(a, pattern(42).await, "deterministic");
    assert_ne!(a, pattern(43).await, "another seed, another pattern");
    let failed = a.iter().filter(|f| **f).count();
    assert!(
        (230..370).contains(&failed),
        "about 30% of 1000, got {failed}"
    );
    let entropy = Chaos::new(cfg(0.5), || 0u8);
    assert!(format!("{entropy:?}").contains("Chaos"));
    let copy = entropy.clone();
    assert!(format!("{entropy:?}{copy:?}").contains("Chaos"));
}

#[tokio::test(start_paused = true)]
async fn latency_and_jitter_delay_the_call_by_at_least_the_latency_and_at_most_latency_plus_jitter()
{
    let c = Chaos::seeded(
        ChaosConfig {
            failure_rate: 0.0,
            latency: Duration::from_millis(100),
            latency_jitter: Duration::from_millis(50),
        },
        7,
        || (),
    );
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..20 {
        let t = tokio::time::Instant::now();
        c.run(|| async { Ok::<_, ()>(()) }).await.unwrap();
        let d = t.elapsed();
        assert!(
            d >= Duration::from_millis(100) && d <= Duration::from_millis(150),
            "{d:?}"
        );
        seen.insert(d.as_millis());
    }
    assert!(seen.len() > 5, "jitter varies: {seen:?}");
    // latency alone is exact; jitter alone works too
    let fixed = Chaos::with_default_error(ChaosConfig {
        failure_rate: 0.0,
        latency: Duration::from_millis(30),
        latency_jitter: Duration::ZERO,
    });
    let t = tokio::time::Instant::now();
    fixed
        .run(|| async { Ok::<_, ChaosError>(()) })
        .await
        .unwrap();
    assert_eq!(t.elapsed(), Duration::from_millis(30));
    let only = Chaos::seeded(
        ChaosConfig {
            failure_rate: 0.0,
            latency: Duration::ZERO,
            latency_jitter: Duration::from_millis(10),
        },
        1,
        || (),
    );
    let t = tokio::time::Instant::now();
    only.run(|| async { Ok::<_, ()>(()) }).await.unwrap();
    assert!(t.elapsed() <= Duration::from_millis(10));
}

#[tokio::test]
async fn chaos_inside_a_breaker_trips_it() {
    let clock = ManualClock::new();
    let breaker = CircuitBreaker::new(
        CircuitBreakerConfig {
            failure_threshold: 3,
            ..CircuitBreakerConfig::default()
        },
        Arc::new(clock),
    );
    let chaos = Chaos::seeded(cfg(1.0), 1, || "injected");
    for _ in 0..3 {
        let r = breaker
            .execute(|| async {
                chaos
                    .run(|| async { Ok::<u8, &str>(1) })
                    .await
                    .map_err(Rejected::Failed)
            })
            .await;
        assert_eq!(r, Err(Rejected::Failed("injected")));
    }
    assert_eq!(
        breaker.state(),
        CircuitState::Open,
        "three injected failures opened it"
    );
}
