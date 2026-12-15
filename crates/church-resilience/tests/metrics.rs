//! Metrics through a trait: what `metered` records for each way a call can end, what the `report_*` functions write, and a recorder that keeps it for a test.
#![cfg(feature = "tokio")]

use church_resilience::{
    Bulkhead, BulkheadConfig, Cache, CacheConfig, CircuitBreaker, CircuitBreakerConfig,
    ManualClock, Metrics, Policy, PolicyExt, RateLimiter, RateLimiterConfig, RecordingMetrics,
    Rejected, TimeLimiter, report_bulkhead, report_cache, report_circuit_breaker,
    report_rate_limiter, report_time_limiter, system_clock,
};
use std::sync::Arc;
use std::time::Duration;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[tokio::test(start_paused = true)]
async fn every_call_is_counted_by_how_it_ended_and_timed_under_the_policys_name() {
    let metrics = Arc::new(RecordingMetrics::new());
    let limiter = TimeLimiter::new(ms(100)).metered("search", metrics.clone());
    let ok: Result<u32, Rejected<String>> = limiter
        .execute(|| async {
            tokio::time::sleep(ms(30)).await;
            Ok(1)
        })
        .await;
    assert_eq!(ok, Ok(1));
    let failed: Result<u32, Rejected<String>> = limiter
        .execute(|| async { Err(Rejected::Failed("no".to_string())) })
        .await;
    assert!(failed.is_err());
    let slow: Result<u32, Rejected<String>> = limiter
        .execute(|| async {
            tokio::time::sleep(ms(10_000)).await;
            Ok(2)
        })
        .await;
    assert_eq!(slow, Err(Rejected::TimedOut));
    let calls = |outcome| {
        metrics.counter_value(
            "church_calls_total",
            &[("policy", "search"), ("outcome", outcome)],
        )
    };
    assert_eq!(
        (
            calls("succeeded"),
            calls("failed"),
            calls("timed_out"),
            calls("full")
        ),
        (1, 1, 1, 0)
    );
    // the labels may be given in any order, and a policy of another name is another series
    assert_eq!(
        metrics.counter_value(
            "church_calls_total",
            &[("outcome", "succeeded"), ("policy", "search")]
        ),
        1
    );
    assert_eq!(
        metrics.counter_value(
            "church_calls_total",
            &[("policy", "other"), ("outcome", "succeeded")]
        ),
        0
    );
    // timings: the successful call took 30 ms, the timed-out one the whole 100
    assert_eq!(
        metrics.timings(
            "church_call_duration",
            &[("policy", "search"), ("outcome", "succeeded")]
        ),
        [ms(30)]
    );
    assert_eq!(
        metrics.timings(
            "church_call_duration",
            &[("policy", "search"), ("outcome", "timed_out")]
        ),
        [ms(100)]
    );
}

#[tokio::test(start_paused = true)]
async fn a_refusal_by_a_policy_has_its_own_outcome_label() {
    let metrics = Arc::new(RecordingMetrics::new());
    let breaker = CircuitBreaker::new(
        CircuitBreakerConfig {
            failure_threshold: 1,
            ..CircuitBreakerConfig::default()
        },
        system_clock(),
    );
    breaker.trip();
    let guarded_breaker = breaker.metered("db", metrics.clone());
    let r: Result<u32, Rejected<String>> = guarded_breaker.execute(|| async { Ok(1) }).await;
    assert_eq!(r, Err(Rejected::CircuitOpen));
    assert_eq!(
        metrics.counter_value(
            "church_calls_total",
            &[("policy", "db"), ("outcome", "circuit_open")]
        ),
        1
    );
    for (outcome, word) in [
        (church_resilience::Outcome::Succeeded, "succeeded"),
        (church_resilience::Outcome::Failed, "failed"),
        (church_resilience::Outcome::Full, "full"),
        (church_resilience::Outcome::RateLimited, "rate_limited"),
        (church_resilience::Outcome::CircuitOpen, "circuit_open"),
        (church_resilience::Outcome::TimedOut, "timed_out"),
    ] {
        assert_eq!(outcome.as_str(), word);
    }
}

#[tokio::test(start_paused = true)]
async fn the_statistics_of_each_pattern_are_written_as_gauges_when_asked() {
    let m = RecordingMetrics::new();
    let bulkhead = Bulkhead::new(BulkheadConfig {
        max_concurrent: 3,
        max_waiting: 0,
        ..BulkheadConfig::default()
    });
    let _: Result<u32, Rejected<String>> = bulkhead.execute(|| async { Ok(1) }).await;
    let _: Result<u32, Rejected<String>> = bulkhead
        .execute(|| async { Err(Rejected::Failed("x".into())) })
        .await;
    report_bulkhead(&m, "pool", &bulkhead);
    let b = [("bulkhead", "pool")];
    assert_eq!(m.gauge_value("church_bulkhead_calls_total", &b), Some(2.0));
    assert_eq!(
        m.gauge_value("church_bulkhead_succeeded_total", &b),
        Some(1.0)
    );
    assert_eq!(m.gauge_value("church_bulkhead_failed_total", &b), Some(1.0));
    assert_eq!(
        m.gauge_value("church_bulkhead_rejected_total", &b),
        Some(0.0)
    );
    assert_eq!(m.gauge_value("church_bulkhead_available", &b), Some(3.0));
    // a breaker: closed is 0, open 2
    let breaker = CircuitBreaker::new(CircuitBreakerConfig::default(), system_clock());
    let k = [("breaker", "payments")];
    report_circuit_breaker(&m, "payments", &breaker);
    assert_eq!(m.gauge_value("church_circuit_breaker_state", &k), Some(0.0));
    breaker.trip();
    report_circuit_breaker(&m, "payments", &breaker);
    assert_eq!(
        m.gauge_value("church_circuit_breaker_state", &k),
        Some(2.0),
        "the gauge is set again, not added to"
    );
    // limiters
    let rate = RateLimiter::refusing(
        RateLimiterConfig {
            per_second: 100.0,
            burst: 5,
        },
        system_clock(),
    );
    let _ = rate
        .execute(|| async { Ok::<_, Rejected<String>>(1) })
        .await;
    report_rate_limiter(&m, "api", &rate);
    let l = [("limiter", "api")];
    assert_eq!(
        m.gauge_value("church_rate_limiter_requests_total", &l),
        Some(1.0)
    );
    assert_eq!(
        m.gauge_value("church_rate_limiter_accepted_total", &l),
        Some(1.0)
    );
    assert!(
        m.gauge_value("church_rate_limiter_tokens", &l)
            .expect("tokens")
            <= 5.0
    );
    let time = TimeLimiter::new(ms(10));
    let _: Result<u32, Rejected<String>> = time.execute(|| async { Ok(1) }).await;
    report_time_limiter(&m, "t", &time);
    assert_eq!(
        m.gauge_value("church_time_limiter_succeeded_total", &[("limiter", "t")]),
        Some(1.0)
    );
    assert_eq!(
        m.gauge_value("church_bulkhead_calls_total", &[("bulkhead", "nobody")]),
        None
    );
}

#[tokio::test]
async fn a_cache_reports_its_hits_misses_and_size_and_a_half_open_breaker_is_one() {
    let m = RecordingMetrics::new();
    let cache: Cache<u32, &str> = Cache::new(
        CacheConfig {
            max_size: 2,
            ..CacheConfig::default()
        },
        system_clock(),
    );
    cache.put(1, "one");
    cache.put(2, "two");
    cache.put(3, "three");
    assert_eq!(cache.get(&3), Some("three"));
    assert_eq!(cache.get(&9), None);
    report_cache(&m, "names", &cache);
    let c = [("cache", "names")];
    assert_eq!(m.gauge_value("church_cache_hits_total", &c), Some(1.0));
    assert_eq!(m.gauge_value("church_cache_misses_total", &c), Some(1.0));
    assert_eq!(m.gauge_value("church_cache_evictions_total", &c), Some(1.0));
    assert_eq!(m.gauge_value("church_cache_size", &c), Some(2.0));
    assert_eq!(m.gauge_value("church_cache_hit_rate", &c), Some(0.5));

    // a breaker on trial is 1, between closed and open
    let clock = ManualClock::new();
    let breaker = CircuitBreaker::new(
        CircuitBreakerConfig {
            failure_threshold: 1,
            reset_timeout: ms(100),
            half_open_success_threshold: 2,
            half_open_max_calls: 3,
        },
        Arc::new(clock.clone()),
    );
    let _: Result<u32, Rejected<String>> = breaker
        .execute(|| async { Err(Rejected::Failed("x".into())) })
        .await;
    clock.advance_ms(100);
    let _: Result<u32, Rejected<String>> = breaker.execute(|| async { Ok(1) }).await;
    report_circuit_breaker(&m, "trial", &breaker);
    assert_eq!(
        m.gauge_value("church_circuit_breaker_state", &[("breaker", "trial")]),
        Some(1.0)
    );
}

#[test]
fn the_recorder_adds_counters_replaces_gauges_and_keeps_every_timing_in_order() {
    let m = RecordingMetrics::new();
    m.counter("c", &[("a", "1")], 2);
    m.counter("c", &[("a", "1")], 3);
    m.counter("c", &[("a", "2")], 7);
    assert_eq!(
        (
            m.counter_value("c", &[("a", "1")]),
            m.counter_value("c", &[("a", "2")]),
            m.counter_value("c", &[])
        ),
        (5, 7, 0)
    );
    m.counter("big", &[], u64::MAX);
    m.counter("big", &[], 1);
    assert_eq!(m.counter_value("big", &[]), u64::MAX, "saturates");
    m.gauge("g", &[], 1.5);
    m.gauge("g", &[], 2.5);
    assert_eq!(m.gauge_value("g", &[]), Some(2.5));
    m.timing("t", &[], ms(1));
    m.timing("t", &[], ms(2));
    assert_eq!(m.timings("t", &[]), [ms(1), ms(2)]);
    assert!(m.timings("none", &[]).is_empty());
    assert!(format!("{m:?}").contains("RecordingMetrics"));
}
