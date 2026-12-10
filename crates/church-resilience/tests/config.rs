//! TOML configuration: parsing, defaults, durations, unknown keys, and building the patterns by name.
#![cfg(all(feature = "tokio", feature = "config"))]

use church_resilience::{
    AdaptiveLimiterSettings, BulkheadSettings, CircuitBreakerSettings, CircuitState, ConfigError,
    HedgeSettings, Policy, PolicyExt, RateLimiterSettings, Rejected, ResilienceConfig,
    RetrySettings, SlidingWindowSettings, TimeLimiterSettings,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

const FULL: &str = r#"
[circuit_breakers.payments]
failure_threshold = 2
reset_timeout = "10s"
half_open_success_threshold = 1
half_open_max_calls = 4

[bulkheads.db]
max_concurrent = 1
max_waiting = 0
max_wait = "500ms"

[rate_limiters.api]
per_second = 50
burst = 2

[time_limiters.search]
timeout = "1.5s"
"#;

#[test]
fn a_full_file_is_read_into_settings() {
    let c = ResilienceConfig::from_toml(FULL).unwrap();
    assert_eq!(
        c.circuit_breakers["payments"],
        CircuitBreakerSettings {
            failure_threshold: 2,
            reset_timeout: Duration::from_secs(10),
            half_open_success_threshold: 1,
            half_open_max_calls: 4
        }
    );
    assert_eq!(
        c.bulkheads["db"],
        BulkheadSettings {
            max_concurrent: 1,
            max_waiting: 0,
            max_wait: Some(Duration::from_millis(500))
        }
    );
    assert_eq!(
        c.rate_limiters["api"],
        RateLimiterSettings {
            per_second: 50.0,
            burst: 2,
            wait: false
        }
    );
    assert_eq!(
        c.time_limiters["search"].timeout,
        Duration::from_millis(1500)
    );
    assert_eq!(
        c.circuit_breakers["payments"].to_config().failure_threshold,
        2
    );
    assert_eq!(
        c.bulkheads["db"].to_config().max_wait,
        Some(Duration::from_millis(500))
    );
    assert_eq!(c.rate_limiters["api"].to_config().burst, 2);
}

#[test]
fn every_key_is_optional_and_an_empty_file_is_an_empty_configuration() {
    let c = ResilienceConfig::from_toml(
        "[circuit_breakers.a]\n[bulkheads.b]\n[rate_limiters.c]\n[time_limiters.d]\n",
    )
    .unwrap();
    assert_eq!(c.circuit_breakers["a"], CircuitBreakerSettings::default());
    assert_eq!(c.bulkheads["b"], BulkheadSettings::default());
    assert_eq!(c.rate_limiters["c"], RateLimiterSettings::default());
    assert_eq!(c.time_limiters["d"], TimeLimiterSettings::default());
    assert_eq!(
        ResilienceConfig::from_toml("").unwrap(),
        ResilienceConfig::default()
    );
}

#[test]
fn durations_take_ms_s_m_h_and_anything_else_is_an_error_that_says_so() {
    let d = |t: &str| {
        ResilienceConfig::from_toml(&format!("[time_limiters.x]\ntimeout = \"{t}\""))
            .map(|c| c.time_limiters["x"].timeout)
    };
    assert_eq!(d("250ms"), Ok(Duration::from_millis(250)));
    assert_eq!(d("2s"), Ok(Duration::from_secs(2)));
    assert_eq!(d("2m"), Ok(Duration::from_secs(120)));
    assert_eq!(d("1h"), Ok(Duration::from_secs(3600)));
    assert_eq!(d(" 3 s "), Ok(Duration::from_secs(3)));
    for bad in ["10", "fast", "5 parsecs", "-1s", "s", ""] {
        let e = d(bad).unwrap_err();
        assert!(
            matches!(&e, ConfigError::Parse(m) if m.contains("duration") || m.contains("unit") || m.contains("length")),
            "{bad:?}: {e}"
        );
    }
}

#[test]
fn a_misspelt_key_a_wrong_type_and_broken_toml_are_refused_with_a_message() {
    for bad in [
        "[bulkheads.x]\nmax_concurent = 3",
        "[bulkheads.x]\nmax_concurrent = \"many\"",
        "[bulkhead.x]\nmax_concurrent = 3",
        "not toml [",
    ] {
        let e = ResilienceConfig::from_toml(bad).unwrap_err();
        assert!(matches!(e, ConfigError::Parse(_)), "{bad:?}");
        assert!(
            e.to_string()
                .starts_with("invalid resilience configuration")
        );
    }
}

#[tokio::test]
async fn built_instances_are_looked_up_by_name_and_behave_as_configured() {
    let inst = ResilienceConfig::from_toml(FULL).unwrap().build();
    assert_eq!(inst.circuit_breaker_names(), ["payments"]);
    assert_eq!(
        (
            inst.bulkhead_names(),
            inst.rate_limiter_names(),
            inst.time_limiter_names()
        ),
        (vec!["db"], vec!["api"], vec!["search"])
    );

    let cb = inst.circuit_breaker("payments").unwrap();
    for _ in 0..2 {
        let _ = cb
            .execute(|| async { Err::<u8, _>(Rejected::Failed("x")) })
            .await;
    }
    assert_eq!(
        cb.state(),
        CircuitState::Open,
        "the configured threshold of 2"
    );

    let rl = inst.rate_limiter("api").unwrap();
    assert!(
        rl.try_acquire() && rl.try_acquire() && !rl.try_acquire(),
        "the configured burst of 2"
    );

    let bh = inst.bulkhead("db").unwrap();
    assert_eq!(bh.statistics().available, 1);

    let tl = inst.time_limiter("search").unwrap();
    let slow = tl.execute(|| async {
        tokio::time::sleep(Duration::from_secs(10)).await;
        Ok::<_, Rejected<()>>(())
    });
    tokio::time::pause();
    assert_eq!(slow.await, Err(Rejected::TimedOut));

    for (kind, e) in [
        ("circuit breaker", inst.circuit_breaker("nope").unwrap_err()),
        ("bulkhead", inst.bulkhead("nope").unwrap_err()),
        ("rate limiter", inst.rate_limiter("nope").unwrap_err()),
        ("time limiter", inst.time_limiter("nope").unwrap_err()),
    ] {
        assert_eq!(
            e,
            ConfigError::Unknown {
                kind,
                name: "nope".into()
            }
        );
        assert!(e.to_string().contains(kind) && e.to_string().contains("nope"));
    }
    let _ = inst.clone();
}

const REST: &str = r#"
[rate_limiters.patient]
per_second = 10
burst = 1
wait = true

[sliding_window_circuit_breakers.search]
window_size = 4
minimum_calls = 2
failure_rate_threshold = 0.5
reset_timeout = "1m"
half_open_success_threshold = 1
half_open_max_calls = 2

[adaptive_limiters.db]
initial_limit = 4
min_limit = 2
max_limit = 8
increase_step = 2
decrease_factor = 0.5
latency_threshold = "250ms"

[retries.payments]
retries = 2
base = "100ms"
factor = 3
max_delay = "1s"
jitter = 0

[hedges.search]
delay = "80ms"
max_hedges = 2
"#;

#[test]
fn the_other_patterns_are_read_into_settings_and_fall_back_to_their_defaults() {
    let c = ResilienceConfig::from_toml(REST).unwrap();
    assert!(c.rate_limiters["patient"].wait);
    assert_eq!(
        c.sliding_window_circuit_breakers["search"],
        SlidingWindowSettings {
            window_size: 4,
            minimum_calls: 2,
            failure_rate_threshold: 0.5,
            reset_timeout: Duration::from_secs(60),
            half_open_success_threshold: 1,
            half_open_max_calls: 2
        }
    );
    assert_eq!(
        c.adaptive_limiters["db"],
        AdaptiveLimiterSettings {
            initial_limit: 4,
            min_limit: 2,
            max_limit: 8,
            increase_step: 2,
            decrease_factor: 0.5,
            latency_threshold: Some(Duration::from_millis(250))
        }
    );
    assert_eq!(
        c.retries["payments"],
        RetrySettings {
            retries: 2,
            base: Duration::from_millis(100),
            factor: 3.0,
            max_delay: Duration::from_secs(1),
            jitter: 0.0
        }
    );
    assert_eq!(
        c.hedges["search"],
        HedgeSettings {
            delay: Duration::from_millis(80),
            max_hedges: 2
        }
    );

    let d = ResilienceConfig::from_toml(
        "[sliding_window_circuit_breakers.a]\n[adaptive_limiters.b]\n[retries.c]\n[hedges.d]\n",
    )
    .unwrap();
    assert_eq!(
        d.sliding_window_circuit_breakers["a"].to_config(),
        church_resilience::SlidingWindowConfig::default()
    );
    assert_eq!(
        d.adaptive_limiters["b"].to_config(),
        church_resilience::AdaptiveLimiterConfig::default()
    );
    assert_eq!(
        d.retries["c"].to_config(),
        church_resilience::RetryConfig::default()
    );
    assert_eq!(
        d.hedges["d"].to_config(),
        church_resilience::HedgeConfig::default()
    );
    assert_eq!(
        (
            SlidingWindowSettings::default(),
            AdaptiveLimiterSettings::default(),
            RetrySettings::default(),
            HedgeSettings::default()
        ),
        (
            d.sliding_window_circuit_breakers["a"],
            d.adaptive_limiters["b"],
            d.retries["c"],
            d.hedges["d"]
        )
    );
}

#[tokio::test(start_paused = true)]
async fn the_other_patterns_are_built_and_behave_as_configured() {
    let inst = ResilienceConfig::from_toml(REST).unwrap().build();
    assert_eq!(
        (
            inst.sliding_window_circuit_breaker_names(),
            inst.adaptive_limiter_names(),
            inst.retry_names(),
            inst.hedge_names()
        ),
        (vec!["search"], vec!["db"], vec!["payments"], vec!["search"])
    );

    // half of a window of two failed: open
    let sw = inst.sliding_window_circuit_breaker("search").unwrap();
    let _ = sw.execute(|| async { Ok::<u8, Rejected<&str>>(1) }).await;
    let _ = sw
        .execute(|| async { Err::<u8, _>(Rejected::Failed("x")) })
        .await;
    assert_eq!(sw.state(), CircuitState::Open);

    // 4, plus the step of 2, then halved
    let al = inst.adaptive_limiter("db").unwrap();
    let _ = al.execute(|| async { Ok::<u8, Rejected<&str>>(1) }).await;
    assert_eq!(al.statistics().limit, 6);
    let _ = al
        .execute(|| async { Err::<u8, _>(Rejected::Failed("x")) })
        .await;
    assert_eq!(al.statistics().limit, 3);

    // two retries, after 100 ms and 300 ms
    let calls = Arc::new(AtomicU32::new(0));
    let start = tokio::time::Instant::now();
    let counted = Arc::clone(&calls);
    let r = inst
        .retry("payments")
        .unwrap()
        .execute(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            async { Err::<u8, _>(Rejected::Failed("down")) }
        })
        .await;
    assert_eq!(r, Err(Rejected::Failed("down")));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(start.elapsed(), Duration::from_millis(400));

    // the first attempt hangs; the hedge starts after 80 ms and answers
    let calls = Arc::new(AtomicU32::new(0));
    let start = tokio::time::Instant::now();
    let counted = Arc::clone(&calls);
    let r = inst
        .hedge("search")
        .unwrap()
        .execute(move || {
            let n = counted.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    std::future::pending::<()>().await;
                }
                Ok::<u32, Rejected<&str>>(n)
            }
        })
        .await;
    assert_eq!((r, start.elapsed()), (Ok(1), Duration::from_millis(80)));

    // a waiting limiter sleeps for its token instead of refusing: 1 at once, then one per 100 ms
    let rl = inst.rate_limiter("patient").unwrap();
    let start = std::time::Instant::now();
    tokio::time::resume();
    for _ in 0..2 {
        let r = rl.execute(|| async { Ok::<u8, Rejected<&str>>(1) }).await;
        assert_eq!(r, Ok(1));
    }
    assert!(start.elapsed() >= Duration::from_millis(90));

    // and they compose like any others
    let chain = inst
        .retry("payments")
        .unwrap()
        .clone()
        .then(inst.hedge("search").unwrap().to_owned());
    let r = chain
        .execute(|| async { Ok::<u8, Rejected<&str>>(7) })
        .await;
    assert_eq!(r, Ok(7));

    for (kind, e) in [
        (
            "sliding-window circuit breaker",
            inst.sliding_window_circuit_breaker("nope").unwrap_err(),
        ),
        (
            "adaptive limiter",
            inst.adaptive_limiter("nope").unwrap_err(),
        ),
        ("retry", inst.retry("nope").unwrap_err()),
        ("hedge", inst.hedge("nope").unwrap_err()),
    ] {
        assert_eq!(
            e,
            ConfigError::Unknown {
                kind,
                name: "nope".into()
            }
        );
    }
}

#[test]
fn a_configuration_is_read_from_a_file_and_a_missing_file_says_which() {
    let dir = std::env::temp_dir().join(format!("church-config-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("resilience.toml");
    std::fs::write(&path, FULL).unwrap();
    assert_eq!(
        ResilienceConfig::from_file(&path),
        ResilienceConfig::from_toml(FULL)
    );
    std::fs::remove_dir_all(&dir).unwrap();
    let e = ResilienceConfig::from_file(&path).unwrap_err();
    assert!(
        matches!(&e, ConfigError::Parse(m) if m.contains("cannot read") && m.contains("resilience.toml")),
        "{e}"
    );
}
