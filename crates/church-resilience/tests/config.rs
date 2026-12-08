//! TOML configuration: parsing, defaults, durations, unknown keys, and building the patterns by name.
#![cfg(feature = "config")]

use church_resilience::{
    BulkheadSettings, CircuitBreakerSettings, CircuitState, ConfigError, Policy,
    RateLimiterSettings, Rejected, ResilienceConfig, TimeLimiterSettings,
};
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
            burst: 2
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
