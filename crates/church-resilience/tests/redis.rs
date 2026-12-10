//! `RedisSharedStateStore` against a real server. These need one: they run when `CHURCH_REDIS_URL` is set (`just test-redis` starts a server in Docker
//! and sets it) and say so and pass when it is not, because a machine without a Redis is not a failure of the code.
#![cfg(all(feature = "tokio", feature = "redis"))]

use church_resilience::{
    CircuitBreakerConfig, CircuitState, DistributedCircuitBreaker, DistributedRateLimiter, Policy,
    RedisSharedStateStore, Rejected, SharedStateStore, epoch_clock,
};
use redis::AsyncCommands;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

/// A store with a prefix of its own (so tests do not see each other's keys) and a raw connection to look at what it wrote; `None` without a server.
async fn store(
    test: &str,
) -> Option<(RedisSharedStateStore, redis::aio::ConnectionManager, String)> {
    let Ok(url) = std::env::var("CHURCH_REDIS_URL") else {
        eprintln!("skipped: CHURCH_REDIS_URL is not set (run `just test-redis`)");
        return None;
    };
    let client = redis::Client::open(url).expect("a Redis address");
    let raw = redis::aio::ConnectionManager::new(client)
        .await
        .expect("the Redis server of CHURCH_REDIS_URL");
    let prefix = format!("church-test:{test}:{}:", std::process::id());
    let store = RedisSharedStateStore::new(raw.clone()).with_prefix(&prefix);
    Some((store, raw, prefix))
}

#[tokio::test]
async fn get_set_remove_and_compare_and_set_do_what_the_trait_says() {
    let Some((s, _, _)) = store("basics").await else {
        return;
    };
    assert_eq!(s.get("k").await.unwrap(), None);
    // absent is an expectation too
    assert!(!s.compare_and_set("k", Some("x"), "a").await.unwrap());
    assert!(s.compare_and_set("k", None, "a").await.unwrap());
    assert!(
        !s.compare_and_set("k", None, "b").await.unwrap(),
        "present now"
    );
    assert!(!s.compare_and_set("k", Some("wrong"), "b").await.unwrap());
    assert!(s.compare_and_set("k", Some("a"), "b").await.unwrap());
    assert_eq!(s.get("k").await.unwrap().as_deref(), Some("b"));
    s.set("k", "c").await.unwrap();
    assert_eq!(s.get("k").await.unwrap().as_deref(), Some("c"));
    // an empty string is a value, not "absent"
    s.set("empty", "").await.unwrap();
    assert!(!s.compare_and_set("empty", None, "x").await.unwrap());
    assert!(s.compare_and_set("empty", Some(""), "x").await.unwrap());
    s.remove("k").await.unwrap();
    s.remove("empty").await.unwrap();
    assert_eq!(s.get("k").await.unwrap(), None);
    assert!(format!("{s:?}").contains("church-test:basics"));
}

#[tokio::test]
async fn of_many_instances_racing_with_the_same_expectation_exactly_one_wins() {
    let Some((s, _, _)) = store("race").await else {
        return;
    };
    s.set("k", "start").await.unwrap();
    let wins = Arc::new(AtomicU32::new(0));
    let tasks: Vec<_> = (0..32)
        .map(|i| {
            let (s, wins) = (s.clone(), Arc::clone(&wins));
            tokio::spawn(async move {
                if s.compare_and_set("k", Some("start"), &format!("winner {i}"))
                    .await
                    .unwrap()
                {
                    wins.fetch_add(1, Ordering::SeqCst);
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(wins.load(Ordering::SeqCst), 1);
    s.remove("k").await.unwrap();
}

#[tokio::test]
async fn values_expire_when_a_time_to_live_is_set_and_not_otherwise() {
    let Some((s, mut raw, prefix)) = store("ttl").await else {
        return;
    };
    s.set("forever", "v").await.unwrap();
    let ttl: i64 = raw.pttl(format!("{prefix}forever")).await.unwrap();
    assert_eq!(ttl, -1, "no expiry");

    let short = s.clone().with_ttl(Duration::from_millis(300));
    short.set("a", "v").await.unwrap();
    assert!(short.compare_and_set("b", None, "v").await.unwrap());
    for key in ["a", "b"] {
        let ttl: i64 = raw.pttl(format!("{prefix}{key}")).await.unwrap();
        assert!((1..=300).contains(&ttl), "{key}: {ttl} ms");
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(short.get("a").await.unwrap(), None);
    assert_eq!(short.get("b").await.unwrap(), None);
    s.remove("forever").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_limiters_on_one_redis_share_one_budget_however_the_callers_race() {
    let Some((s, mut raw, prefix)) = store("limiter").await else {
        return;
    };
    let s = Arc::new(s);
    let window = Duration::from_secs(600);
    let a = Arc::new(DistributedRateLimiter::new(
        Arc::clone(&s),
        "api",
        20,
        window,
    ));
    let b = Arc::new(DistributedRateLimiter::new(
        Arc::clone(&s),
        "api",
        20,
        window,
    ));
    let granted = Arc::new(AtomicU32::new(0));
    let tasks: Vec<_> = (0..60)
        .map(|i| {
            let limiter = Arc::clone(if i % 2 == 0 { &a } else { &b });
            let granted = Arc::clone(&granted);
            tokio::spawn(async move {
                if limiter.try_acquire().await.unwrap() {
                    granted.fetch_add(1, Ordering::SeqCst);
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(
        granted.load(Ordering::SeqCst),
        20,
        "the budget of the window, exactly"
    );
    // what is in Redis is the Kotlin kit's format: `<window start>:<count>`
    let stored: String = raw.get(format!("{prefix}rl:api")).await.unwrap();
    let (start, count) = stored.split_once(':').expect("start:count");
    assert!(
        start.parse::<u64>().unwrap() > 1_600_000_000_000,
        "{stored}"
    );
    assert_eq!(count, "20");
    let _: () = raw.del(format!("{prefix}rl:api")).await.unwrap();
}

#[tokio::test]
async fn a_breaker_opened_by_one_instance_is_open_for_the_other_and_reads_a_kotlin_value() {
    let Some((s, mut raw, prefix)) = store("breaker").await else {
        return;
    };
    let s = Arc::new(s);
    let config = CircuitBreakerConfig {
        failure_threshold: 2,
        reset_timeout: Duration::from_secs(600),
        ..CircuitBreakerConfig::default()
    };
    let a = DistributedCircuitBreaker::new(Arc::clone(&s), "payments", config);
    let b = DistributedCircuitBreaker::new(Arc::clone(&s), "payments", config);
    for _ in 0..2 {
        let r: Result<(), _> = a.execute(|| async { Err(Rejected::Failed("down")) }).await;
        assert_eq!(r, Err(Rejected::Failed("down")));
    }
    assert_eq!(b.current_state().await.unwrap(), CircuitState::Open);
    let refused: Result<u32, Rejected<&str>> = b.execute(|| async { Ok(1) }).await;
    assert_eq!(refused, Err(Rejected::CircuitOpen));
    let stored: String = raw.get(format!("{prefix}cb:payments")).await.unwrap();
    assert!(stored.starts_with("Open:"), "{stored}");

    // a value as the Kotlin breaker writes it, opened long ago: the Rust breaker takes it for what it is and lets a trial through
    let long_ago = epoch_clock().now_ms() - 3_600_000;
    let _: () = raw
        .set(
            format!("{prefix}cb:payments"),
            format!("Open:5:{long_ago}:0"),
        )
        .await
        .unwrap();
    let trial: Result<u32, Rejected<&str>> = b.execute(|| async { Ok(1) }).await;
    assert_eq!(trial, Ok(1));
    let stored: String = raw.get(format!("{prefix}cb:payments")).await.unwrap();
    assert!(stored.starts_with("HalfOpen:"), "{stored}");
    let _: () = raw.del(format!("{prefix}cb:payments")).await.unwrap();
}

#[tokio::test]
async fn a_server_that_is_not_there_is_an_error_of_connect() {
    // nothing listens on port 1; no server is needed for this one
    let e = RedisSharedStateStore::connect("redis://127.0.0.1:1/").await;
    assert!(e.is_err());
    assert!(RedisSharedStateStore::connect("not a url").await.is_err());
}
