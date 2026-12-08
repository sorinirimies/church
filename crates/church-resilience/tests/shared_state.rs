//! Shared-state store, distributed rate limiter and circuit breaker: budgets and state shared across instances, the Kotlin string formats, and a failing store.

use church_resilience::{
    CircuitBreakerConfig, CircuitState, DistributedCircuitBreaker, DistributedRateLimiter,
    InMemorySharedStateStore, ManualClock, OnStoreError, Policy, Rejected, SharedStateStore,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

fn clock() -> (ManualClock, church_resilience::SharedClock) {
    let c = ManualClock::new();
    (c.clone(), Arc::new(c))
}

#[derive(Debug)]
struct Down;
impl std::fmt::Display for Down {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "store down")
    }
}
impl std::error::Error for Down {}

/// A store that is always unreachable.
struct Broken;
impl SharedStateStore for Broken {
    type Error = Down;
    async fn get(&self, _: &str) -> Result<Option<String>, Down> {
        Err(Down)
    }
    async fn set(&self, _: &str, _: &str) -> Result<(), Down> {
        Err(Down)
    }
    async fn compare_and_set(&self, _: &str, _: Option<&str>, _: &str) -> Result<bool, Down> {
        Err(Down)
    }
    async fn remove(&self, _: &str) -> Result<(), Down> {
        Err(Down)
    }
}

#[tokio::test]
async fn the_in_memory_store_gets_sets_compares_and_removes() {
    let s = InMemorySharedStateStore::new();
    assert_eq!(s.get("k").await.unwrap(), None);
    s.set("k", "1").await.unwrap();
    assert_eq!(s.get("k").await.unwrap().as_deref(), Some("1"));
    assert!(
        !s.compare_and_set("k", Some("2"), "x").await.unwrap(),
        "wrong expectation"
    );
    assert!(
        !s.compare_and_set("k", None, "x").await.unwrap(),
        "it is not absent"
    );
    assert!(s.compare_and_set("k", Some("1"), "2").await.unwrap());
    assert!(
        s.compare_and_set("new", None, "a").await.unwrap(),
        "absent as expected"
    );
    assert_eq!(s.get("k").await.unwrap().as_deref(), Some("2"));
    s.remove("k").await.unwrap();
    assert_eq!(s.get("k").await.unwrap(), None);
    let shared = s.clone();
    assert_eq!(
        shared.get("new").await.unwrap().as_deref(),
        Some("a"),
        "clones share entries"
    );
}

#[tokio::test]
async fn two_instances_share_one_rate_limit_budget_per_window() {
    let store = Arc::new(InMemorySharedStateStore::new());
    let (c, sc) = clock();
    let a = DistributedRateLimiter::with_clock(
        Arc::clone(&store),
        "api",
        3,
        Duration::from_secs(1),
        Arc::clone(&sc),
    );
    let b = DistributedRateLimiter::with_clock(
        Arc::clone(&store),
        "api",
        3,
        Duration::from_secs(1),
        sc,
    );
    assert!(a.try_acquire().await.unwrap());
    assert!(b.try_acquire().await.unwrap());
    assert!(a.try_acquire().await.unwrap());
    assert!(
        !b.try_acquire().await.unwrap(),
        "the budget of 3 is spent across both instances"
    );
    assert!(!a.try_acquire().await.unwrap());
    c.advance_ms(999);
    assert!(!a.try_acquire().await.unwrap(), "still the same window");
    c.advance_ms(1);
    assert!(b.try_acquire().await.unwrap(), "a new window");
    assert!(format!("{a:?}").contains("rl:api"));
}

#[tokio::test]
async fn the_stored_rate_limit_value_is_the_kotlin_format_and_garbage_starts_a_new_window() {
    let store = Arc::new(InMemorySharedStateStore::new());
    let (c, sc) = clock();
    c.advance_ms(5_000);
    let l =
        DistributedRateLimiter::with_clock(Arc::clone(&store), "k", 2, Duration::from_secs(10), sc);
    assert!(l.try_acquire().await.unwrap());
    assert_eq!(store.get("rl:k").await.unwrap().as_deref(), Some("5000:1"));
    assert!(l.try_acquire().await.unwrap());
    assert_eq!(store.get("rl:k").await.unwrap().as_deref(), Some("5000:2"));
    // a value written by a Kotlin instance, already at the limit
    store.set("rl:k", "5000:2").await.unwrap();
    assert!(!l.try_acquire().await.unwrap());
    for junk in ["junk", "5000", "x:1", "5000:y", ""] {
        store.set("rl:k", junk).await.unwrap();
        assert!(
            l.try_acquire().await.unwrap(),
            "unreadable {junk:?} starts a new window"
        );
        assert_eq!(store.get("rl:k").await.unwrap().as_deref(), Some("5000:1"));
    }
    // a limit of 0 and a zero window are repaired, not trusted
    let odd = DistributedRateLimiter::with_clock(
        Arc::new(InMemorySharedStateStore::new()),
        "o",
        0,
        Duration::ZERO,
        Arc::new(ManualClock::new()),
    );
    assert!(odd.try_acquire().await.unwrap());
}

#[tokio::test]
async fn as_a_policy_it_refuses_over_budget_and_runs_the_operation_otherwise() {
    let store = Arc::new(InMemorySharedStateStore::new());
    let (_, sc) = clock();
    let l = DistributedRateLimiter::with_clock(store, "p", 1, Duration::from_secs(60), sc);
    let ran = AtomicU32::new(0);
    let one = l
        .execute(|| async {
            ran.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Rejected<String>>(7)
        })
        .await;
    assert_eq!(one, Ok(7));
    let two = l
        .execute(|| async {
            ran.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Rejected<String>>(8)
        })
        .await;
    assert_eq!(two, Err(Rejected::RateLimited));
    assert_eq!(ran.load(Ordering::SeqCst), 1, "the refused call never ran");
}

#[tokio::test]
async fn racing_tasks_never_exceed_the_shared_budget() {
    let store = Arc::new(InMemorySharedStateStore::new());
    let (_, sc) = clock();
    let l = Arc::new(DistributedRateLimiter::with_clock(
        store,
        "race",
        25,
        Duration::from_secs(60),
        sc,
    ));
    let handles: Vec<_> = (0..100)
        .map(|_| {
            let l = Arc::clone(&l);
            tokio::spawn(async move { l.try_acquire().await.unwrap() })
        })
        .collect();
    let mut granted = 0;
    for h in handles {
        granted += u32::from(h.await.unwrap());
    }
    assert_eq!(
        granted, 25,
        "exactly the budget: no lost updates, no over-grant"
    );
}

fn cfg() -> CircuitBreakerConfig {
    CircuitBreakerConfig {
        failure_threshold: 2,
        reset_timeout: Duration::from_secs(10),
        half_open_success_threshold: 2,
        half_open_max_calls: 1,
    }
}

async fn fail<B: Policy>(b: &B) -> Result<u8, Rejected<&'static str>> {
    b.execute(|| async { Err::<u8, _>(Rejected::Failed("boom")) })
        .await
}
async fn ok<B: Policy>(b: &B) -> Result<u8, Rejected<&'static str>> {
    b.execute(|| async { Ok::<_, Rejected<&'static str>>(1) })
        .await
}

#[tokio::test]
async fn one_instance_opening_the_breaker_opens_it_for_the_others() {
    let store = Arc::new(InMemorySharedStateStore::new());
    let (c, sc) = clock();
    let a = DistributedCircuitBreaker::with_clock(Arc::clone(&store), "db", cfg(), Arc::clone(&sc));
    let b = DistributedCircuitBreaker::with_clock(Arc::clone(&store), "db", cfg(), sc);
    assert_eq!(fail(&a).await, Err(Rejected::Failed("boom")));
    assert_eq!(b.current_state().await.unwrap(), CircuitState::Closed);
    assert_eq!(
        fail(&b).await,
        Err(Rejected::Failed("boom")),
        "the second failure is counted across both instances"
    );
    assert_eq!(a.current_state().await.unwrap(), CircuitState::Open);
    assert_eq!(ok(&a).await, Err(Rejected::CircuitOpen));
    assert_eq!(ok(&b).await, Err(Rejected::CircuitOpen));
    assert!(
        store
            .get("cb:db")
            .await
            .unwrap()
            .unwrap()
            .starts_with("Open:0:0:0"),
        "Kotlin format State:failures:openedAt:successes"
    );
    c.advance_ms(10_000);
    assert_eq!(a.current_state().await.unwrap(), CircuitState::HalfOpen);
    assert_eq!(ok(&a).await, Ok(1));
    assert_eq!(
        b.current_state().await.unwrap(),
        CircuitState::HalfOpen,
        "one of two successes so far"
    );
    assert_eq!(ok(&b).await, Ok(1));
    assert_eq!(a.current_state().await.unwrap(), CircuitState::Closed);
    assert!(format!("{a:?}").contains("cb:db"));
}

#[tokio::test]
async fn a_failure_in_half_open_reopens_and_a_success_in_closed_forgives_failures() {
    let store = Arc::new(InMemorySharedStateStore::new());
    let (c, sc) = clock();
    let b = DistributedCircuitBreaker::with_clock(Arc::clone(&store), "x", cfg(), sc);
    let _ = fail(&b).await;
    assert_eq!(
        store.get("cb:x").await.unwrap().as_deref(),
        Some("Closed:1:0:0")
    );
    assert_eq!(ok(&b).await, Ok(1));
    assert_eq!(
        store.get("cb:x").await.unwrap().as_deref(),
        Some("Closed:0:0:0"),
        "a success clears the count"
    );
    assert_eq!(ok(&b).await, Ok(1), "nothing to change: no write");
    let _ = fail(&b).await;
    let _ = fail(&b).await;
    assert_eq!(b.current_state().await.unwrap(), CircuitState::Open);
    c.advance_ms(10_000);
    assert_eq!(
        fail(&b).await,
        Err(Rejected::Failed("boom")),
        "the trial fails"
    );
    assert_eq!(
        b.current_state().await.unwrap(),
        CircuitState::Open,
        "and it is open again with a fresh timer"
    );
    // a refusal from another policy is not the operation's failure
    c.advance_ms(10_000);
    let r = b
        .execute(|| async { Err::<u8, _>(Rejected::<&str>::RateLimited) })
        .await;
    assert_eq!(r, Err(Rejected::RateLimited));
    assert_eq!(
        b.current_state().await.unwrap(),
        CircuitState::HalfOpen,
        "not counted either way"
    );
}

#[tokio::test]
async fn trip_and_reset_act_on_every_instance_and_unreadable_state_reads_as_closed() {
    let store = Arc::new(InMemorySharedStateStore::new());
    let (_, sc) = clock();
    let a = DistributedCircuitBreaker::with_clock(Arc::clone(&store), "t", cfg(), Arc::clone(&sc));
    let b = DistributedCircuitBreaker::with_clock(Arc::clone(&store), "t", cfg(), sc);
    a.trip().await.unwrap();
    assert_eq!(b.current_state().await.unwrap(), CircuitState::Open);
    b.reset().await.unwrap();
    assert_eq!(a.current_state().await.unwrap(), CircuitState::Closed);
    for junk in ["junk", "Wat:1:2:3", "", "Open"] {
        store.set("cb:t", junk).await.unwrap();
        let s = a.current_state().await.unwrap();
        assert!(
            matches!(
                s,
                CircuitState::Closed | CircuitState::Open | CircuitState::HalfOpen
            ),
            "{junk:?}"
        );
    }
    store.set("cb:t", "HalfOpen:0:0:1").await.unwrap();
    assert_eq!(a.current_state().await.unwrap(), CircuitState::HalfOpen);
    store.set("cb:t", "Wat:1:2:3").await.unwrap();
    assert_eq!(
        a.current_state().await.unwrap(),
        CircuitState::Closed,
        "an unknown state is closed"
    );
}

#[tokio::test]
async fn a_broken_store_fails_open_by_default_and_closed_when_asked() {
    let sc: church_resilience::SharedClock = Arc::new(ManualClock::new());
    let store = Arc::new(Broken);
    let open_rl = DistributedRateLimiter::with_clock(
        Arc::clone(&store),
        "k",
        1,
        Duration::from_secs(1),
        Arc::clone(&sc),
    );
    assert_eq!(ok(&open_rl).await, Ok(1), "fail open: the call runs");
    assert!(
        open_rl.try_acquire().await.is_err(),
        "the direct call reports the error"
    );
    let closed_rl = open_rl.clone().on_store_error(OnStoreError::FailClosed);
    assert_eq!(ok(&closed_rl).await, Err(Rejected::RateLimited));

    let open_cb =
        DistributedCircuitBreaker::with_clock(Arc::clone(&store), "k", cfg(), Arc::clone(&sc));
    assert_eq!(
        ok(&open_cb).await,
        Ok(1),
        "fail open, and a failing record does not turn the answer into an error"
    );
    assert_eq!(fail(&open_cb).await, Err(Rejected::Failed("boom")));
    assert!(
        open_cb.current_state().await.is_err()
            && open_cb.trip().await.is_err()
            && open_cb.reset().await.is_err()
    );
    let closed_cb = open_cb.clone().on_store_error(OnStoreError::FailClosed);
    assert_eq!(ok(&closed_cb).await, Err(Rejected::CircuitOpen));
    assert_eq!(OnStoreError::default(), OnStoreError::FailOpen);
}

#[test]
fn the_epoch_clock_reads_the_wall_clock_in_milliseconds_since_1970() {
    use church_resilience::{Clock, EpochClock, epoch_clock};
    let a = EpochClock.now_ms();
    assert!(a > 1_700_000_000_000, "after Nov 2023: {a}");
    assert!(epoch_clock().now_ms() >= a, "and it does not go backwards");
}
