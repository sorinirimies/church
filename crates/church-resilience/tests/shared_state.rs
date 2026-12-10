//! Shared-state store, distributed rate limiter and circuit breaker: budgets and state shared across instances, the Kotlin string formats, and a failing store.
#![cfg(feature = "tokio")]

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

#[tokio::test]
async fn a_default_store_is_an_empty_store_that_works() {
    // `default()` used to make a store that panicked on first use
    let store = InMemorySharedStateStore::default();
    assert_eq!(store.get("k").await.unwrap(), None);
    store.set("k", "v").await.unwrap();
    assert!(store.compare_and_set("k", Some("v"), "w").await.unwrap());
    assert_eq!(store.get("k").await.unwrap().as_deref(), Some("w"));
}

#[tokio::test]
async fn counters_at_their_limit_in_the_store_saturate_instead_of_overflowing() {
    // another writer (or a corrupt value) can leave any number in the store: adding one to it must not overflow
    let (_, sc) = clock();
    let store = Arc::new(InMemorySharedStateStore::new());
    let cb = DistributedCircuitBreaker::with_clock(
        Arc::clone(&store),
        "k",
        CircuitBreakerConfig {
            failure_threshold: 3,
            half_open_success_threshold: 2,
            ..CircuitBreakerConfig::default()
        },
        Arc::clone(&sc),
    );
    store.set("cb:k", "Closed:4294967295:0:0").await.unwrap();
    let r: Result<(), _> = cb.execute(|| async { Err(Rejected::Failed("down")) }).await;
    assert_eq!(r, Err(Rejected::Failed("down")));
    assert_eq!(cb.current_state().await.unwrap(), CircuitState::Open);

    store.set("cb:k", "HalfOpen:0:0:4294967295").await.unwrap();
    let r: Result<u32, Rejected<&str>> = cb.execute(|| async { Ok(1) }).await;
    assert_eq!(r, Ok(1));
    assert_eq!(cb.current_state().await.unwrap(), CircuitState::Closed);

    let rl = DistributedRateLimiter::with_clock(
        Arc::clone(&store),
        "k",
        u64::MAX,
        Duration::from_secs(10),
        sc,
    );
    store.set("rl:k", "0:18446744073709551614").await.unwrap();
    assert!(rl.try_acquire().await.unwrap());
    assert!(!rl.try_acquire().await.unwrap(), "the budget is used up");
}

#[tokio::test]
async fn the_plain_constructors_use_the_wall_clock() {
    let store = Arc::new(InMemorySharedStateStore::new());
    let rl = DistributedRateLimiter::new(Arc::clone(&store), "wall", 1, Duration::from_secs(60));
    assert!(rl.try_acquire().await.unwrap());
    assert!(!rl.try_acquire().await.unwrap());
    let start = store.get("rl:wall").await.unwrap().expect("a window");
    let started_ms: u64 = start.split(':').next().unwrap().parse().unwrap();
    assert!(
        started_ms > 1_600_000_000_000,
        "epoch milliseconds: {start}"
    );

    let cb = DistributedCircuitBreaker::new(
        Arc::clone(&store),
        "wall",
        CircuitBreakerConfig {
            failure_threshold: 1,
            ..CircuitBreakerConfig::default()
        },
    );
    let r: Result<(), _> = cb.execute(|| async { Err(Rejected::Failed("down")) }).await;
    assert!(r.is_err());
    assert_eq!(cb.current_state().await.unwrap(), CircuitState::Open);
}

#[tokio::test]
async fn a_call_that_ends_after_the_breaker_was_tripped_does_not_change_it() {
    let (_, sc) = clock();
    let store = Arc::new(InMemorySharedStateStore::new());
    let cb = DistributedCircuitBreaker::with_clock(
        Arc::clone(&store),
        "k",
        CircuitBreakerConfig::default(),
        sc,
    );
    // another instance opens the breaker while each of these calls is running
    let good: Result<u32, Rejected<&str>> = cb
        .execute(|| async {
            cb.trip().await.unwrap();
            Ok(1)
        })
        .await;
    assert_eq!(good, Ok(1));
    assert_eq!(cb.current_state().await.unwrap(), CircuitState::Open);
    cb.reset().await.unwrap();
    let bad: Result<u32, _> = cb
        .execute(|| async {
            cb.trip().await.unwrap();
            Err(Rejected::Failed("down"))
        })
        .await;
    assert!(bad.is_err());
    assert_eq!(
        store.get("cb:k").await.unwrap().as_deref(),
        Some("Open:0:0:0"),
        "left as the trip wrote it"
    );
}

/// A store where another instance always gets in first: the first compare-and-set of every key loses to a write of `intruder`.
struct Contended {
    inner: InMemorySharedStateStore,
    intruder: &'static str,
    lost: AtomicU32,
}

impl SharedStateStore for Contended {
    type Error = std::convert::Infallible;
    async fn get(&self, key: &str) -> Result<Option<String>, Self::Error> {
        self.inner.get(key).await
    }
    async fn set(&self, key: &str, value: &str) -> Result<(), Self::Error> {
        self.inner.set(key, value).await
    }
    async fn compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        new: &str,
    ) -> Result<bool, Self::Error> {
        if self.lost.fetch_add(1, Ordering::SeqCst) == 0 {
            self.inner.set(key, self.intruder).await?;
        }
        self.inner.compare_and_set(key, expected, new).await
    }
    async fn remove(&self, key: &str) -> Result<(), Self::Error> {
        self.inner.remove(key).await
    }
}

#[tokio::test]
async fn a_write_that_loses_the_race_reads_again_and_counts_on_top_of_the_winner() {
    let (_, sc) = clock();
    // another instance records a request in the same window between this one's read and its write
    let store = Arc::new(Contended {
        inner: InMemorySharedStateStore::new(),
        intruder: "0:1",
        lost: AtomicU32::new(0),
    });
    let rl =
        DistributedRateLimiter::with_clock(Arc::clone(&store), "k", 2, Duration::from_secs(10), sc);
    assert!(rl.try_acquire().await.unwrap());
    assert_eq!(
        store.get("rl:k").await.unwrap().as_deref(),
        Some("0:2"),
        "the other instance's request and this one: neither is lost"
    );
    assert_eq!(store.lost.load(Ordering::SeqCst), 2, "one lost, one won");
    assert!(!rl.try_acquire().await.unwrap());
}
