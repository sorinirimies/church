//! The cache: eviction order per strategy, time to live, listeners, statistics, and the single-flight loader.
#![cfg(feature = "tokio")]

use church_resilience::{
    Cache, CacheConfig, CacheListener, EvictionReason, EvictionStrategy, LoadingCache, ManualClock,
};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn cache(
    max: usize,
    ttl_ms: Option<u64>,
    eviction: EvictionStrategy,
) -> (Cache<&'static str, u32>, ManualClock) {
    let clock = ManualClock::new();
    let c = Cache::new(
        CacheConfig {
            max_size: max,
            ttl: ttl_ms.map(Duration::from_millis),
            eviction,
        },
        Arc::new(clock.clone()),
    );
    (c, clock)
}

fn keys(c: &Cache<&'static str, u32>) -> Vec<&'static str> {
    let mut k = c.keys();
    k.sort_unstable();
    k
}

#[test]
fn put_get_overwrite_remove_and_clear() {
    let (c, _) = cache(10, None, EvictionStrategy::Lru);
    assert!(c.is_empty() && c.get(&"a").is_none());
    c.put("a", 1);
    c.put("a", 2);
    assert_eq!(
        (c.get(&"a"), c.len()),
        (Some(2), 1),
        "a second put replaces"
    );
    assert_eq!(c.remove(&"a"), Some(2));
    assert_eq!(c.remove(&"a"), None);
    c.put("x", 1);
    c.put("y", 2);
    c.invalidate(&"x");
    assert_eq!(keys(&c), ["y"]);
    c.put("z", 3);
    c.invalidate_all(&["y", "z"]);
    assert!(c.is_empty());
    c.put("q", 1);
    c.clear();
    assert!(c.is_empty() && !c.contains_key(&"q"));
}

#[test]
fn lru_evicts_the_entry_used_longest_ago_and_a_read_renews_it() {
    let (c, _) = cache(3, None, EvictionStrategy::Lru);
    for (k, v) in [("a", 1), ("b", 2), ("c", 3)] {
        c.put(k, v);
    }
    assert_eq!(c.get(&"a"), Some(1)); // a is now the most recently used; b is the oldest
    c.put("d", 4);
    assert_eq!(keys(&c), ["a", "c", "d"], "b went");
    c.put("e", 5);
    assert_eq!(keys(&c), ["a", "d", "e"], "c went: a was read after it");
}

#[test]
fn fifo_evicts_the_oldest_put_however_often_it_was_read() {
    let (c, _) = cache(3, None, EvictionStrategy::Fifo);
    for (k, v) in [("a", 1), ("b", 2), ("c", 3)] {
        c.put(k, v);
    }
    for _ in 0..5 {
        let _ = c.get(&"a");
    }
    c.put("d", 4);
    assert_eq!(
        keys(&c),
        ["b", "c", "d"],
        "a was read often but it was first in"
    );
}

#[test]
fn lfu_evicts_the_entry_used_least_often_and_the_oldest_of_equals() {
    let (c, _) = cache(3, None, EvictionStrategy::Lfu);
    for (k, v) in [("a", 1), ("b", 2), ("c", 3)] {
        c.put(k, v);
    }
    for _ in 0..3 {
        let _ = c.get(&"a");
    }
    let _ = c.get(&"b");
    // a used 3 times, b once, c never
    c.put("d", 4);
    assert_eq!(keys(&c), ["a", "b", "d"], "c, never used, went");
    c.put("e", 5);
    assert_eq!(
        keys(&c),
        ["a", "b", "e"],
        "d and e are unused; d is older, so d went"
    );
}

#[test]
fn an_entry_expires_after_its_time_to_live_and_expired_entries_go_before_live_ones() {
    let (c, clock) = cache(2, Some(1_000), EvictionStrategy::Lru);
    c.put("old", 1);
    clock.advance_ms(600);
    c.put("new", 2);
    clock.advance_ms(400); // "old" is exactly 1000 ms old: expired
    assert_eq!(c.get(&"old"), None);
    assert_eq!(c.get(&"new"), Some(2));
    assert_eq!(
        c.statistics().evictions,
        1,
        "an expired entry that was looked at is an eviction"
    );
    // full cache, one expired entry that is the MOST recently used and one live entry that is the least: LRU alone would evict the live one
    let (c, clock) = cache(2, Some(1_000), EvictionStrategy::Lru);
    c.put("stale", 1);
    clock.advance_ms(100);
    c.put("fresh", 2);
    clock.advance_ms(100);
    let _ = c.get(&"stale"); // stale is now the most recently used (reading does not extend its life)
    clock.advance_ms(800); // stale is 1000 ms old: expired; fresh is 900 ms old: live
    c.put("third", 3);
    assert_eq!(
        keys(&c),
        ["fresh", "third"],
        "the expired entry went first, not the least recently used one"
    );
}

#[test]
fn expired_entries_do_not_count_as_live_and_clean_up_removes_them_all() {
    let (c, clock) = cache(10, Some(100), EvictionStrategy::Lru);
    for (k, v) in [("a", 1), ("b", 2), ("c", 3)] {
        c.put(k, v);
    }
    assert_eq!((c.len(), c.live_len()), (3, 3));
    clock.advance_ms(100);
    c.put("d", 4);
    assert_eq!(
        (c.len(), c.live_len()),
        (4, 1),
        "three are dead but still held"
    );
    assert!(!c.contains_key(&"a") && c.contains_key(&"d"));
    assert_eq!(c.clean_up(), 3);
    assert_eq!((c.len(), c.statistics().evictions), (1, 3));
    assert_eq!(c.clean_up(), 0);
}

#[test]
fn statistics_count_hits_misses_and_evictions_and_can_be_reset() {
    let (c, _) = cache(2, None, EvictionStrategy::Lru);
    assert_eq!(c.statistics().hit_rate, 0.0, "no lookups yet");
    c.put("a", 1);
    let _ = c.get(&"a");
    let _ = c.get(&"a");
    let _ = c.get(&"zz");
    c.put("b", 2);
    c.put("c", 3); // evicts one
    let s = c.statistics();
    assert_eq!((s.hits, s.misses, s.evictions, s.size), (2, 1, 1, 2));
    assert!((s.hit_rate - 2.0 / 3.0).abs() < 1e-9 && (s.miss_rate - 1.0 / 3.0).abs() < 1e-9);
    assert!((s.utilization - 1.0).abs() < 1e-9);
    c.reset_statistics();
    let s = c.statistics();
    assert_eq!(
        (s.hits, s.misses, s.evictions, s.size),
        (0, 0, 0, 2),
        "the entries stay"
    );
}

#[derive(Default)]
struct Log(Mutex<Vec<String>>);
impl CacheListener<&'static str, u32> for Log {
    fn on_put(&self, k: &&'static str, v: &u32) {
        self.0
            .lock()
            .expect("the log lock")
            .push(format!("put {k}={v}"));
    }
    fn on_remove(&self, k: &&'static str, v: &u32) {
        self.0
            .lock()
            .expect("the log lock")
            .push(format!("remove {k}={v}"));
    }
    fn on_eviction(&self, k: &&'static str, v: &u32, why: EvictionReason) {
        self.0
            .lock()
            .expect("the log lock")
            .push(format!("evict {k}={v} {why:?}"));
    }
    fn on_clear(&self) {
        self.0
            .lock()
            .expect("the log lock")
            .push("clear".to_string());
    }
}
struct Panics;
impl CacheListener<&'static str, u32> for Panics {
    fn on_put(&self, _: &&'static str, _: &u32) {
        panic!("a bad listener");
    }
}

#[test]
fn listeners_hear_puts_removals_evictions_and_clears_and_a_panicking_one_breaks_nothing() {
    let (c, clock) = cache(2, Some(1_000), EvictionStrategy::Fifo);
    let log = Arc::new(Log::default());
    let as_dyn: Arc<dyn CacheListener<&'static str, u32>> = log.clone();
    c.add_listener(Arc::new(Panics));
    c.add_listener(Arc::clone(&as_dyn));
    c.put("a", 1);
    c.put("b", 2);
    c.put("c", 3); // evicts a (size)
    assert_eq!(c.remove(&"b"), Some(2));
    clock.advance_ms(1_000);
    let _ = c.get(&"c"); // expired
    c.put("d", 4);
    c.clear();
    assert_eq!(
        *log.0.lock().unwrap(),
        vec![
            "put a=1",
            "put b=2",
            "evict a=1 Size",
            "put c=3",
            "remove b=2",
            "evict c=3 Expired",
            "put d=4",
            "clear"
        ]
    );
    assert!(c.remove_listener(&as_dyn));
    assert!(!c.remove_listener(&as_dyn), "already removed");
    c.put("e", 5);
    assert_eq!(
        log.0.lock().unwrap().len(),
        8,
        "a removed listener hears nothing more"
    );
    assert_eq!(
        c.get(&"e"),
        Some(5),
        "and the panicking listener never broke the cache"
    );
}

#[tokio::test]
async fn many_callers_missing_the_same_key_at_once_run_the_loader_once() {
    let (c, _) = cache(10, None, EvictionStrategy::Lru);
    let loads = Arc::new(AtomicU32::new(0));
    let tasks: Vec<_> = (0..40)
        .map(|_| {
            let (c, loads) = (c.clone(), Arc::clone(&loads));
            tokio::spawn(async move {
                c.get_or_load("k", move || {
                    let loads = Arc::clone(&loads);
                    async move {
                        loads.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        Ok::<u32, String>(7)
                    }
                })
                .await
            })
        })
        .collect();
    for t in tasks {
        assert_eq!(t.await.unwrap(), Ok(7));
    }
    assert_eq!(
        loads.load(Ordering::SeqCst),
        1,
        "40 callers, one trip to the source"
    );
    assert_eq!(c.get(&"k"), Some(7), "and the result is cached");
}

#[tokio::test]
async fn different_keys_load_independently_and_a_cached_key_never_calls_the_loader() {
    let (c, _) = cache(10, None, EvictionStrategy::Lru);
    let loads = Arc::new(AtomicU32::new(0));
    for key in ["a", "b", "a", "b", "a"] {
        let l = Arc::clone(&loads);
        let v = c
            .get_or_load(key, move || async move {
                l.fetch_add(1, Ordering::SeqCst);
                Ok::<u32, String>(1)
            })
            .await;
        assert_eq!(v, Ok(1));
    }
    assert_eq!(loads.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_failed_load_is_not_cached_and_the_next_caller_tries_again() {
    let (c, _) = cache(10, None, EvictionStrategy::Lru);
    let r = c
        .get_or_load("k", || async { Err::<u32, _>("source down".to_string()) })
        .await;
    assert_eq!(r, Err("source down".to_string()));
    assert_eq!(c.get(&"k"), None);
    let r = c.get_or_load("k", || async { Ok::<u32, String>(3) }).await;
    assert_eq!(r, Ok(3));
    assert_eq!(c.get(&"k"), Some(3));
}

#[tokio::test]
async fn a_caller_cancelled_mid_load_does_not_wedge_the_key() {
    let (c, _) = cache(10, None, EvictionStrategy::Lru);
    let c2 = c.clone();
    let stuck = tokio::spawn(async move {
        c2.get_or_load("k", || async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok::<u32, String>(1)
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    stuck.abort();
    let _ = stuck.await;
    let r = c.get_or_load("k", || async { Ok::<u32, String>(9) }).await;
    assert_eq!(r, Ok(9), "another caller loaded it");
}

#[tokio::test]
async fn a_loading_cache_loads_on_a_miss_refreshes_on_demand_and_shares_its_cache() {
    let calls = Arc::new(AtomicU32::new(0));
    let c2 = Arc::clone(&calls);
    let lc: LoadingCache<u32, String, String> = LoadingCache::new(
        CacheConfig::default(),
        Arc::new(ManualClock::new()),
        move |k: u32| {
            let n = c2.fetch_add(1, Ordering::SeqCst);
            async move {
                if k == 0 {
                    Err("no such key".to_string())
                } else {
                    Ok(format!("{k}:v{n}"))
                }
            }
        },
    );
    assert_eq!(lc.get(1).await, Ok("1:v0".to_string()));
    assert_eq!(
        lc.get(1).await,
        Ok("1:v0".to_string()),
        "cached: no second load"
    );
    assert_eq!(lc.refresh(1).await, Ok("1:v1".to_string()));
    assert_eq!(
        lc.get(1).await,
        Ok("1:v1".to_string()),
        "refresh replaced it"
    );
    assert_eq!(lc.refresh(0).await, Err("no such key".to_string()));
    assert_eq!(
        lc.get(1).await,
        Ok("1:v1".to_string()),
        "a failed refresh keeps what was cached"
    );
    assert_eq!(lc.get(0).await, Err("no such key".to_string()));
    assert_eq!(lc.cache().statistics().size, 1);
    let copy = lc.clone();
    copy.cache().clear();
    assert!(lc.cache().is_empty(), "clones share the cache");
    assert!(
        format!("{lc:?}").contains("LoadingCache") && format!("{:?}", lc.cache()).contains("Cache")
    );
}

#[test]
fn defaults_and_nonsense_settings() {
    let d = CacheConfig::default();
    assert_eq!(
        (d.max_size, d.ttl, d.eviction),
        (100, Some(Duration::from_secs(300)), EvictionStrategy::Lru)
    );
    let c: Cache<u8, u8> = Cache::new(
        CacheConfig {
            max_size: 0,
            ttl: Some(Duration::ZERO),
            eviction: EvictionStrategy::default(),
        },
        Arc::new(ManualClock::new()),
    );
    c.put(1, 1);
    c.put(2, 2);
    assert_eq!(c.len(), 1, "a size of 0 became 1");
    assert_eq!(
        c.get(&2),
        Some(2),
        "a ttl of 0 became 1 ms, and no time has passed"
    );
}

#[test]
fn when_full_the_expired_entry_goes_even_if_the_strategy_would_pick_a_live_one() {
    let (c, clock) = cache(2, Some(100), EvictionStrategy::Lru);
    c.put("a", 1);
    clock.advance_ms(10);
    c.put("b", 2);
    clock.advance_ms(50);
    c.put("a", 10); // put again at 60 ms: lives until 160
    assert_eq!(c.get(&"b"), Some(2)); // "a" is now the least recently used
    clock.advance_ms(55); // 115 ms: "b" (put at 10) has expired, "a" has not
    c.put("c", 3);
    assert_eq!(keys(&c), ["a", "c"], "the expired entry made the room");
    assert_eq!(c.get(&"a"), Some(10));
    // and a clean-up takes exactly the entries whose time is over, oldest first
    clock.advance_ms(50); // 165 ms: "a" (160) is over, "c" (215) is not
    assert_eq!(c.clean_up(), 1);
    assert_eq!(keys(&c), ["c"]);
}

/// A key that says how many copies of it exist (through the count of the handle it carries).
#[derive(Clone)]
struct Tracked(
    u32,
    #[expect(dead_code, reason = "held for its reference count")] Arc<()>,
);
impl PartialEq for Tracked {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}
impl Eq for Tracked {}
impl std::hash::Hash for Tracked {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

#[tokio::test(start_paused = true)]
async fn a_load_that_is_dropped_leaves_nothing_behind_and_the_next_caller_loads() {
    let c: Cache<Tracked, u32> = Cache::new(CacheConfig::default(), Arc::new(ManualClock::new()));
    let alive = Arc::new(());
    let key = Tracked(1, Arc::clone(&alive));
    // a loader that never answers, given up on after 10 ms
    let stuck = tokio::time::timeout(
        Duration::from_millis(10),
        c.get_or_load(key.clone(), || {
            std::future::pending::<Result<u32, String>>()
        }),
    )
    .await;
    assert!(stuck.is_err());
    drop(key);
    assert_eq!(
        Arc::strong_count(&alive),
        1,
        "the cancelled flight must not stay in the cache's books"
    );
    let loaded: Result<u32, String> = c
        .get_or_load(Tracked(1, Arc::clone(&alive)), || async { Ok(7) })
        .await;
    assert_eq!(loaded, Ok(7));
    assert_eq!(
        Arc::strong_count(&alive),
        4,
        "this one, the entry and its two indexes"
    );
}

#[tokio::test(start_paused = true)]
async fn a_dropped_loader_hands_the_load_to_the_caller_waiting_behind_it() {
    let (c, _) = cache(10, None, EvictionStrategy::Lru);
    let loads = Arc::new(AtomicU32::new(0));
    // the first caller's loader never answers and is abandoned after 50 ms; the second joined its flight at 10 ms
    let first = {
        let c = c.clone();
        tokio::spawn(async move {
            tokio::time::timeout(
                Duration::from_millis(50),
                c.get_or_load("k", std::future::pending::<Result<u32, String>>),
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(10)).await;
    let second = {
        let (c, loads) = (c.clone(), Arc::clone(&loads));
        tokio::spawn(async move {
            c.get_or_load("k", || async move {
                loads.fetch_add(1, Ordering::SeqCst);
                Ok::<u32, String>(9)
            })
            .await
        })
    };
    assert!(first.await.unwrap().is_err());
    assert_eq!(second.await.unwrap(), Ok(9));
    assert_eq!(loads.load(Ordering::SeqCst), 1);
    assert_eq!(c.get(&"k"), Some(9));
}

#[tokio::test(start_paused = true)]
async fn a_waiter_whose_flight_failed_takes_a_value_put_meanwhile_instead_of_loading_again() {
    let (c, _) = cache(10, None, EvictionStrategy::Lru);
    let gate = Arc::new(tokio::sync::Notify::new());
    let first = {
        let (c, gate) = (c.clone(), Arc::clone(&gate));
        tokio::spawn(async move {
            c.get_or_load("k", || async move {
                gate.notified().await;
                Err::<u32, String>("source down".into())
            })
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(10)).await;
    let loads = Arc::new(AtomicU32::new(0));
    let second = {
        let (c, loads) = (c.clone(), Arc::clone(&loads));
        tokio::spawn(async move {
            c.get_or_load("k", || async move {
                loads.fetch_add(1, Ordering::SeqCst);
                Ok::<u32, String>(0)
            })
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(10)).await;
    // someone puts the value while both are in flight, then the first loader fails
    c.put("k", 5);
    gate.notify_waiters();
    assert_eq!(first.await.unwrap(), Err("source down".to_string()));
    assert_eq!(second.await.unwrap(), Ok(5));
    assert_eq!(
        loads.load(Ordering::SeqCst),
        0,
        "the value was there already"
    );
}

#[test]
fn a_listener_implements_only_the_events_it_wants() {
    struct OnlyEvictions(AtomicU32);
    impl CacheListener<&'static str, u32> for OnlyEvictions {
        fn on_eviction(&self, _: &&'static str, _: &u32, _: EvictionReason) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let (c, _) = cache(1, None, EvictionStrategy::Lru);
    let listener = Arc::new(OnlyEvictions(AtomicU32::new(0)));
    let as_dyn: Arc<dyn CacheListener<&'static str, u32>> = listener.clone();
    c.add_listener(as_dyn);
    c.put("a", 1); // heard by the default `on_put`, which does nothing
    c.put("b", 2); // evicts "a"
    assert_eq!(c.remove(&"b"), Some(2));
    c.clear();
    assert_eq!(listener.0.load(Ordering::SeqCst), 1);
}
