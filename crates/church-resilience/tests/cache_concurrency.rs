//! Concurrency checks of the cache with std threads: seeded operations, bounded run times, and a watchdog so a deadlock fails the test instead of hanging it.
//!
//! Each key has one owner thread that puts and removes it, so the owner knows exactly what the cache may hold for that key; every thread may read any key.
//! Values encode their key and a per-key version, so a value for the wrong key or an older version is caught at once. Eviction, expiry and clean-up run
//! alongside. After the workers stop, the clock is moved and the cache is checked against what it must hold.
#![cfg(feature = "std")]

use church_resilience::{Cache, CacheConfig, Clock, EvictionStrategy, ManualClock};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

const THREADS: u64 = 4;
const KEYS: u64 = 24;
const MAX_SIZE: usize = 8;
const OPS: usize = 3_000;
const SEEDS: u64 = 6;
const TTL_MS: u64 = 40;
/// Enough for every worker on a loaded machine; a run that takes longer is taken as a hang.
const WATCHDOG: Duration = Duration::from_secs(60);

thread_local! {
    /// Set on the thread that the pausing clock holds back between reading the time and returning it.
    static PAUSE_NEXT_READ: Cell<bool> = const { Cell::new(false) };
}

/// Seeded xorshift64*: the same seed, the same operations.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        // xorshift never leaves 0, so a seed that maps to 0 is replaced by 1
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).max(1))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

fn encode(key: u64, version: u64) -> u64 {
    key * 1_000_000 + version
}

/// The clock of the repro below: the thread that is armed reads the time, then waits until the test lets it return. The wait is bounded, so an
/// implementation that holds a lock across the read cannot hang the test.
struct PausingClock {
    now: ManualClock,
    read_seen: Mutex<mpsc::Sender<()>>,
    release: Mutex<mpsc::Receiver<()>>,
}

impl Clock for PausingClock {
    fn now_ms(&self) -> u64 {
        let now = self.now.now_ms();
        if PAUSE_NEXT_READ.with(|p| p.replace(false)) {
            let _ = self.read_seen.lock().expect("test lock").send(());
            let _ = self
                .release
                .lock()
                .expect("test lock")
                .recv_timeout(Duration::from_secs(1));
        }
        now
    }
}

/// A put reads the clock before it takes the cache's lock, so a put that read 100 can enter the cache after a put that read 110. The entry that
/// is older by the clock then sits behind the newer one in the expiry order, and a clean-up that stops at the first live entry leaves it behind.
#[test]
fn a_put_that_read_the_clock_early_still_orders_expiry_by_its_time() {
    let clock = ManualClock::new();
    let (read_seen, seen_rx) = mpsc::channel();
    let (release_tx, release) = mpsc::channel();
    let pausing = PausingClock {
        now: clock.clone(),
        read_seen: Mutex::new(read_seen),
        release: Mutex::new(release),
    };
    let cache: Cache<&'static str, u32> = Cache::new(
        CacheConfig {
            max_size: 8,
            ttl: Some(Duration::from_millis(55)),
            eviction: EvictionStrategy::Lru,
        },
        Arc::new(pausing),
    );
    clock.set_ms(100);
    let late = {
        let cache = cache.clone();
        thread::spawn(move || {
            PAUSE_NEXT_READ.with(|p| p.set(true));
            cache.put("read-at-100", 1);
        })
    };
    seen_rx.recv().expect("the late put reads the clock");
    clock.set_ms(110);
    cache.put("read-at-110", 2);
    let _ = release_tx.send(());
    late.join().expect("late put");

    // at 160: "read-at-100" is 60 ms old (expired), "read-at-110" is 50 ms old (alive)
    clock.set_ms(160);
    assert_eq!(cache.live_len(), 1);
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.clean_up(), 1, "the expired entry must be removed");
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.get(&"read-at-110"), Some(2));
    assert_eq!(cache.get(&"read-at-100"), None);
}

/// A keys snapshot must not combine an entry expired before the other was put with that newer entry.
#[test]
fn keys_uses_the_time_of_its_locked_snapshot() {
    let clock = ManualClock::new();
    let (read_seen, seen_rx) = mpsc::channel();
    let (release_tx, release) = mpsc::channel();
    let cache = Cache::new(
        CacheConfig {
            ttl: Some(Duration::from_millis(10)),
            ..CacheConfig::default()
        },
        Arc::new(PausingClock {
            now: clock.clone(),
            read_seen: Mutex::new(read_seen),
            release: Mutex::new(release),
        }),
    );
    cache.put("old", 1);
    clock.set_ms(5);
    let reader = {
        let cache = cache.clone();
        thread::spawn(move || {
            PAUSE_NEXT_READ.with(|p| p.set(true));
            cache.keys()
        })
    };
    seen_rx.recv_timeout(WATCHDOG).expect("clock read");
    clock.set_ms(10); // old is expired before new is inserted
    let (done_tx, done_rx) = mpsc::channel();
    let writer = {
        let cache = cache.clone();
        thread::spawn(move || {
            cache.put("new", 2);
            let _ = done_tx.send(());
        })
    };
    // With the clock outside the lock, the writer finishes here. With it inside,
    // the reader holds the lock and the writer must wait until the read returns.
    let _ = done_rx.recv_timeout(Duration::from_millis(200));
    release_tx.send(()).expect("release reader");
    let keys = reader.join().expect("reader");
    writer.join().expect("writer");
    assert!(
        !(keys.contains(&"old") && keys.contains(&"new")),
        "there was never a time when both keys were live: {keys:?}"
    );
}

/// One worker: the owner's puts and removes of its keys, and everyone's reads, checked as they happen.
fn work(seed: u64, t: u64, cache: &Cache<u64, u64>, published: &[AtomicU64]) {
    let mut rng = Rng::new(seed.wrapping_mul(31).wrapping_add(t));
    // this thread owns the keys k with k % THREADS == t: what it last put, None after a remove
    let mut owned: Vec<Option<u64>> = vec![None; KEYS as usize];
    let mut next_version = vec![0_u64; KEYS as usize];
    for _ in 0..OPS {
        let key = rng.below(KEYS);
        let owner = key % THREADS == t;
        match rng.below(10) {
            0..=3 if owner => {
                let k = key as usize;
                next_version[k] += 1;
                let version = next_version[k];
                published[k].fetch_max(version, Ordering::SeqCst);
                cache.put(key, encode(key, version));
                owned[k] = Some(version);
            }
            4 if owner => {
                let k = key as usize;
                if let Some(v) = cache.remove(&key) {
                    assert_eq!(
                        Some(v),
                        owned[k].map(|ver| encode(key, ver)),
                        "seed {seed}: remove returned a value other than the last put"
                    );
                }
                owned[k] = None;
                assert_eq!(
                    cache.get(&key),
                    None,
                    "seed {seed}: a removed key still answers"
                );
            }
            5..=7 => {
                if let Some(v) = cache.get(&key) {
                    assert_eq!(v / 1_000_000, key, "seed {seed}: value of another key");
                    let version = v % 1_000_000;
                    let k = key as usize;
                    if owner {
                        assert_eq!(
                            owned[k],
                            Some(version),
                            "seed {seed}: the owner read a value it did not last put"
                        );
                    } else {
                        assert!(
                            version <= published[k].load(Ordering::SeqCst),
                            "seed {seed}: a version nobody has put"
                        );
                    }
                }
            }
            8 => {
                let _ = cache.clean_up();
            }
            _ => {
                let _ = cache.contains_key(&key);
            }
        }
        assert!(
            cache.len() <= MAX_SIZE,
            "seed {seed}: the cache holds more than its size"
        );
    }
}

/// One seeded run: owners put and remove their keys, everyone reads, the clock moves, and the cache is checked along the way and at the end.
fn stress(seed: u64, eviction: EvictionStrategy) {
    let clock = ManualClock::new();
    let cache: Cache<u64, u64> = Cache::new(
        CacheConfig {
            max_size: MAX_SIZE,
            ttl: Some(Duration::from_millis(TTL_MS)),
            eviction,
        },
        Arc::new(clock.clone()),
    );
    // the last version an owner has put (0: none), published before the put so a reader never sees a version above it
    let published: Arc<Vec<AtomicU64>> = Arc::new((0..KEYS).map(|_| AtomicU64::new(0)).collect());
    let stop = Arc::new(AtomicBool::new(false));
    let workers_left = Arc::new(AtomicUsize::new(THREADS as usize));
    let start = Arc::new(Barrier::new(THREADS as usize + 1));

    let ticker = {
        let clock = clock.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            let mut rng = Rng::new(seed ^ 0xC10C);
            while !stop.load(Ordering::Acquire) {
                clock.advance_ms(1 + rng.below(3));
                thread::yield_now();
            }
        })
    };

    let workers: Vec<_> = (0..THREADS)
        .map(|t| {
            let cache = cache.clone();
            let published = Arc::clone(&published);
            let workers_left = Arc::clone(&workers_left);
            let start = Arc::clone(&start);
            thread::spawn(move || {
                start.wait();
                work(seed, t, &cache, &published);
                workers_left.fetch_sub(1, Ordering::SeqCst);
            })
        })
        .collect();

    start.wait();
    let began = Instant::now();
    while workers_left.load(Ordering::SeqCst) > 0 {
        assert!(
            began.elapsed() < WATCHDOG,
            "seed {seed}: workers still running after {WATCHDOG:?}: a deadlock or a hang"
        );
        thread::sleep(Duration::from_millis(2));
    }
    stop.store(true, Ordering::Release);
    ticker.join().expect("ticker");
    for w in workers {
        w.join().expect("worker (see the assertion above)");
    }

    settle(seed, &clock, &cache);
}

/// The quiet end of a run: some entries have expired and some have not, and clean-up must take exactly the expired ones; then everything is expired.
fn settle(seed: u64, clock: &ManualClock, cache: &Cache<u64, u64>) {
    clock.advance_ms(TTL_MS / 2);
    let live = cache.live_len();
    let held = cache.len();
    assert!(held <= MAX_SIZE);
    assert_eq!(
        cache.clean_up(),
        held - live,
        "seed {seed}: clean-up missed an expired entry"
    );
    assert_eq!(
        cache.len(),
        live,
        "seed {seed}: clean-up left an expired entry"
    );

    clock.advance_ms(10 * TTL_MS);
    assert_eq!(cache.live_len(), 0);
    for key in 0..KEYS {
        assert_eq!(cache.get(&key), None, "seed {seed}: an expired key answers");
    }
    let rest = cache.len();
    assert_eq!(
        cache.clean_up(),
        rest,
        "seed {seed}: clean-up missed an expired key"
    );
    assert!(cache.is_empty());
}

#[test]
fn seeded_threads_keep_the_cache_within_its_size_and_never_answer_a_removed_or_expired_key_lru() {
    for seed in 1..=SEEDS {
        stress(seed, EvictionStrategy::Lru);
    }
}

#[test]
fn seeded_threads_keep_the_cache_within_its_size_and_never_answer_a_removed_or_expired_key_lfu() {
    for seed in 1..=SEEDS {
        stress(seed, EvictionStrategy::Lfu);
    }
}

#[test]
fn seeded_threads_keep_the_cache_within_its_size_and_never_answer_a_removed_or_expired_key_fifo() {
    for seed in 1..=SEEDS {
        stress(seed, EvictionStrategy::Fifo);
    }
}

/// Many threads ask for the same keys at once: each key's loader runs exactly once, and every caller gets its value. Nothing is evicted or expires
/// (the cache is big and has no time to live), so a second load of a key would be a broken single flight.
#[test]
fn concurrent_callers_of_one_key_run_its_loader_once() {
    const LOAD_KEYS: usize = 16;
    let cache: Cache<usize, u64> = Cache::new(
        CacheConfig {
            max_size: 1_000,
            ttl: None,
            eviction: EvictionStrategy::Lru,
        },
        Arc::new(ManualClock::new()),
    );
    let loads: Arc<Vec<AtomicUsize>> =
        Arc::new((0..LOAD_KEYS).map(|_| AtomicUsize::new(0)).collect());
    let start = Arc::new(Barrier::new(THREADS as usize));
    let handles: Vec<_> = (0..THREADS)
        .map(|t| {
            let cache = cache.clone();
            let loads = Arc::clone(&loads);
            let start = Arc::clone(&start);
            thread::spawn(move || {
                let mut rng = Rng::new(t + 7);
                start.wait();
                for _ in 0..LOAD_KEYS {
                    let key = usize::try_from(rng.below(LOAD_KEYS as u64)).expect("small key");
                    let loads = Arc::clone(&loads);
                    let got = smol::block_on(cache.get_or_load(key, || async move {
                        loads[key].fetch_add(1, Ordering::SeqCst);
                        thread::yield_now();
                        Ok::<_, ()>(key as u64 * 10)
                    }));
                    assert_eq!(got, Ok(key as u64 * 10));
                }
            })
        })
        .collect();
    for h in handles {
        h.join().expect("caller");
    }
    for (key, n) in loads.iter().enumerate() {
        // a key a caller asked for is loaded once; a key nobody drew is not loaded at all
        assert!(n.load(Ordering::SeqCst) <= 1, "key {key} was loaded twice");
    }
}

thread_local! {
    /// Set on the loading thread: its next put is held in the listener until the test lets it go.
    static PAUSE_ON_PUT: Cell<bool> = const { Cell::new(false) };
}

/// Holds the loading thread inside `on_put`, which runs after the put and before the load is finished.
struct PausingListener {
    paused: Mutex<mpsc::Sender<()>>,
    release: Mutex<mpsc::Receiver<()>>,
}

impl church_resilience::CacheListener<u64, u64> for PausingListener {
    fn on_put(&self, _key: &u64, _value: &u64) {
        if PAUSE_ON_PUT.with(|p| p.replace(false)) {
            let _ = self.paused.lock().expect("test lock").send(());
            let _ = self
                .release
                .lock()
                .expect("test lock")
                .recv_timeout(Duration::from_secs(1));
        }
    }
}

/// An immediately expiring value can force every follower to lead a replacement flight.
#[test]
fn joined_callers_reload_in_turn_when_each_value_expires() {
    use std::future::{Future, poll_fn};
    use std::task::{Context, Poll};

    let clock = ManualClock::new();
    let cache = Cache::new(
        CacheConfig {
            ttl: Some(Duration::ZERO),
            ..CacheConfig::default()
        },
        Arc::new(clock.clone()),
    );
    let ready = AtomicBool::new(false);
    let loads = AtomicUsize::new(0);
    let mut leader = std::pin::pin!(cache.get_or_load(7, || poll_fn(|_| {
        if ready.load(Ordering::SeqCst) {
            Poll::Ready(Ok::<_, ()>(0))
        } else {
            Poll::Pending
        }
    })));
    let mut first = std::pin::pin!(cache.get_or_load(7, || async {
        loads.fetch_add(1, Ordering::SeqCst);
        Ok::<_, ()>(1)
    }));
    let mut second = std::pin::pin!(cache.get_or_load(7, || async {
        loads.fetch_add(1, Ordering::SeqCst);
        Ok::<_, ()>(2)
    }));
    let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
    assert!(leader.as_mut().poll(&mut cx).is_pending());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    ready.store(true, Ordering::SeqCst);
    assert_eq!(leader.as_mut().poll(&mut cx), Poll::Ready(Ok(0)));
    clock.advance_ms(1); // zero TTL is normalized to 1 ms
    assert_eq!(first.as_mut().poll(&mut cx), Poll::Ready(Ok(1)));
    clock.advance_ms(1);
    assert_eq!(second.as_mut().poll(&mut cx), Poll::Ready(Ok(2)));
    assert_eq!(loads.load(Ordering::SeqCst), 2);
}

/// Two callers joining a removed load must share their replacement load as well.
#[test]
fn joined_callers_share_the_reload_after_removal() {
    use std::future::{Future, poll_fn};
    use std::task::{Context, Poll};

    let (paused_tx, paused_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let cache: Cache<u64, u64> = Cache::new(
        CacheConfig {
            ttl: None,
            ..CacheConfig::default()
        },
        Arc::new(ManualClock::new()),
    );
    cache.add_listener(Arc::new(PausingListener {
        paused: Mutex::new(paused_tx),
        release: Mutex::new(release_rx),
    }));
    let leader = {
        let cache = cache.clone();
        thread::spawn(move || {
            PAUSE_ON_PUT.with(|p| p.set(true));
            smol::block_on(cache.get_or_load(7, || async { Ok::<_, ()>(1) }))
        })
    };
    paused_rx.recv_timeout(WATCHDOG).expect("leader put");
    assert_eq!(cache.remove(&7), Some(1));
    let loads = AtomicUsize::new(0);
    let ready = AtomicBool::new(false);
    let loader = || {
        loads.fetch_add(1, Ordering::SeqCst);
        poll_fn(|_| {
            if ready.load(Ordering::SeqCst) {
                Poll::Ready(Ok::<_, ()>(2))
            } else {
                Poll::Pending
            }
        })
    };
    let mut first = std::pin::pin!(cache.get_or_load(7, loader));
    let mut second = std::pin::pin!(cache.get_or_load(7, loader));
    let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
    assert!(matches!(first.as_mut().poll(&mut cx), Poll::Pending));
    assert!(matches!(second.as_mut().poll(&mut cx), Poll::Pending));
    release_tx.send(()).expect("release leader");
    assert_eq!(leader.join().expect("leader"), Ok(1));
    assert!(matches!(first.as_mut().poll(&mut cx), Poll::Pending));
    assert!(matches!(second.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(
        loads.load(Ordering::SeqCst),
        1,
        "replacement load must be single-flight"
    );
    ready.store(true, Ordering::SeqCst);
    assert_eq!(first.as_mut().poll(&mut cx), Poll::Ready(Ok(2)));
    assert_eq!(second.as_mut().poll(&mut cx), Poll::Ready(Ok(2)));
    assert_eq!(cache.get(&7), Some(2));
}

/// A value that was removed is not handed out to a caller that asks after the removal. The loading caller has put its value and is held before its
/// load ends; the value is removed; a second caller then asks for the key. It must run its own loader, not join the first load and take its value.
#[test]
fn a_caller_that_asks_after_a_removal_does_not_join_a_load_that_put_the_removed_value() {
    let (paused_tx, paused_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let listener: Arc<dyn church_resilience::CacheListener<u64, u64>> = Arc::new(PausingListener {
        paused: Mutex::new(paused_tx),
        release: Mutex::new(release_rx),
    });
    let cache: Cache<u64, u64> = Cache::new(
        CacheConfig {
            max_size: 8,
            ttl: None,
            eviction: EvictionStrategy::Lru,
        },
        Arc::new(ManualClock::new()),
    );
    cache.add_listener(listener);
    let leader = {
        let cache = cache.clone();
        thread::spawn(move || {
            PAUSE_ON_PUT.with(|p| p.set(true));
            smol::block_on(cache.get_or_load(7, || async { Ok::<_, ()>(1) }))
        })
    };
    paused_rx.recv().expect("the leader's put is held");
    assert_eq!(cache.remove(&7), Some(1));

    let follower = {
        let cache = cache.clone();
        thread::spawn(move || smol::block_on(cache.get_or_load(7, || async { Ok::<_, ()>(2) })))
    };
    // long enough for the second caller to join the first load, if it is going to
    thread::sleep(Duration::from_millis(100));
    let _ = release_tx.send(());
    assert_eq!(leader.join().expect("leader"), Ok(1));
    assert_eq!(
        follower.join().expect("follower"),
        Ok(2),
        "the second caller was handed the value removed before it asked"
    );
    assert_eq!(cache.get(&7), Some(2));
}
