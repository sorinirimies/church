//! Reference-model tests of the cache's eviction and expiry. The model is a plain list of entries with the rules written out: LRU evicts the least recently
//! used, LFU the least often used (ties: the least recently used), FIFO the first put. When the cache is full an expired entry goes first, the one put
//! first among them. The real [`Cache`] and the model run the same random operations, drawn from a seed; a failure names the seed and the step.

use church_resilience::{Cache, CacheConfig, EvictionStrategy, ManualClock};
use std::sync::Arc;
use std::time::Duration;

const KEYS: u64 = 10;
const STEPS: usize = 2_000;
const SEEDS: u64 = 200;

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

/// One entry of the model. Every put and every hit takes the next "use" number; only their order matters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Entry {
    key: u64,
    value: u32,
    /// The clock when it was put: its time to live counts from here.
    created: u64,
    /// The use number of its put: the order in which entries were put.
    born: u64,
    /// The use number of its last put or hit.
    last_use: u64,
    /// Hits since it was put.
    count: u64,
}

/// Whether `e` has lived out its time to live at `now`.
fn expired(ttl_ms: Option<u64>, now: u64, e: &Entry) -> bool {
    ttl_ms.is_some_and(|ttl| now - e.created >= ttl)
}

/// What the cache must do, written as plainly as possible.
#[derive(Debug)]
struct Model {
    strategy: EvictionStrategy,
    max: usize,
    ttl_ms: Option<u64>,
    now: u64,
    uses: u64,
    entries: Vec<Entry>,
    hits: u64,
    misses: u64,
    evictions: u64,
    /// Evictions of expired entries, whatever the reason. Not a cache statistic: it only shows that a run reached expiry.
    expired_evictions: u64,
}

/// What a run reached, to show that it exercised the paths worth checking.
#[derive(Debug, Default, Clone, Copy)]
struct Reached {
    hits: u64,
    evictions: u64,
    expired_evictions: u64,
}

impl Reached {
    fn plus(self, other: Self) -> Self {
        Self {
            hits: self.hits + other.hits,
            evictions: self.evictions + other.evictions,
            expired_evictions: self.expired_evictions + other.expired_evictions,
        }
    }
}

impl Model {
    fn new(strategy: EvictionStrategy, max: usize, ttl_ms: Option<u64>) -> Self {
        Self {
            strategy,
            max,
            ttl_ms,
            now: 0,
            uses: 0,
            entries: Vec::new(),
            hits: 0,
            misses: 0,
            evictions: 0,
            expired_evictions: 0,
        }
    }

    fn expired(&self, e: &Entry) -> bool {
        expired(self.ttl_ms, self.now, e)
    }

    fn position(&self, key: u64) -> Option<usize> {
        self.entries.iter().position(|e| e.key == key)
    }

    /// The entry the strategy picks from a full cache when none has expired.
    fn strategy_victim(&self) -> usize {
        let rank = |e: &Entry| match self.strategy {
            EvictionStrategy::Lru => (0, e.last_use),
            EvictionStrategy::Lfu => (e.count, e.last_use),
            EvictionStrategy::Fifo => (0, e.born),
        };
        (0..self.entries.len())
            .min_by_key(|&i| rank(&self.entries[i]))
            .expect("a full cache holds an entry")
    }

    fn put(&mut self, key: u64, value: u32) {
        if let Some(i) = self.position(key) {
            // replacing an entry is not an eviction, and the new entry starts again
            self.entries.remove(i);
        } else if self.entries.len() >= self.max {
            let expired_first = (0..self.entries.len())
                .filter(|&i| self.expired(&self.entries[i]))
                .min_by_key(|&i| self.entries[i].born);
            let victim = expired_first.unwrap_or_else(|| self.strategy_victim());
            if expired_first.is_some() {
                self.expired_evictions += 1;
            }
            self.entries.remove(victim);
            self.evictions += 1;
        }
        self.uses += 1;
        self.entries.push(Entry {
            key,
            value,
            created: self.now,
            born: self.uses,
            last_use: self.uses,
            count: 0,
        });
    }

    fn get(&mut self, key: u64) -> Option<u32> {
        let Some(i) = self.position(key) else {
            self.misses += 1;
            return None;
        };
        if self.expired(&self.entries[i]) {
            self.entries.remove(i);
            self.evictions += 1;
            self.expired_evictions += 1;
            self.misses += 1;
            return None;
        }
        self.uses += 1;
        self.hits += 1;
        let uses = self.uses;
        let e = &mut self.entries[i];
        e.last_use = uses;
        e.count += 1;
        Some(e.value)
    }

    /// Removes the entry even when it has expired: the value it held, if any.
    fn remove(&mut self, key: u64) -> Option<u32> {
        let i = self.position(key)?;
        Some(self.entries.remove(i).value)
    }

    fn contains(&self, key: u64) -> bool {
        self.position(key)
            .is_some_and(|i| !self.expired(&self.entries[i]))
    }

    fn live_keys(&self) -> Vec<u64> {
        let mut keys: Vec<u64> = self
            .entries
            .iter()
            .filter(|e| !self.expired(e))
            .map(|e| e.key)
            .collect();
        keys.sort_unstable();
        keys
    }

    /// Removes every expired entry; how many went.
    fn clean_up(&mut self) -> usize {
        let (ttl, now) = (self.ttl_ms, self.now);
        let before = self.entries.len();
        self.entries.retain(|e| !expired(ttl, now, e));
        let removed = before - self.entries.len();
        let removed_u64 = u64::try_from(removed).expect("a count fits in u64");
        self.evictions += removed_u64;
        self.expired_evictions += removed_u64;
        removed
    }

    fn clear(&mut self) {
        self.entries.clear();
    }

    fn reset_statistics(&mut self) {
        self.hits = 0;
        self.misses = 0;
        self.evictions = 0;
    }

    fn reached(&self) -> Reached {
        Reached {
            hits: self.hits,
            evictions: self.evictions,
            expired_evictions: self.expired_evictions,
        }
    }
}

/// Run `STEPS` random operations on a fresh cache and its model, checking each result and the state after every step.
fn run(seed: u64, strategy: EvictionStrategy) -> Reached {
    let mut rng = Rng::new(seed);
    let max = 1 + rng.below(6) as usize;
    let ttl_ms = (rng.below(3) > 0).then(|| 1 + rng.below(30));
    let clock = ManualClock::new();
    let cache: Cache<u64, u32> = Cache::new(
        CacheConfig {
            max_size: max,
            ttl: ttl_ms.map(Duration::from_millis),
            eviction: strategy,
        },
        Arc::new(clock.clone()),
    );
    let mut model = Model::new(strategy, max, ttl_ms);
    for step in 0..STEPS {
        let key = rng.below(KEYS);
        let value = rng.below(1_000) as u32;
        match rng.below(100) {
            0..35 => {
                model.put(key, value);
                cache.put(key, value);
            }
            35..65 => assert_eq!(
                cache.get(&key),
                model.get(key),
                "seed {seed} step {step}: get {key}"
            ),
            65..70 => assert_eq!(
                cache.remove(&key),
                model.remove(key),
                "seed {seed} step {step}: remove {key}"
            ),
            70..80 => {
                let ms = rng.below(12);
                model.now += ms;
                clock.advance_ms(ms);
            }
            80..82 => {
                model.clear();
                cache.clear();
            }
            82..85 => assert_eq!(
                cache.clean_up(),
                model.clean_up(),
                "seed {seed} step {step}: clean_up"
            ),
            85..87 => {
                model.reset_statistics();
                cache.reset_statistics();
            }
            _ => {}
        }
        check(&cache, &model, seed, step);
    }
    model.reached()
}

/// The state the cache shows must be the model's: counters, sizes, live keys, and membership of every key.
fn check(cache: &Cache<u64, u32>, model: &Model, seed: u64, step: usize) {
    let stats = cache.statistics();
    assert_eq!(
        (stats.hits, stats.misses, stats.evictions, stats.size),
        (
            model.hits,
            model.misses,
            model.evictions,
            model.entries.len()
        ),
        "seed {seed} step {step}: counters"
    );
    assert_eq!(
        cache.len(),
        model.entries.len(),
        "seed {seed} step {step}: len"
    );
    let mut keys = cache.keys();
    keys.sort_unstable();
    assert_eq!(keys, model.live_keys(), "seed {seed} step {step}: keys");
    assert_eq!(
        cache.live_len(),
        keys.len(),
        "seed {seed} step {step}: live_len"
    );
    for key in 0..KEYS {
        assert_eq!(
            cache.contains_key(&key),
            model.contains(key),
            "seed {seed} step {step}: contains {key}"
        );
    }
}

fn check_strategy(strategy: EvictionStrategy) {
    let reached = (1..=SEEDS)
        .map(|seed| run(seed, strategy))
        .fold(Reached::default(), Reached::plus);
    assert!(
        reached.hits > 0 && reached.evictions > 0 && reached.expired_evictions > 0,
        "{strategy:?}: the runs must reach hits, evictions and expiry, got {reached:?}"
    );
}

#[test]
fn lru_matches_the_model_over_seeded_operations() {
    check_strategy(EvictionStrategy::Lru);
}

#[test]
fn lfu_matches_the_model_over_seeded_operations() {
    check_strategy(EvictionStrategy::Lfu);
}

#[test]
fn fifo_matches_the_model_over_seeded_operations() {
    check_strategy(EvictionStrategy::Fifo);
}
