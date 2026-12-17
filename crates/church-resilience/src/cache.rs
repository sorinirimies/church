//! A cache with a time to live, a size limit with LRU, LFU or FIFO eviction, listeners, statistics and a **single-flight** loader: when many callers miss the same key at once,
//! one runs the loader and the others wait for its answer when the value remains cached. Ported from the Kotlin `Cache` and `LoadingCache`.
//!
//! The state is one structure behind a short `Mutex` that is never held across an `.await` (STM would copy the whole map on every read, and a cache needs neither multi-variable
//! atomicity nor waiting). Every operation but loading is therefore a plain synchronous call.

use crate::clock::SharedClock;
use crate::sync::{Box, HashMap, Mutex, Vec, isolate, lock, vec};
use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use async_lock::OnceCell;
use core::future::Future;
use core::hash::Hash;
use core::pin::Pin;
use core::time::Duration;

/// Which entry goes when the cache is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EvictionStrategy {
    /// The one used least recently.
    #[default]
    Lru,
    /// The one used least often (the oldest of those).
    Lfu,
    /// The one added first, however often it was used.
    Fifo,
}

/// Why an entry left the cache without being asked to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvictionReason {
    /// The cache was full.
    Size,
    /// Its time to live ran out.
    Expired,
}

/// Settings of a [`Cache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheConfig {
    /// The most entries held (at least 1).
    pub max_size: usize,
    /// How long an entry lives after it was put; `None` keeps it until it is evicted.
    pub ttl: Option<Duration>,
    /// What goes when the cache is full.
    pub eviction: EvictionStrategy,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            max_size: 100,
            ttl: Some(Duration::from_secs(300)),
            eviction: EvictionStrategy::Lru,
        }
    }
}

/// Counters of a cache.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct CacheStatistics {
    /// Lookups that found a live entry.
    pub hits: u64,
    /// Lookups that did not.
    pub misses: u64,
    /// Entries removed because the cache was full or they expired.
    pub evictions: u64,
    /// Entries held now (some may have expired but not been noticed yet).
    pub size: usize,
    /// `hits / (hits + misses)`, or 0 with no lookups.
    pub hit_rate: f64,
    /// `1 - hit_rate` once there has been a lookup, else 0.
    pub miss_rate: f64,
    /// `size / max_size`.
    pub utilization: f64,
}

/// Told about what happens to a cache. Every method has an empty default. A listener runs on the thread that made the change, after it; a panic in it is contained.
pub trait CacheListener<K, V>: Send + Sync {
    /// An entry was put.
    fn on_put(&self, _key: &K, _value: &V) {}
    /// An entry was removed by a call.
    fn on_remove(&self, _key: &K, _value: &V) {}
    /// An entry was evicted.
    fn on_eviction(&self, _key: &K, _value: &V, _reason: EvictionReason) {}
    /// The cache was cleared.
    fn on_clear(&self) {}
}

struct Entry<V> {
    value: V,
    created_ms: u64,
    /// Where it stands in the eviction index.
    rank: (u64, u64),
    /// The tick it was put at: its key in the age index.
    born: u64,
    count: u64,
}

struct Inner<K, V> {
    entries: HashMap<K, Entry<V>>,
    /// The eviction order: the smallest key is evicted first. Keys are `(primary, tick)`; a tick is never reused, so a key is never shared.
    index: BTreeMap<(u64, u64), K>,
    /// The entries by the tick they were put at, oldest first. Every entry lives equally long, so the oldest is the first to expire: finding an
    /// expired entry is a look at the front, not a walk over the whole cache.
    by_age: BTreeMap<u64, K>,
    tick: u64,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl<K: Hash + Eq, V> Inner<K, V> {
    /// Take an entry out, and out of both indexes.
    fn take(&mut self, key: &K) -> Option<Entry<V>> {
        let e = self.entries.remove(key)?;
        self.index.remove(&e.rank);
        self.by_age.remove(&e.born);
        Some(e)
    }
}

type Listeners<K, V> = Arc<[Arc<dyn CacheListener<K, V>>]>;

enum Event<K, V> {
    Put(K, V),
    Remove(K, V),
    Evict(K, V, EvictionReason),
    Clear,
}

/// A cache. Cheap to clone: clones share the same entries.
pub struct Cache<K, V> {
    config: CacheConfig,
    clock: SharedClock,
    inner: Arc<Mutex<Inner<K, V>>>,
    listeners: Arc<Mutex<Listeners<K, V>>>,
    loading: Arc<Mutex<HashMap<K, Arc<OnceCell<V>>>>>,
}

impl<K, V> Clone for Cache<K, V> {
    fn clone(&self) -> Self {
        Self {
            config: self.config,
            clock: Arc::clone(&self.clock),
            inner: Arc::clone(&self.inner),
            listeners: Arc::clone(&self.listeners),
            loading: Arc::clone(&self.loading),
        }
    }
}

impl<K, V> core::fmt::Debug for Cache<K, V> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Cache")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<K, V> Cache<K, V>
where
    K: Hash + Eq + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    /// An empty cache.
    #[must_use]
    pub fn new(config: CacheConfig, clock: SharedClock) -> Self {
        Self {
            config: CacheConfig {
                max_size: config.max_size.max(1),
                ttl: config.ttl.map(|t| t.max(Duration::from_millis(1))),
                ..config
            },
            clock,
            inner: Arc::new(Mutex::new(Inner {
                entries: HashMap::new(),
                index: BTreeMap::new(),
                by_age: BTreeMap::new(),
                tick: 0,
                hits: 0,
                misses: 0,
                evictions: 0,
            })),
            listeners: Arc::new(Mutex::new(Arc::from([]))),
            loading: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn expired(&self, e: &Entry<V>, now: u64) -> bool {
        self.config.ttl.is_some_and(|t| {
            now.saturating_sub(e.created_ms) >= u64::try_from(t.as_millis()).unwrap_or(u64::MAX)
        })
    }

    /// The key of the oldest entry, when it has expired (then it is the one to go first; when it has not, nothing has).
    fn oldest_if_expired(&self, s: &Inner<K, V>, now: u64) -> Option<K> {
        let (_, key) = s.by_age.first_key_value()?;
        s.entries
            .get(key)
            .is_some_and(|e| self.expired(e, now))
            .then(|| key.clone())
    }

    /// The live value for `key`, without counting a lookup or renewing the entry.
    fn peek(&self, key: &K) -> Option<V> {
        let s = lock(&self.inner);
        let now = self.clock.now_ms();
        s.entries
            .get(key)
            .filter(|e| !self.expired(e, now))
            .map(|e| e.value.clone())
    }

    /// Tell the listeners what happened, each isolated from the others' panics.
    fn notify(&self, events: Vec<Event<K, V>>) {
        if events.is_empty() {
            return;
        }
        let all = Arc::clone(&lock(&self.listeners));
        for event in &events {
            for l in all.iter() {
                isolate(|| match event {
                    Event::Put(k, v) => l.on_put(k, v),
                    Event::Remove(k, v) => l.on_remove(k, v),
                    Event::Evict(k, v, why) => l.on_eviction(k, v, *why),
                    Event::Clear => l.on_clear(),
                });
            }
        }
    }

    /// Add a listener.
    pub fn add_listener(&self, listener: Arc<dyn CacheListener<K, V>>) {
        let mut all = lock(&self.listeners);
        *all = all
            .iter()
            .cloned()
            .chain(core::iter::once(listener))
            .collect();
    }

    /// Remove a listener that was added (compared by identity); `false` when it was not there.
    pub fn remove_listener(&self, listener: &Arc<dyn CacheListener<K, V>>) -> bool {
        let mut all = lock(&self.listeners);
        if !all.iter().any(|l| Arc::ptr_eq(l, listener)) {
            return false;
        }
        *all = all
            .iter()
            .filter(|l| !Arc::ptr_eq(l, listener))
            .cloned()
            .collect();
        true
    }

    fn rank_for(&self, tick: u64, count: u64) -> (u64, u64) {
        match self.config.eviction {
            EvictionStrategy::Lfu => (count, tick),
            EvictionStrategy::Lru | EvictionStrategy::Fifo => (0, tick),
        }
    }

    /// The value for `key` if it is there and has not expired; counts a hit or a miss. A hit renews the entry for LRU and counts for LFU.
    #[must_use]
    pub fn get(&self, key: &K) -> Option<V> {
        let mut events = Vec::new();
        let found = {
            let mut guard = lock(&self.inner);
            // the clock is read under the lock: the times the entries were put at then follow the order of the expiry index
            let now = self.clock.now_ms();
            // the fields apart, so the entry is looked up once and the counters beside it can still be written
            let s = &mut *guard;
            match s.entries.get_mut(key) {
                None => {
                    s.misses += 1;
                    None
                }
                Some(e) if self.expired(e, now) => {
                    if let Some(e) = s.take(key) {
                        s.evictions += 1;
                        events.push(Event::Evict(key.clone(), e.value, EvictionReason::Expired));
                    }
                    s.misses += 1;
                    None
                }
                Some(e) => {
                    s.hits += 1;
                    s.tick += 1;
                    let old_rank = e.rank;
                    e.count += 1;
                    match self.config.eviction {
                        EvictionStrategy::Fifo => {}
                        EvictionStrategy::Lfu => e.rank = (e.count, s.tick),
                        EvictionStrategy::Lru => e.rank = (0, s.tick),
                    }
                    if old_rank != e.rank
                        && let Some(k) = s.index.remove(&old_rank)
                    {
                        s.index.insert(e.rank, k);
                    }
                    Some(e.value.clone())
                }
            }
        };
        self.notify(events);
        found
    }

    /// Put `value` under `key`, replacing what was there. When the cache is full an expired entry goes first, else the one the eviction strategy picks.
    pub fn put(&self, key: K, value: V) {
        let mut events = Vec::new();
        {
            let mut s = lock(&self.inner);
            // read under the lock, as in `get`: an entry put later never carries an earlier time than one before it in the expiry order
            let now = self.clock.now_ms();
            // replacing a key removes the old entry from the index first
            if s.take(&key).is_none() && s.entries.len() >= self.config.max_size {
                let (victim, reason) = match self.oldest_if_expired(&s, now) {
                    Some(k) => (Some(k), EvictionReason::Expired),
                    None => (
                        s.index.first_key_value().map(|(_, k)| k.clone()),
                        EvictionReason::Size,
                    ),
                };
                if let Some(k) = victim
                    && let Some(e) = s.take(&k)
                {
                    s.evictions += 1;
                    events.push(Event::Evict(k, e.value, reason));
                }
            }
            s.tick += 1;
            let born = s.tick;
            let rank = self.rank_for(born, 0);
            s.index.insert(rank, key.clone());
            s.by_age.insert(born, key.clone());
            s.entries.insert(
                key.clone(),
                Entry {
                    value: value.clone(),
                    created_ms: now,
                    rank,
                    born,
                    count: 0,
                },
            );
        }
        events.push(Event::Put(key, value));
        self.notify(events);
    }

    /// Remove `key`; the value it held, if any (even an expired one).
    pub fn remove(&self, key: &K) -> Option<V> {
        let removed = {
            let mut s = lock(&self.inner);
            s.take(key).map(|e| e.value)
        };
        if let Some(v) = &removed {
            self.notify(vec![Event::Remove(key.clone(), v.clone())]);
        }
        removed
    }

    /// Remove `key` and say nothing about its value.
    pub fn invalidate(&self, key: &K) {
        let _ = self.remove(key);
    }

    /// Remove every key in `keys`.
    pub fn invalidate_all<'a>(&self, keys: impl IntoIterator<Item = &'a K>)
    where
        K: 'a,
    {
        for k in keys {
            self.invalidate(k);
        }
    }

    /// Remove everything.
    pub fn clear(&self) {
        {
            let mut s = lock(&self.inner);
            s.entries.clear();
            s.index.clear();
            s.by_age.clear();
        }
        self.notify(vec![Event::Clear]);
    }

    /// How many entries are held (expired ones that have not been noticed count).
    #[must_use]
    pub fn len(&self) -> usize {
        lock(&self.inner).entries.len()
    }

    /// Whether the cache holds nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether a live entry exists for `key`. Does not count as a lookup and does not renew the entry.
    #[must_use]
    pub fn contains_key(&self, key: &K) -> bool {
        let s = lock(&self.inner);
        let now = self.clock.now_ms();
        s.entries.get(key).is_some_and(|e| !self.expired(e, now))
    }

    /// The keys of live entries.
    #[must_use]
    pub fn keys(&self) -> Vec<K> {
        let s = lock(&self.inner);
        let now = self.clock.now_ms();
        s.entries
            .iter()
            .filter(|(_, e)| !self.expired(e, now))
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// How many live entries there are.
    #[must_use]
    pub fn live_len(&self) -> usize {
        self.keys().len()
    }

    /// Remove every expired entry now; how many went. (Expired entries are otherwise removed when looked at or when room is needed.)
    pub fn clean_up(&self) -> usize {
        let mut events = Vec::new();
        {
            let mut s = lock(&self.inner);
            let now = self.clock.now_ms();
            // oldest first, stopping at the first entry that is still alive
            while let Some(k) = self.oldest_if_expired(&s, now) {
                if let Some(e) = s.take(&k) {
                    s.evictions += 1;
                    events.push(Event::Evict(k, e.value, EvictionReason::Expired));
                }
            }
        }
        let n = events.len();
        self.notify(events);
        n
    }

    /// The counters.
    #[must_use]
    pub fn statistics(&self) -> CacheStatistics {
        let s = lock(&self.inner);
        let lookups = s.hits + s.misses;
        let hit_rate = if lookups == 0 {
            0.0
        } else {
            s.hits as f64 / lookups as f64
        };
        CacheStatistics {
            hits: s.hits,
            misses: s.misses,
            evictions: s.evictions,
            size: s.entries.len(),
            hit_rate,
            miss_rate: if lookups == 0 { 0.0 } else { 1.0 - hit_rate },
            utilization: s.entries.len() as f64 / self.config.max_size as f64,
        }
    }

    /// Set the counters back to zero (the entries stay).
    pub fn reset_statistics(&self) {
        let mut s = lock(&self.inner);
        s.hits = 0;
        s.misses = 0;
        s.evictions = 0;
    }

    /// The cached value, or else load it. **Single flight:** if several callers miss the same key together, one runs its `loader` and the others wait for that answer, so
    /// the source is asked once if the value remains cached. A failed load is not cached and does not stop a waiting caller from trying its own loader. A caller that is dropped
    /// while it loads hands the load to the next one waiting, and leaves nothing behind when no one is.
    ///
    /// If a joined value has expired or been removed before a follower checks it, the follower joins a replacement flight. If each replacement also
    /// disappears immediately, every follower can load in turn. TTL zero is clamped to 1 ms; choose a TTL long enough for followers to observe the value.
    ///
    /// # Errors
    ///
    /// The loader's error.
    pub async fn get_or_load<E, F, Fut>(&self, key: K, loader: F) -> Result<V, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<V, E>>,
    {
        if let Some(v) = self.get(&key) {
            return Ok(v);
        }
        // A follower retains its loader until it leads a flight of its own.
        let mut pending = Some(loader);
        loop {
            // Ends the flight when this caller is done with it, however it ends (an answer, an error, a drop).
            let flight = Flight {
                flights: &self.loading,
                key: &key,
                cell: Some(Arc::clone(
                    lock(&self.loading)
                        .entry(key.clone())
                        .or_insert_with(|| Arc::new(OnceCell::new())),
                )),
            };
            let mut led = false;
            let outcome = {
                let (led_slot, pending_slot, key_ref) = (&mut led, &mut pending, &key);
                flight
                    .cell()
                    .get_or_try_init(move || async move {
                        *led_slot = true;
                        // Another flight may have landed between the miss and joining this one.
                        if let Some(v) = self.peek(key_ref) {
                            return Ok(v);
                        }
                        let load = pending_slot.take().expect("the leader holds the loader");
                        let v = load().await?;
                        self.put(key_ref.clone(), v.clone());
                        Ok(v)
                    })
                    .await
                    .cloned()
            };
            drop(flight);
            match outcome {
                // The joined value may have been removed. Join a new flight instead of each
                // follower independently loading the same key again.
                Ok(_) if !led => {
                    if let Some(v) = self.peek(&key) {
                        return Ok(v);
                    }
                }
                outcome => return outcome,
            }
        }
    }
}

/// One caller's share of a single-flight load.
struct Flight<'a, K: Hash + Eq, V> {
    flights: &'a Mutex<HashMap<K, Arc<OnceCell<V>>>>,
    key: &'a K,
    cell: Option<Arc<OnceCell<V>>>,
}

impl<K: Hash + Eq, V> Flight<'_, K, V> {
    fn cell(&self) -> &OnceCell<V> {
        self.cell
            .as_deref()
            .expect("a flight holds its cell until it is dropped")
    }
}

impl<K: Hash + Eq, V> Drop for Flight<'_, K, V> {
    /// Forget the cell when the load is done, or when this caller was the last one interested in it (a cancelled load no one else waits for). A cell
    /// that others still wait on stays: one of them runs its loader next.
    fn drop(&mut self) {
        let mut flights = lock(self.flights);
        let Some(cell) = self.cell.take() else { return };
        // the handles are taken and given back under this lock, so the count is exact: the map's and this one
        let last = Arc::strong_count(&cell) == 2;
        if (cell.is_initialized() || last)
            && flights.get(self.key).is_some_and(|c| Arc::ptr_eq(c, &cell))
        {
            flights.remove(self.key);
        }
        drop(cell);
    }
}

type Loader<K, V, E> =
    Arc<dyn Fn(K) -> Pin<Box<dyn Future<Output = Result<V, E>> + Send>> + Send + Sync>;

/// A cache that knows how to load what it lacks.
pub struct LoadingCache<K, V, E> {
    cache: Cache<K, V>,
    loader: Loader<K, V, E>,
}

impl<K, V, E> Clone for LoadingCache<K, V, E> {
    fn clone(&self) -> Self {
        Self {
            cache: self.cache.clone(),
            loader: Arc::clone(&self.loader),
        }
    }
}

impl<K, V, E> core::fmt::Debug for LoadingCache<K, V, E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("LoadingCache")
            .field("cache", &self.cache)
            .finish_non_exhaustive()
    }
}

impl<K, V, E> LoadingCache<K, V, E>
where
    K: Hash + Eq + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
    E: 'static,
{
    /// A loading cache that calls `loader(key)` on a miss (single flight, as [`Cache::get_or_load`]).
    pub fn new<F, Fut>(config: CacheConfig, clock: SharedClock, loader: F) -> Self
    where
        F: Fn(K) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<V, E>> + Send + 'static,
    {
        Self {
            cache: Cache::new(config, clock),
            loader: Arc::new(move |k| Box::pin(loader(k))),
        }
    }

    /// The value for `key`, loaded if it is not cached.
    ///
    /// # Errors
    ///
    /// The loader's error.
    pub async fn get(&self, key: K) -> Result<V, E> {
        let loader = Arc::clone(&self.loader);
        let k = key.clone();
        self.cache.get_or_load(key, move || loader(k)).await
    }

    /// Load `key` again whether or not it is cached, and replace what was cached when that succeeds.
    ///
    /// # Errors
    ///
    /// The loader's error (the cached value stays).
    pub async fn refresh(&self, key: K) -> Result<V, E> {
        let v = (self.loader)(key.clone()).await?;
        self.cache.put(key, v.clone());
        Ok(v)
    }

    /// The underlying cache: put, remove, statistics, listeners.
    #[must_use]
    pub fn cache(&self) -> &Cache<K, V> {
        &self.cache
    }
}
