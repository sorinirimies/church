//! Transactional containers built on [`TVar`]: an optional value ([`TMVar`]), unbounded and bounded queues ([`TQueue`], [`TBQueue`]), a fixed array
//! ([`TArray`]), a map ([`TMap`]) and a set ([`TSet`]). Every operation takes a [`Tx`], so several containers, helpers and variables change together in one
//! transaction, and the ones that can have to wait (`take`, `read`, `push` on a full bounded queue) [`retry`](Tx::retry) so they sleep until a change.

use crate::{Abort, Stm, TVar, Tx, check};
use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{BuildHasher, Hash};
use std::sync::Arc;

/// A variable that holds a value or is empty: a mailbox for one item. `take` waits for a value, `put` waits for the box to be empty.
pub struct TMVar<T> {
    value: TVar<Option<T>>,
}

impl<T> Clone for TMVar<T> {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
        }
    }
}

impl<T: Clone + Send + Sync + 'static> TMVar<T> {
    /// A box holding `value`.
    #[must_use]
    pub fn new(value: T) -> Self {
        Self {
            value: TVar::new(Some(value)),
        }
    }

    /// An empty box.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            value: TVar::new(None),
        }
    }

    /// Take the value out, waiting while the box is empty.
    ///
    /// # Errors
    ///
    /// A retry while empty.
    pub fn take(&self, tx: &mut Tx) -> Stm<T> {
        let v = tx.read(&self.value)?.ok_or_else(Abort::retry)?;
        tx.write(&self.value, None);
        Ok(v)
    }

    /// Put a value in, waiting while the box is full.
    ///
    /// # Errors
    ///
    /// A retry while full.
    pub fn put(&self, tx: &mut Tx, value: T) -> Stm<()> {
        check(tx.read(&self.value)?.is_none())?;
        tx.write(&self.value, Some(value));
        Ok(())
    }

    /// Read the value without taking it, waiting while the box is empty.
    ///
    /// # Errors
    ///
    /// A retry while empty.
    pub fn read(&self, tx: &mut Tx) -> Stm<T> {
        tx.read(&self.value)?.ok_or_else(Abort::retry)
    }

    /// Take the value if there is one; never waits.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn try_take(&self, tx: &mut Tx) -> Stm<Option<T>> {
        let v = tx.read(&self.value)?;
        if v.is_some() {
            tx.write(&self.value, None);
        }
        Ok(v)
    }

    /// Put a value in if the box is empty; `false` when it was full. Never waits.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn try_put(&self, tx: &mut Tx, value: T) -> Stm<bool> {
        if tx.read(&self.value)?.is_some() {
            return Ok(false);
        }
        tx.write(&self.value, Some(value));
        Ok(true)
    }

    /// Whether the box is empty.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn is_empty(&self, tx: &mut Tx) -> Stm<bool> {
        Ok(tx.read(&self.value)?.is_none())
    }
}

/// An unbounded first-in first-out queue. `pop` waits while it is empty.
pub struct TQueue<T> {
    items: TVar<VecDeque<T>>,
}

impl<T> Clone for TQueue<T> {
    fn clone(&self) -> Self {
        Self {
            items: self.items.clone(),
        }
    }
}

impl<T: Clone + Send + Sync + 'static> Default for TQueue<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone + Send + Sync + 'static> TQueue<T> {
    /// An empty queue.
    #[must_use]
    pub fn new() -> Self {
        Self {
            items: TVar::new(VecDeque::new()),
        }
    }

    /// Add an item at the back.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn push(&self, tx: &mut Tx, item: T) -> Stm<()> {
        tx.modify(&self.items, |mut q| {
            q.push_back(item);
            q
        })
        .map(drop)
    }

    /// Put an item back at the front (undoing a `pop`).
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn push_front(&self, tx: &mut Tx, item: T) -> Stm<()> {
        tx.modify(&self.items, |mut q| {
            q.push_front(item);
            q
        })
        .map(drop)
    }

    /// Remove and return the item at the front, waiting while the queue is empty.
    ///
    /// # Errors
    ///
    /// A retry while empty.
    pub fn pop(&self, tx: &mut Tx) -> Stm<T> {
        let mut q = tx.read(&self.items)?;
        let item = q.pop_front().ok_or_else(Abort::retry)?;
        tx.write(&self.items, q);
        Ok(item)
    }

    /// Remove and return the item at the front if there is one; never waits.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn try_pop(&self, tx: &mut Tx) -> Stm<Option<T>> {
        let mut q = tx.read(&self.items)?;
        let item = q.pop_front();
        if item.is_some() {
            tx.write(&self.items, q);
        }
        Ok(item)
    }

    /// The item at the front without removing it, waiting while the queue is empty.
    ///
    /// # Errors
    ///
    /// A retry while empty.
    pub fn peek(&self, tx: &mut Tx) -> Stm<T> {
        tx.read(&self.items)?
            .front()
            .cloned()
            .ok_or_else(Abort::retry)
    }

    /// Remove and return every item, in order. Never waits.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn drain(&self, tx: &mut Tx) -> Stm<Vec<T>> {
        let q = tx.read(&self.items)?;
        tx.write(&self.items, VecDeque::new());
        Ok(q.into_iter().collect())
    }

    /// How many items are queued.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn len(&self, tx: &mut Tx) -> Stm<usize> {
        Ok(tx.read(&self.items)?.len())
    }

    /// Whether the queue is empty.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn is_empty(&self, tx: &mut Tx) -> Stm<bool> {
        Ok(tx.read(&self.items)?.is_empty())
    }
}

/// A first-in first-out queue with a capacity: `push` waits while it is full, `pop` while it is empty. The way to apply back-pressure.
pub struct TBQueue<T> {
    queue: TQueue<T>,
    capacity: usize,
}

impl<T> Clone for TBQueue<T> {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
            capacity: self.capacity,
        }
    }
}

impl<T: Clone + Send + Sync + 'static> TBQueue<T> {
    /// An empty queue holding at most `capacity` items (at least one).
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            queue: TQueue::new(),
            capacity: capacity.max(1),
        }
    }

    /// Add an item at the back, waiting while the queue is full.
    ///
    /// # Errors
    ///
    /// A retry while full.
    pub fn push(&self, tx: &mut Tx, item: T) -> Stm<()> {
        check(self.queue.len(tx)? < self.capacity)?;
        self.queue.push(tx, item)
    }

    /// Add an item if there is room; `false` when full. Never waits.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn try_push(&self, tx: &mut Tx, item: T) -> Stm<bool> {
        if self.queue.len(tx)? >= self.capacity {
            return Ok(false);
        }
        self.queue.push(tx, item)?;
        Ok(true)
    }

    /// Remove and return the item at the front, waiting while the queue is empty.
    ///
    /// # Errors
    ///
    /// A retry while empty.
    pub fn pop(&self, tx: &mut Tx) -> Stm<T> {
        self.queue.pop(tx)
    }

    /// Remove and return the item at the front if there is one; never waits.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn try_pop(&self, tx: &mut Tx) -> Stm<Option<T>> {
        self.queue.try_pop(tx)
    }

    /// How many items are queued.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn len(&self, tx: &mut Tx) -> Stm<usize> {
        self.queue.len(tx)
    }

    /// Whether the queue is empty.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn is_empty(&self, tx: &mut Tx) -> Stm<bool> {
        self.queue.is_empty(tx)
    }

    /// The most items it holds.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

/// A fixed-length array with one [`TVar`] per element: transactions on different indices do not conflict.
pub struct TArray<T> {
    cells: Arc<Vec<TVar<T>>>,
}

impl<T> Clone for TArray<T> {
    fn clone(&self) -> Self {
        Self {
            cells: Arc::clone(&self.cells),
        }
    }
}

impl<T: Clone + Send + Sync + 'static> TArray<T> {
    /// `len` elements, each `value`.
    #[must_use]
    pub fn new(len: usize, value: &T) -> Self {
        Self::from_fn(len, |_| value.clone())
    }

    /// An array whose element `i` is `f(i)`.
    #[must_use]
    pub fn from_fn(len: usize, mut f: impl FnMut(usize) -> T) -> Self {
        Self {
            cells: Arc::new((0..len).map(|i| TVar::new(f(i))).collect()),
        }
    }

    /// The length.
    #[must_use]
    pub fn len(&self) -> usize {
        self.cells.len()
    }

    /// Whether it has no elements.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.cells.is_empty()
    }

    /// Element `index`, or `None` past the end.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn get(&self, tx: &mut Tx, index: usize) -> Stm<Option<T>> {
        self.cells.get(index).map(|c| tx.read(c)).transpose()
    }

    /// Set element `index`; `false` past the end.
    pub fn set(&self, tx: &mut Tx, index: usize, value: T) -> bool {
        match self.cells.get(index) {
            Some(c) => {
                tx.write(c, value);
                true
            }
            None => false,
        }
    }

    /// Replace element `index` with `f` of it and return the new value; `None` past the end.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn modify(&self, tx: &mut Tx, index: usize, f: impl FnOnce(T) -> T) -> Stm<Option<T>> {
        self.cells.get(index).map(|c| tx.modify(c, f)).transpose()
    }

    /// Every element, in order, as one consistent snapshot.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn to_vec(&self, tx: &mut Tx) -> Stm<Vec<T>> {
        self.cells.iter().map(|c| tx.read(c)).collect()
    }
}

/// A map from keys to values that scales with the number of keys: the entries live in a fixed number of buckets, each its own [`TVar`], so a transaction
/// touching one key conflicts only with those touching a key in the same bucket.
pub struct TMap<K, V, S = RandomState> {
    buckets: Arc<Vec<TVar<HashMap<K, V>>>>,
    hasher: Arc<S>,
}

impl<K, V, S> Clone for TMap<K, V, S> {
    fn clone(&self) -> Self {
        Self {
            buckets: Arc::clone(&self.buckets),
            hasher: Arc::clone(&self.hasher),
        }
    }
}

impl<K, V> Default for TMap<K, V>
where
    K: Hash + Eq + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

const DEFAULT_BUCKETS: usize = 64;

impl<K, V> TMap<K, V>
where
    K: Hash + Eq + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    /// An empty map with the default number of buckets (64).
    #[must_use]
    pub fn new() -> Self {
        Self::with_buckets(DEFAULT_BUCKETS)
    }

    /// An empty map with `buckets` buckets (at least one): more buckets mean fewer false conflicts between different keys, and more work to read every entry.
    #[must_use]
    pub fn with_buckets(buckets: usize) -> Self {
        Self {
            buckets: Arc::new(
                (0..buckets.max(1))
                    .map(|_| TVar::new(HashMap::new()))
                    .collect(),
            ),
            hasher: Arc::new(RandomState::new()),
        }
    }
}

impl<K, V, S> TMap<K, V, S>
where
    K: Hash + Eq + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
    S: BuildHasher + Send + Sync + 'static,
{
    fn bucket(&self, key: &K) -> &TVar<HashMap<K, V>> {
        let h = self.hasher.hash_one(key);
        let n = self.buckets.len() as u64;
        &self.buckets[usize::try_from(h % n).unwrap_or(0)]
    }

    /// The value for `key`.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn get(&self, tx: &mut Tx, key: &K) -> Stm<Option<V>> {
        Ok(tx.read(self.bucket(key))?.get(key).cloned())
    }

    /// Whether `key` is present.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn contains_key(&self, tx: &mut Tx, key: &K) -> Stm<bool> {
        Ok(tx.read(self.bucket(key))?.contains_key(key))
    }

    /// Set `key` to `value` and return what it held.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn insert(&self, tx: &mut Tx, key: K, value: V) -> Stm<Option<V>> {
        let b = self.bucket(&key);
        let mut m = tx.read(b)?;
        let old = m.insert(key, value);
        tx.write(b, m);
        Ok(old)
    }

    /// Remove `key` and return what it held.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn remove(&self, tx: &mut Tx, key: &K) -> Stm<Option<V>> {
        let b = self.bucket(key);
        let mut m = tx.read(b)?;
        let old = m.remove(key);
        if old.is_some() {
            tx.write(b, m);
        }
        Ok(old)
    }

    /// Replace the value of `key` with `f` of it, when present; the new value.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn update(&self, tx: &mut Tx, key: &K, f: impl FnOnce(V) -> V) -> Stm<Option<V>> {
        let b = self.bucket(key);
        let mut m = tx.read(b)?;
        let Some(v) = m.remove(key) else {
            return Ok(None);
        };
        let new = f(v);
        m.insert(key.clone(), new.clone());
        tx.write(b, m);
        Ok(Some(new))
    }

    /// Wait until `key` is present and return its value.
    ///
    /// # Errors
    ///
    /// A retry while the key is absent.
    pub fn wait_for(&self, tx: &mut Tx, key: &K) -> Stm<V> {
        self.get(tx, key)?.ok_or_else(Abort::retry)
    }

    /// Every entry, as one consistent snapshot of all the buckets (so it conflicts with every writer: use it for inspection, not in a hot path).
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn entries(&self, tx: &mut Tx) -> Stm<Vec<(K, V)>> {
        let mut out = Vec::new();
        for b in self.buckets.iter() {
            out.extend(tx.read(b)?);
        }
        Ok(out)
    }

    /// How many entries there are (reads every bucket).
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn len(&self, tx: &mut Tx) -> Stm<usize> {
        let mut n = 0;
        for b in self.buckets.iter() {
            n += tx.read(b)?.len();
        }
        Ok(n)
    }

    /// Whether there are no entries (reads every bucket).
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn is_empty(&self, tx: &mut Tx) -> Stm<bool> {
        Ok(self.len(tx)? == 0)
    }
}

/// A set that scales with the number of elements, bucketed like [`TMap`].
pub struct TSet<T, S = RandomState> {
    map: TMap<T, (), S>,
}

impl<T, S> Clone for TSet<T, S> {
    fn clone(&self) -> Self {
        Self {
            map: self.map.clone(),
        }
    }
}

impl<T> Default for TSet<T>
where
    T: Hash + Eq + Clone + Send + Sync + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<T> TSet<T>
where
    T: Hash + Eq + Clone + Send + Sync + 'static,
{
    /// An empty set.
    #[must_use]
    pub fn new() -> Self {
        Self { map: TMap::new() }
    }
}

impl<T, S> TSet<T, S>
where
    T: Hash + Eq + Clone + Send + Sync + 'static,
    S: BuildHasher + Send + Sync + 'static,
{
    /// Add `item`; `true` when it was not there.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn insert(&self, tx: &mut Tx, item: T) -> Stm<bool> {
        Ok(self.map.insert(tx, item, ())?.is_none())
    }

    /// Remove `item`; `true` when it was there.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn remove(&self, tx: &mut Tx, item: &T) -> Stm<bool> {
        Ok(self.map.remove(tx, item)?.is_some())
    }

    /// Whether `item` is in the set.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn contains(&self, tx: &mut Tx, item: &T) -> Stm<bool> {
        self.map.contains_key(tx, item)
    }

    /// Every element, as one consistent snapshot.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn to_set(&self, tx: &mut Tx) -> Stm<HashSet<T>> {
        Ok(self.map.entries(tx)?.into_iter().map(|(k, ())| k).collect())
    }

    /// How many elements there are.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn len(&self, tx: &mut Tx) -> Stm<usize> {
        self.map.len(tx)
    }

    /// Whether the set is empty.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn is_empty(&self, tx: &mut Tx) -> Stm<bool> {
        self.map.is_empty(tx)
    }
}

macro_rules! opaque_debug {
    ($($ty:ident<$($p:ident),+> $(where $($b:tt)+)?),+ $(,)?) => {$(
        impl<$($p),+> std::fmt::Debug for $ty<$($p),+> {
            /// Shows the type only: reading the contents needs a transaction.
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct(stringify!($ty)).finish_non_exhaustive()
            }
        }
    )+};
}

opaque_debug!(TMVar<T>, TQueue<T>, TBQueue<T>, TArray<T>, TSet<T, S>);

impl<K, V, S> std::fmt::Debug for TMap<K, V, S> {
    /// Shows the type and its bucket count: reading the entries needs a transaction.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TMap")
            .field("buckets", &self.buckets.len())
            .finish_non_exhaustive()
    }
}
