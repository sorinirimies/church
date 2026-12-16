//! Transactional containers built on [`TVar`]: an optional value ([`TMVar`]), unbounded and bounded queues ([`TQueue`], [`TBQueue`]), a fixed array
//! ([`TArray`]), a map ([`TMap`]) and a set ([`TSet`]). Every operation takes a [`Tx`], so several containers, helpers and variables change together in one
//! transaction, and the ones that can have to wait (`take`, `read`, `push` on a full bounded queue) [`retry`](Tx::retry) so they sleep until a change.

use crate::map::{HashMap, HashSet, RandomState};
use crate::{Abort, Stm, TVar, Tx, check};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::borrow::Borrow;
use core::hash::{BuildHasher, Hash};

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

/// One item of a [`List`] and the items behind it.
struct Node<T> {
    item: T,
    next: Option<Arc<Node<T>>>,
}

impl<T> Drop for Node<T> {
    /// Drop the nodes behind this one in a loop: the default would recurse once per item and overflow the stack on a long queue.
    fn drop(&mut self) {
        let mut next = self.next.take();
        while let Some(node) = next {
            match Arc::try_unwrap(node) {
                Ok(mut alone) => next = alone.next.take(),
                // someone else still holds the rest
                Err(_) => break,
            }
        }
    }
}

/// A persistent stack: adding and removing at the head makes a new list that shares the rest, so a copy costs nothing and a transaction that changes it does
/// not copy the items.
struct List<T> {
    head: Option<Arc<Node<T>>>,
    len: usize,
}

impl<T> Clone for List<T> {
    fn clone(&self) -> Self {
        Self {
            head: self.head.clone(),
            len: self.len,
        }
    }
}

impl<T: Clone> List<T> {
    const fn new() -> Self {
        Self { head: None, len: 0 }
    }

    fn push(&mut self, item: T) {
        self.head = Some(Arc::new(Node {
            item,
            next: self.head.take(),
        }));
        self.len += 1;
    }

    fn pop(&mut self) -> Option<T> {
        let node = self.head.take()?;
        self.head.clone_from(&node.next);
        self.len -= 1;
        Some(node.item.clone())
    }

    /// The items, head first.
    fn iter(&self) -> impl Iterator<Item = &T> {
        core::iter::successors(self.head.as_deref(), |n| n.next.as_deref()).map(|n| &n.item)
    }

    fn reversed(&self) -> Self {
        let mut out = Self::new();
        for item in self.iter() {
            out.push(item.clone());
        }
        out
    }
}

/// An unbounded first-in first-out queue. `pop` waits while it is empty.
///
/// Two lists, each in its own variable: items are pushed onto the back list and popped from the front one, and the back is turned over into the front when
/// the front runs out. So a `push` and a `pop` are constant time (the turning over is paid once per item), no operation copies the queue, and pushers do not
/// conflict with poppers while the front has items.
pub struct TQueue<T> {
    /// The items to pop, next first.
    front: TVar<List<T>>,
    /// The items pushed since, newest first.
    back: TVar<List<T>>,
}

impl<T> Clone for TQueue<T> {
    fn clone(&self) -> Self {
        Self {
            front: self.front.clone(),
            back: self.back.clone(),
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
            front: TVar::new(List::new()),
            back: TVar::new(List::new()),
        }
    }

    /// Add an item at the back.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn push(&self, tx: &mut Tx, item: T) -> Stm<()> {
        tx.modify(&self.back, |mut list| {
            list.push(item);
            list
        })
        .map(drop)
    }

    /// Put an item back at the front (undoing a `pop`).
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn push_front(&self, tx: &mut Tx, item: T) -> Stm<()> {
        tx.modify(&self.front, |mut list| {
            list.push(item);
            list
        })
        .map(drop)
    }

    /// The front list, refilled from the back when it has run out (which empties the back). Empty only when the whole queue is.
    fn refilled_front(&self, tx: &mut Tx) -> Stm<List<T>> {
        let front = tx.read(&self.front)?;
        if front.len > 0 {
            return Ok(front);
        }
        let back = tx.read(&self.back)?;
        if back.len == 0 {
            return Ok(front);
        }
        tx.write(&self.back, List::new());
        Ok(back.reversed())
    }

    /// Remove and return the item at the front, waiting while the queue is empty.
    ///
    /// # Errors
    ///
    /// A retry while empty.
    pub fn pop(&self, tx: &mut Tx) -> Stm<T> {
        self.try_pop(tx)?.ok_or_else(Abort::retry)
    }

    /// Remove and return the item at the front if there is one; never waits.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn try_pop(&self, tx: &mut Tx) -> Stm<Option<T>> {
        let mut front = self.refilled_front(tx)?;
        let item = front.pop();
        if item.is_some() {
            tx.write(&self.front, front);
        }
        Ok(item)
    }

    /// The item at the front without removing it, waiting while the queue is empty.
    ///
    /// # Errors
    ///
    /// A retry while empty.
    pub fn peek(&self, tx: &mut Tx) -> Stm<T> {
        let front = self.refilled_front(tx)?;
        let item = front.iter().next().cloned().ok_or_else(Abort::retry)?;
        // keep the refill, so looking twice does not turn the back over twice
        tx.write(&self.front, front);
        Ok(item)
    }

    /// Every item, in order, without removing any. Never waits.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn snapshot(&self, tx: &mut Tx) -> Stm<Vec<T>> {
        let (front, back) = (tx.read(&self.front)?, tx.read(&self.back)?);
        let mut items: Vec<T> = front.iter().cloned().collect();
        let pushed = items.len();
        items.extend(back.iter().cloned());
        items[pushed..].reverse();
        Ok(items)
    }

    /// Remove and return every item, in order. Never waits.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn drain(&self, tx: &mut Tx) -> Stm<Vec<T>> {
        let (front, back) = (tx.read(&self.front)?, tx.read(&self.back)?);
        let mut items: Vec<T> = front.iter().cloned().collect();
        let pushed = items.len();
        items.extend(back.iter().cloned());
        items[pushed..].reverse();
        if front.len > 0 {
            tx.write(&self.front, List::new());
        }
        if back.len > 0 {
            tx.write(&self.back, List::new());
        }
        Ok(items)
    }

    /// How many items are queued.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn len(&self, tx: &mut Tx) -> Stm<usize> {
        Ok(tx.read(&self.front)?.len + tx.read(&self.back)?.len)
    }

    /// Whether the queue is empty.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn is_empty(&self, tx: &mut Tx) -> Stm<bool> {
        Ok(self.len(tx)? == 0)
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

/// Which keys a bucket holds, and the variable of each.
type Index<K, V> = Arc<HashMap<K, TVar<V>>>;

/// A map from keys to values with one [`TVar`] per key. Reading or changing the value of a key touches that key's variable only: transactions on different
/// keys do not conflict and nothing is copied. Which keys exist is kept in buckets, each its own variable: adding or removing a key
/// copies its bucket's list of keys (not the values) and conflicts with others adding to, removing from or looking up an absent key in the same bucket.
///
/// The number of buckets **grows**: it doubles when a bucket fills up (more than 8 keys) and the map holds more than two keys per bucket, so the cost of adding a key stays
/// flat however large the map gets. The table of buckets is itself one variable that every operation reads and only a doubling writes, so doubling is one transaction that
/// conflicts with the operations running at that moment and with none after it.
pub struct TMap<K, V, S = RandomState> {
    table: Arc<TVar<Table<K, V>>>,
    hasher: Arc<S>,
}

/// The buckets of a [`TMap`] at one moment.
type Table<K, V> = Arc<Vec<TVar<Index<K, V>>>>;

/// A bucket that holds more keys than this asks the map to grow (if it is crowded overall).
const GROW_AT: usize = 8;

/// The most buckets a map grows to (about a million); beyond it buckets simply get longer.
const MAX_BUCKETS: usize = 1 << 20;

impl<K, V, S> Clone for TMap<K, V, S> {
    fn clone(&self) -> Self {
        Self {
            table: Arc::clone(&self.table),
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

    /// An empty map that starts with `buckets` buckets (at least one) and grows from there: more buckets mean cheaper and less contended adding and removing of keys, and more
    /// work to read every entry. Starting large avoids the doublings of a map you know will be big.
    #[must_use]
    pub fn with_buckets(buckets: usize) -> Self {
        let table: Table<K, V> = Arc::new(
            (0..buckets.max(1))
                .map(|_| TVar::new(Index::default()))
                .collect(),
        );
        Self {
            table: Arc::new(TVar::new(table)),
            hasher: Arc::new(RandomState::default()),
        }
    }
}

impl<K, V, S> TMap<K, V, S>
where
    K: Hash + Eq + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
    S: BuildHasher + Send + Sync + 'static,
{
    /// The bucket of `key` in `table`.
    fn pick<'t, Q>(&self, table: &'t Table<K, V>, key: &Q) -> &'t TVar<Index<K, V>>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let h = self.hasher.hash_one(key);
        let n = table.len() as u64;
        &table[usize::try_from(h % n).unwrap_or(0)]
    }

    /// The variable of `key`, if the key is present.
    fn var<Q>(&self, tx: &mut Tx, key: &Q) -> Stm<Option<TVar<V>>>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let table = tx.read(&self.table)?;
        Ok(tx.read(self.pick(&table, key))?.get(key).cloned())
    }

    /// Double the buckets if the map is crowded (more than two keys per bucket on average). Reads every bucket, so it conflicts with everything running: it is only
    /// asked for when one bucket has just overflowed, which is rare.
    fn grow_if_crowded(&self, tx: &mut Tx, table: &Table<K, V>) -> Stm<()> {
        if table.len() >= MAX_BUCKETS {
            return Ok(());
        }
        let mut all = Vec::new();
        for bucket in table.iter() {
            all.push(tx.read(bucket)?);
        }
        let total: usize = all.iter().map(|i| i.len()).sum();
        if total <= 2 * table.len() {
            return Ok(());
        }
        let n = table.len() * 2;
        let mut fresh: Vec<HashMap<K, TVar<V>>> = (0..n).map(|_| HashMap::new()).collect();
        for index in &all {
            for (key, var) in index.iter() {
                let slot = usize::try_from(self.hasher.hash_one(key) % n as u64).unwrap_or(0);
                fresh[slot].insert(key.clone(), var.clone());
            }
        }
        let doubled: Table<K, V> =
            Arc::new(fresh.into_iter().map(|m| TVar::new(Arc::new(m))).collect());
        tx.write(&self.table, doubled);
        Ok(())
    }

    /// The value for `key`. As with the standard maps, the key may be given in any borrowed form of `K` (a `&str` for a map of `String`s): no key is
    /// built to look one up.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn get<Q>(&self, tx: &mut Tx, key: &Q) -> Stm<Option<V>>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        match self.var(tx, key)? {
            Some(var) => tx.read(&var).map(Some),
            None => Ok(None),
        }
    }

    /// Whether `key` is present.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn contains_key<Q>(&self, tx: &mut Tx, key: &Q) -> Stm<bool>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let table = tx.read(&self.table)?;
        Ok(tx.read(self.pick(&table, key))?.contains_key(key))
    }

    /// Set `key` to `value` and return what it held.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn insert(&self, tx: &mut Tx, key: K, value: V) -> Stm<Option<V>> {
        let table = tx.read(&self.table)?;
        let bucket = self.pick(&table, &key);
        let index = tx.read(bucket)?;
        if let Some(var) = index.get(&key) {
            let old = tx.read(var)?;
            tx.write(var, value);
            return Ok(Some(old));
        }
        let mut grown = HashMap::clone(&index);
        grown.insert(key, TVar::new(value));
        // asked once, when the bucket crosses the line, so a map whose keys all collide does not scan everything on every insert
        let overflowed = grown.len() == GROW_AT + 1;
        tx.write(bucket, Arc::new(grown));
        if overflowed {
            self.grow_if_crowded(tx, &table)?;
        }
        Ok(None)
    }

    /// Remove `key` and return what it held.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn remove<Q>(&self, tx: &mut Tx, key: &Q) -> Stm<Option<V>>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let table = tx.read(&self.table)?;
        let bucket = self.pick(&table, key);
        let index = tx.read(bucket)?;
        let Some(var) = index.get(key) else {
            return Ok(None);
        };
        let old = tx.read(var)?;
        let mut shrunk = HashMap::clone(&index);
        shrunk.remove(key);
        tx.write(bucket, Arc::new(shrunk));
        Ok(Some(old))
    }

    /// Replace the value of `key` with `f` of it, when present; the new value.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn update<Q>(&self, tx: &mut Tx, key: &Q, f: impl FnOnce(V) -> V) -> Stm<Option<V>>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        match self.var(tx, key)? {
            Some(var) => tx.modify(&var, f).map(Some),
            None => Ok(None),
        }
    }

    /// Wait until `key` is present and return its value.
    ///
    /// # Errors
    ///
    /// A retry while the key is absent.
    pub fn wait_for<Q>(&self, tx: &mut Tx, key: &Q) -> Stm<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.get(tx, key)?.ok_or_else(Abort::retry)
    }

    /// Every entry, as one consistent snapshot of the whole map (so it conflicts with every writer: use it for inspection, not in a hot path).
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn entries(&self, tx: &mut Tx) -> Stm<Vec<(K, V)>> {
        let mut out = Vec::new();
        let table = tx.read(&self.table)?;
        for bucket in table.iter() {
            for (key, var) in tx.read(bucket)?.iter() {
                out.push((key.clone(), tx.read(var)?));
            }
        }
        Ok(out)
    }

    /// How many entries there are (reads every bucket's list of keys, no values).
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn len(&self, tx: &mut Tx) -> Stm<usize> {
        let mut n = 0;
        let table = tx.read(&self.table)?;
        for bucket in table.iter() {
            n += tx.read(bucket)?.len();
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

    /// Every key (reads every bucket's list of keys, no values: a change to a value does not disturb it).
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn keys(&self, tx: &mut Tx) -> Stm<Vec<K>> {
        let mut out = Vec::new();
        let table = tx.read(&self.table)?;
        for bucket in table.iter() {
            out.extend(tx.read(bucket)?.keys().cloned());
        }
        Ok(out)
    }

    /// Keep the entries `keep` says yes to and remove the others, as one step; how many were removed. Reads every entry.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn retain(&self, tx: &mut Tx, mut keep: impl FnMut(&K, &V) -> bool) -> Stm<usize> {
        let mut removed = 0;
        let table = tx.read(&self.table)?;
        for bucket in table.iter() {
            let index = tx.read(bucket)?;
            let mut kept = HashMap::with_capacity(index.len());
            for (key, var) in index.iter() {
                if keep(key, &tx.read(var)?) {
                    kept.insert(key.clone(), var.clone());
                }
            }
            if kept.len() != index.len() {
                removed += index.len() - kept.len();
                tx.write(bucket, Arc::new(kept));
            }
        }
        Ok(removed)
    }

    /// Remove every entry (values are not read: a change to one does not disturb this).
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn clear(&self, tx: &mut Tx) -> Stm<()> {
        let table = tx.read(&self.table)?;
        for bucket in table.iter() {
            if !tx.read(bucket)?.is_empty() {
                tx.write(bucket, Index::default());
            }
        }
        Ok(())
    }

    /// The value for `key`, putting `make()` there first when the key is absent. `make` may run more than once (the transaction may run again).
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn get_or_insert_with(&self, tx: &mut Tx, key: &K, make: impl FnOnce() -> V) -> Stm<V> {
        if let Some(value) = self.get(tx, key)? {
            return Ok(value);
        }
        let value = make();
        self.insert(tx, key.clone(), value.clone())?;
        Ok(value)
    }
}

/// A set that scales with the number of elements, bucketed like [`TMap`]: adding and removing conflict within a bucket, looking up does not write.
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
    pub fn remove<Q>(&self, tx: &mut Tx, item: &Q) -> Stm<bool>
    where
        T: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        Ok(self.map.remove(tx, item)?.is_some())
    }

    /// Whether `item` is in the set.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn contains<Q>(&self, tx: &mut Tx, item: &Q) -> Stm<bool>
    where
        T: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.map.contains_key(tx, item)
    }

    /// Keep the items `keep` says yes to and remove the others, as one step; how many were removed.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn retain(&self, tx: &mut Tx, mut keep: impl FnMut(&T) -> bool) -> Stm<usize> {
        self.map.retain(tx, |item, ()| keep(item))
    }

    /// Remove every item.
    ///
    /// # Errors
    ///
    /// An [`Abort`] to pass on with `?`.
    pub fn clear(&self, tx: &mut Tx) -> Stm<()> {
        self.map.clear(tx)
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
        impl<$($p),+> core::fmt::Debug for $ty<$($p),+> {
            /// Shows the type only: reading the contents needs a transaction.
            fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
                f.debug_struct(stringify!($ty)).finish_non_exhaustive()
            }
        }
    )+};
}

opaque_debug!(TMVar<T>, TQueue<T>, TBQueue<T>, TArray<T>, TSet<T, S>);

impl<K, V, S> core::fmt::Debug for TMap<K, V, S>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    /// Shows the type and its bucket count: reading the entries needs a transaction.
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("TMap")
            .field("buckets", &self.table.read_atomic().len())
            .finish_non_exhaustive()
    }
}
