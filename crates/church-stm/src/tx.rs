//! A transaction: its read and write logs, validation and commit.
//!
//! The scheme is the one of TL2: a global clock counts commits; a transaction notes the clock when it starts (its read version) and refuses to read
//! anything committed after it, so it never sees half of someone else's commit (a transaction that did would be a zombie, acting on a state that
//! never existed). Writes are kept in a log and installed by a commit that locks only the variables it writes, after checking that nothing the
//! transaction read has changed.

use crate::map::HashMap;
use crate::sync::{Arc, AtomicU64, Ordering};
use crate::tvar::{Erased, TVar};
use alloc::vec::Vec;
use core::any::Any;
use core::task::Waker;

#[cfg(not(loom))]
static CLOCK: AtomicU64 = AtomicU64::new(0);
#[cfg(loom)]
loom::lazy_static! {
    static ref CLOCK: AtomicU64 = AtomicU64::new(0);
}

/// The gate between ordinary commits and a transaction that runs alone. The low bits count the commits in flight (from their first lock to their
/// last install); the top bit is set by a transaction that has lost too often and now runs with no commit beside it.
#[cfg(not(loom))]
static GATE: AtomicU64 = AtomicU64::new(0);
#[cfg(loom)]
loom::lazy_static! {
    static ref GATE: AtomicU64 = AtomicU64::new(0);
}

const ALONE: u64 = 1 << 63;

/// A commit's pass through the gate; gives it back when dropped.
struct InFlight {
    counted: bool,
}

impl InFlight {
    /// `None` while a transaction runs alone: the commit gives up and runs again.
    fn enter() -> Option<Self> {
        if crate::sync::runs_alone() {
            return Some(Self { counted: false });
        }
        if GATE.fetch_add(1, Ordering::SeqCst) & ALONE != 0 {
            GATE.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        Some(Self { counted: true })
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if self.counted {
            GATE.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// The right to run one attempt with no commit beside it. A transaction that keeps losing to others (a long read under a stream of writes can lose
/// for ever: every write makes something it read too new) asks for this after [`STARVED_AFTER`](crate::run) attempts; its next attempt then cannot
/// be disturbed, so every transaction ends. Held for one attempt, never across an await, and given back when dropped.
pub(crate) struct Alone(());

impl Alone {
    /// `None` when another transaction is running alone already (carry on as usual and ask again later).
    pub(crate) fn claim() -> Option<Self> {
        if !crate::sync::CAN_RUN_ALONE
            || crate::sync::runs_alone()
            || GATE.fetch_or(ALONE, Ordering::SeqCst) & ALONE != 0
        {
            return None;
        }
        // the commits already past the gate finish first: each holds it for the few instructions of an install
        while GATE.load(Ordering::SeqCst) & !ALONE != 0 {
            crate::sync::pause();
        }
        crate::sync::set_runs_alone(true);
        Some(Self(()))
    }
}

impl Drop for Alone {
    fn drop(&mut self) {
        crate::sync::set_runs_alone(false);
        GATE.fetch_and(!ALONE, Ordering::SeqCst);
    }
}

/// How many times a commit tries a lock another commit holds before it gives up and runs again.
#[cfg(not(loom))]
const SPINS: u32 = 64;
/// Under loom a spin is a wasted interleaving to explore.
#[cfg(loom)]
const SPINS: u32 = 0;

/// Why a transaction attempt stopped without a result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Abort(pub(crate) Kind);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// `retry`: wait until a variable the attempt read changes, then run again.
    Retry,
    /// Something the attempt read was committed over: run again at once.
    Conflict,
}

impl Abort {
    /// Stop this attempt and wait until a variable it has read changes, then run the transaction again. Written `return Err(Abort::retry())`, or through
    /// [`Tx::retry`] and [`check`].
    #[must_use]
    pub fn retry() -> Self {
        Self(Kind::Retry)
    }

    pub(crate) fn conflict() -> Self {
        Self(Kind::Conflict)
    }
}

/// Carry on when `condition` holds, otherwise [`retry`](Tx::retry): `check(balance >= amount)?;`. A function and not a method so that it can take a
/// condition computed from the transaction: `check(tx.read(&flag)?)?;`.
///
/// # Errors
///
/// A retry when `condition` is false.
pub fn check(condition: bool) -> Stm<()> {
    if condition {
        Ok(())
    } else {
        Err(Abort::retry())
    }
}

/// The result of a step of a transaction: a value, or an [`Abort`] that `?` passes on.
pub type Stm<T> = Result<T, Abort>;

struct ReadEntry {
    id: u64,
    var: Arc<dyn Erased>,
    version: u64,
}

#[derive(Clone)]
struct WriteEntry {
    var: Arc<dyn Erased>,
    value: Arc<dyn Any + Send + Sync>,
}

/// Up to this many variables a transaction's logs are searched in order: a handful of comparisons beat hashing, and nothing is allocated until the first entry.
const LINEAR: usize = 16;

/// The variables a transaction has read, in the order they were first read. Found by a search in order while there are few, by an index when there are many.
struct Reads {
    list: Vec<ReadEntry>,
    index: Option<HashMap<u64, usize>>,
}

impl Reads {
    fn new() -> Self {
        Self {
            list: Vec::new(),
            index: None,
        }
    }

    fn get(&self, id: u64) -> Option<&ReadEntry> {
        match &self.index {
            None => self.list.iter().find(|r| r.id == id),
            Some(index) => index.get(&id).map(|&i| &self.list[i]),
        }
    }

    fn push(&mut self, entry: ReadEntry) {
        if let Some(index) = &mut self.index {
            index.insert(entry.id, self.list.len());
        }
        self.list.push(entry);
        if self.index.is_none() && self.list.len() > LINEAR {
            self.index = Some(
                self.list
                    .iter()
                    .enumerate()
                    .map(|(i, r)| (r.id, i))
                    .collect(),
            );
        }
    }
}

/// The writes of a transaction, sorted by variable id (the order commits lock in).
#[derive(Clone, Default)]
struct Writes(Vec<(u64, WriteEntry)>);

impl Writes {
    fn find(&self, id: u64) -> Result<usize, usize> {
        self.0.binary_search_by_key(&id, |(i, _)| *i)
    }

    fn get(&self, id: u64) -> Option<&WriteEntry> {
        self.find(id).ok().map(|i| &self.0[i].1)
    }

    fn insert(&mut self, id: u64, entry: WriteEntry) {
        match self.find(id) {
            Ok(i) => self.0[i].1 = entry,
            Err(i) => self.0.insert(i, (id, entry)),
        }
    }
}

/// One attempt of a transaction. Obtained inside [`atomically`](crate::atomically); every read and write of a [`TVar`] goes through it.
///
/// The closure that gets a `Tx` may run more than once and must not have effects of its own (no printing, no sending, no I/O): only the writes made
/// through the `Tx` are undone when an attempt is thrown away.
pub struct Tx {
    read_version: u64,
    reads: Reads,
    writes: Writes,
}

impl core::fmt::Debug for Tx {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Tx")
            .field("read_version", &self.read_version)
            .field("reads", &self.reads.list.len())
            .field("writes", &self.writes.0.len())
            .finish()
    }
}

impl Tx {
    pub(crate) fn begin() -> Self {
        Self {
            read_version: CLOCK.load(Ordering::SeqCst),
            reads: Reads::new(),
            writes: Writes::default(),
        }
    }

    /// The value of `var` as this transaction sees it: its own earlier write, else what was committed before the transaction began.
    ///
    /// # Errors
    ///
    /// An [`Abort`] when someone committed over `var` since the transaction began: pass it on with `?`, the transaction runs again.
    pub fn read<T>(&mut self, var: &TVar<T>) -> Stm<T>
    where
        T: Clone + Send + Sync + 'static,
    {
        if let Some(w) = self.writes.get(var.id()) {
            return match (*w.value).downcast_ref::<T>() {
                Some(v) => Ok(v.clone()),
                None => Err(Abort::conflict()),
            };
        }
        // a variable a commit holds right now is "newer than we can read": run again
        let Some((version, value)) = var.inner.snapshot() else {
            return Err(Abort::conflict());
        };
        if version > self.read_version {
            return Err(Abort::conflict());
        }
        match self.reads.get(var.id()) {
            // read before: it must still be the version first seen
            Some(seen) if seen.version != version => return Err(Abort::conflict()),
            Some(_) => {}
            None => self.reads.push(ReadEntry {
                id: var.id(),
                var: var.erased(),
                version,
            }),
        }
        Ok((*value).clone())
    }

    /// Set `var` to `value`, visible to this transaction at once and to everyone else when the transaction commits.
    pub fn write<T>(&mut self, var: &TVar<T>, value: T)
    where
        T: Send + Sync + 'static,
    {
        self.writes.insert(
            var.id(),
            WriteEntry {
                var: var.erased(),
                value: Arc::new(value),
            },
        );
    }

    /// Replace the value of `var` with `f` of it and return the new value.
    ///
    /// # Errors
    ///
    /// An [`Abort`] from the read; pass it on with `?`.
    pub fn modify<T>(&mut self, var: &TVar<T>, f: impl FnOnce(T) -> T) -> Stm<T>
    where
        T: Clone + Send + Sync + 'static,
    {
        let new = f(self.read(var)?);
        self.write(var, new.clone());
        Ok(new)
    }

    /// Put `value` in `var` and return what it held.
    ///
    /// # Errors
    ///
    /// An [`Abort`] from the read; pass it on with `?`.
    pub fn swap<T>(&mut self, var: &TVar<T>, value: T) -> Stm<T>
    where
        T: Clone + Send + Sync + 'static,
    {
        let old = self.read(var)?;
        self.write(var, value);
        Ok(old)
    }

    /// Give up this attempt and wait: the transaction runs again when a variable it has read changes. Use it to wait for a condition without polling.
    ///
    /// # Errors
    ///
    /// Always: that is the point. Write `return tx.retry();`.
    #[allow(
        clippy::unused_self,
        reason = "a method so it reads like the other steps of a transaction"
    )]
    pub fn retry<T>(&self) -> Stm<T> {
        Err(Abort::retry())
    }

    /// Try `first`; if it retries, throw away what it wrote (keeping what it read, so the wait covers both) and run `second` instead.
    ///
    /// # Errors
    ///
    /// Whatever `first` or `second` gives, except a retry of `first`, which is what this handles.
    pub fn or_else<T>(
        &mut self,
        first: impl FnOnce(&mut Tx) -> Stm<T>,
        second: impl FnOnce(&mut Tx) -> Stm<T>,
    ) -> Stm<T> {
        let saved = self.writes.clone();
        match first(self) {
            Err(Abort(Kind::Retry)) => {
                self.writes = saved;
                second(self)
            }
            other => other,
        }
    }

    /// Install the writes if nothing this transaction read has changed. `false`: run it again.
    ///
    /// Only the variables written are locked (in id order, never waiting: a lock that is taken makes this commit give up and run again), so commits
    /// to different variables proceed at the same time. A commit is counted at the gate while it holds locks, so a transaction that runs alone
    /// (see [`Alone`]) knows when none is left. With the locks held the reads are checked again, a new version is drawn from the clock, and
    /// every write is installed with it.
    pub(crate) fn commit(self) -> bool {
        if self.writes.0.is_empty() {
            // everything it read was committed before it began: it is a consistent snapshot, nothing to install
            return true;
        }
        // a transaction running alone lets no commit through
        let Some(_in_flight) = InFlight::enter() else {
            return false;
        };
        // the writes are sorted, so the locks held at any moment are the first `held` of them: no list is kept to know which to give back
        let release = |held: usize| {
            self.writes.0[..held]
                .iter()
                .for_each(|(_, w)| w.var.unlock())
        };
        for (held, (_, w)) in self.writes.0.iter().enumerate() {
            // a lock is held only for the few instructions of an install: a short spin usually gets it, and avoids a whole attempt run again
            let mut got = w.var.try_lock();
            for _ in 0..SPINS {
                if got {
                    break;
                }
                core::hint::spin_loop();
                got = w.var.try_lock();
            }
            if !got {
                release(held);
                return false;
            }
        }
        // a read that is also a write is locked by us: its version cannot change under us, but it must still be the one we read
        let valid = self.reads.list.iter().all(|r| {
            if self.writes.find(r.id).is_ok() {
                // our own lock hides the version from `version()`: compare through the slot instead
                r.var.locked_version() == r.version
            } else {
                r.var.version() == Some(r.version)
            }
        });
        if !valid {
            release(self.writes.0.len());
            return false;
        }
        let version = CLOCK.fetch_add(1, Ordering::SeqCst) + 1;
        let woken: Vec<Waker> = self
            .writes
            .0
            .into_iter()
            .flat_map(|(_, w)| w.var.install(w.value, version))
            .collect();
        for w in woken {
            w.wake();
        }
        true
    }

    /// Whether the attempt has read anything: a retry that has not cannot ever be woken.
    pub(crate) fn has_reads(&self) -> bool {
        !self.reads.list.is_empty()
    }

    /// After a retry: arrange for `waiter` to be woken when something read changes, and return the variables it now waits on (to be
    /// [`unwatch`](Erased::unwatch)ed when the wait is over). `None`: something has changed already, run again now (nothing is left registered).
    pub(crate) fn watch(self, waiter: u64, waker: &Waker) -> Option<Vec<Arc<dyn Erased>>> {
        let mut watched: Vec<Arc<dyn Erased>> = Vec::with_capacity(self.reads.list.len());
        for r in self.reads.list {
            if !r.var.watch(r.version, waiter, waker) {
                watched.iter().for_each(|v| v.unwatch(waiter));
                return None;
            }
            watched.push(r.var);
        }
        Some(watched)
    }
}
