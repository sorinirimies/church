//! A transaction: its read and write logs, validation and commit.
//!
//! The scheme is the one of TL2: a global clock counts commits; a transaction notes the clock when it starts (its read version) and refuses to read
//! anything committed after it, so it never sees half of someone else's commit (a transaction that did would be a zombie, acting on a state that
//! never existed). Writes are kept in a log and installed by a commit that locks only the variables it writes, after checking that nothing the
//! transaction read has changed.

use crate::sync::{Arc, AtomicU64, Ordering};
use crate::tvar::{Erased, TVar};
use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::task::Waker;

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

#[cfg(not(loom))]
std::thread_local! {
    /// Whether this thread is running a transaction alone: a transaction started inside it commits without asking the gate (which it holds).
    static RUNS_ALONE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
#[cfg(loom)]
loom::thread_local! {
    static RUNS_ALONE: std::cell::Cell<bool> = std::cell::Cell::new(false);
}

/// A commit's pass through the gate; gives it back when dropped.
struct InFlight {
    counted: bool,
}

impl InFlight {
    /// `None` while a transaction runs alone: the commit gives up and runs again.
    fn enter() -> Option<Self> {
        if RUNS_ALONE.with(std::cell::Cell::get) {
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
        if RUNS_ALONE.with(std::cell::Cell::get)
            || GATE.fetch_or(ALONE, Ordering::SeqCst) & ALONE != 0
        {
            return None;
        }
        // the commits already past the gate finish first: each holds it for the few instructions of an install
        while GATE.load(Ordering::SeqCst) & !ALONE != 0 {
            crate::sync::pause();
        }
        RUNS_ALONE.with(|c| c.set(true));
        Some(Self(()))
    }
}

impl Drop for Alone {
    fn drop(&mut self) {
        RUNS_ALONE.with(|c| c.set(false));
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
    var: Arc<dyn Erased>,
    version: u64,
}

#[derive(Clone)]
struct WriteEntry {
    var: Arc<dyn Erased>,
    value: Arc<dyn Any + Send + Sync>,
}

/// One attempt of a transaction. Obtained inside [`atomically`](crate::atomically); every read and write of a [`TVar`] goes through it.
///
/// The closure that gets a `Tx` may run more than once and must not have effects of its own (no printing, no sending, no I/O): only the writes made
/// through the `Tx` are undone when an attempt is thrown away.
pub struct Tx {
    read_version: u64,
    reads: HashMap<u64, ReadEntry>,
    writes: BTreeMap<u64, WriteEntry>,
}

impl std::fmt::Debug for Tx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tx")
            .field("read_version", &self.read_version)
            .field("reads", &self.reads.len())
            .field("writes", &self.writes.len())
            .finish()
    }
}

impl Tx {
    pub(crate) fn begin() -> Self {
        Self {
            read_version: CLOCK.load(Ordering::SeqCst),
            reads: HashMap::new(),
            writes: BTreeMap::new(),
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
        if let Some(w) = self.writes.get(&var.id()) {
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
        let seen = self
            .reads
            .entry(var.id())
            .or_insert_with(|| ReadEntry {
                var: var.erased(),
                version,
            })
            .version;
        if seen != version {
            return Err(Abort::conflict());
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
        if self.writes.is_empty() {
            // everything it read was committed before it began: it is a consistent snapshot, nothing to install
            return true;
        }
        // a transaction running alone lets no commit through
        let Some(_in_flight) = InFlight::enter() else {
            return false;
        };
        let mut held: Vec<&Arc<dyn Erased>> = Vec::with_capacity(self.writes.len());
        for w in self.writes.values() {
            // a lock is held only for the few instructions of an install: a short spin usually gets it, and avoids a whole attempt run again
            let mut got = w.var.try_lock();
            for _ in 0..SPINS {
                if got {
                    break;
                }
                std::hint::spin_loop();
                got = w.var.try_lock();
            }
            if got {
                held.push(&w.var);
            } else {
                held.iter().for_each(|v| v.unlock());
                return false;
            }
        }
        // a read that is also a write is locked by us: its version cannot change under us, but it must still be the one we read
        let valid = self.reads.iter().all(|(id, r)| {
            if self.writes.contains_key(id) {
                // our own lock hides the version from `version()`: compare through the slot instead
                r.var.locked_version() == r.version
            } else {
                r.var.version() == Some(r.version)
            }
        });
        if !valid {
            held.iter().for_each(|v| v.unlock());
            return false;
        }
        let version = CLOCK.fetch_add(1, Ordering::SeqCst) + 1;
        let woken: Vec<Waker> = self
            .writes
            .into_values()
            .flat_map(|w| w.var.install(w.value, version))
            .collect();
        for w in woken {
            w.wake();
        }
        true
    }

    /// Whether the attempt has read anything: a retry that has not cannot ever be woken.
    pub(crate) fn has_reads(&self) -> bool {
        !self.reads.is_empty()
    }

    /// After a retry: arrange for `waiter` to be woken when something read changes, and return the variables it now waits on (to be
    /// [`unwatch`](Erased::unwatch)ed when the wait is over). `None`: something has changed already, run again now (nothing is left registered).
    pub(crate) fn watch(self, waiter: u64, waker: &Waker) -> Option<Vec<Arc<dyn Erased>>> {
        let mut watched: Vec<Arc<dyn Erased>> = Vec::with_capacity(self.reads.len());
        for r in self.reads.into_values() {
            if !r.var.watch(r.version, waiter, waker) {
                watched.iter().for_each(|v| v.unwatch(waiter));
                return None;
            }
            watched.push(r.var);
        }
        Some(watched)
    }
}
