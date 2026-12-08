//! A transaction: its read and write logs, validation and commit.
//!
//! The scheme is the one of TL2: a global clock counts commits; a transaction notes the clock when it starts (its read version) and refuses to read
//! anything committed after it, so it never sees half of someone else's commit (a transaction that did would be a zombie, acting on a state that
//! never existed). Writes are kept in a log and installed by one commit under a lock, after checking that nothing the transaction read has changed.

use crate::sync::{Arc, AtomicU64, Mutex, Ordering};
use crate::tvar::{Erased, TVar, lock};
use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::task::Waker;

#[cfg(not(loom))]
static CLOCK: AtomicU64 = AtomicU64::new(0);
#[cfg(not(loom))]
static COMMIT: Mutex<()> = Mutex::new(());
#[cfg(loom)]
loom::lazy_static! {
    static ref CLOCK: AtomicU64 = AtomicU64::new(0);
    static ref COMMIT: Mutex<()> = Mutex::new(());
}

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
        let (version, value) = var.inner.snapshot();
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
    pub(crate) fn commit(self) -> bool {
        if self.writes.is_empty() {
            // everything it read was committed before it began: it is a consistent snapshot, nothing to install
            return true;
        }
        let woken = {
            let _guard = lock(&COMMIT);
            if self.reads.values().any(|r| r.var.version() != r.version) {
                return false;
            }
            let version = CLOCK.load(Ordering::SeqCst) + 1;
            let woken: Vec<Waker> = self
                .writes
                .into_values()
                .flat_map(|w| w.var.install(w.value, version))
                .collect();
            // published last: a transaction that began during the installs has the old read version, so it refuses the new values
            CLOCK.store(version, Ordering::SeqCst);
            woken
        };
        for w in woken {
            w.wake();
        }
        true
    }

    /// Whether the attempt has read anything: a retry that has not cannot ever be woken.
    pub(crate) fn has_reads(&self) -> bool {
        !self.reads.is_empty()
    }

    /// After a retry: arrange to be woken when something read changes. `false`: something already has, run again now. With nothing read there is
    /// nothing to wait for, and the wait never ends.
    pub(crate) fn watch(&self, waker: &Waker) -> bool {
        self.reads.values().all(|r| r.var.watch(r.version, waker))
    }
}
