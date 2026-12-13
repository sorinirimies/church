//! The transactional variable and the type-erased view of it that a transaction keeps in its logs.

pub(crate) use crate::sync::lock;
use crate::sync::{Arc, AtomicU64, Mutex, Ordering};
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use core::task::Waker;

#[cfg(not(loom))]
static NEXT_ID: AtomicU64 = AtomicU64::new(1);
#[cfg(loom)]
loom::lazy_static! {
    static ref NEXT_ID: AtomicU64 = AtomicU64::new(1);
}

/// What a transaction needs from a variable without knowing its type.
pub(crate) trait Erased: Send + Sync {
    /// Whether an erased write holds this variable's type, checked before taking commit locks.
    fn accepts_value(&self, value: &(dyn Any + Send + Sync)) -> bool;
    /// The version of the value now in the variable, or `None` while a commit holds it locked.
    fn version(&self) -> Option<u64>;
    /// Take the commit lock of this variable if it is free **and**, when `seen` is given, it still holds the version the transaction read: one visit to the
    /// variable for both. A commit never waits for a lock (it gives up and runs again), so two commits can never deadlock.
    fn try_lock_at(&self, seen: Option<u64>) -> Locked;
    /// A commit of one variable alone: take it if it is free and still at `seen` (when given), install `value` stamped with the version `next` draws, and release it,
    /// all in one visit. The waiters to wake are returned.
    fn commit_one(
        &self,
        seen: Option<u64>,
        value: Arc<dyn Any + Send + Sync>,
        next: fn() -> u64,
    ) -> Result<Vec<Waker>, Locked>;
    /// Release a lock taken with [`Erased::try_lock`] without changing the value (the commit was abandoned).
    fn unlock(&self);
    /// Replace the value (a `Arc<T>` of this variable's own type), stamp it with `version` and release the lock; the waiters that were watching it are returned to be woken.
    fn install(&self, value: Arc<dyn Any + Send + Sync>, version: u64) -> Vec<Waker>;
    /// Ask to be woken when the variable changes from `seen`. `false` when it has changed already: do not wait. `waiter` names the waiting transaction
    /// (see [`waiter_id`]), which [`unwatch`](Erased::unwatch)es before it asks again, so it is in line at most once.
    fn watch(&self, seen: u64, waiter: u64, waker: &Waker) -> bool;
    /// Forget the waker of `waiter`: it was woken through another variable, finished, or was dropped. Without this a variable that never changes
    /// would keep the waker of every transaction that ever waited on it.
    fn unwatch(&self, waiter: u64);
}

/// Why a variable could not be taken for a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Locked {
    /// Taken.
    Got,
    /// Another commit holds it: it may be free in a moment.
    Busy,
    /// Free, but no longer at the version that was read: the transaction must run again.
    Stale,
}

/// A name for one waiting transaction, unique in the process.
pub(crate) fn waiter_id() -> u64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

struct Slot<T> {
    version: u64,
    /// Held by a commit that is about to replace the value: reads see "busy" until it is installed or released.
    locked: bool,
    value: Arc<T>,
    /// The transactions asleep on this variable, by [`waiter_id`].
    waiters: Vec<(u64, Waker)>,
}

pub(crate) struct Inner<T> {
    id: u64,
    slot: Mutex<Slot<T>>,
}

impl<T: Send + Sync + 'static> Inner<T> {
    /// The value and the version it was committed at, read together; `None` while a commit holds the variable (the caller runs again).
    pub(crate) fn snapshot(&self) -> Option<(u64, Arc<T>)> {
        let s = lock(&self.slot);
        (!s.locked).then(|| (s.version, Arc::clone(&s.value)))
    }

    /// The value and version ignoring a commit in progress: for display, where a stale answer is fine.
    pub(crate) fn peek(&self) -> (u64, Arc<T>) {
        let s = lock(&self.slot);
        (s.version, Arc::clone(&s.value))
    }
}

impl<T: Send + Sync + 'static> Erased for Inner<T> {
    fn accepts_value(&self, value: &(dyn Any + Send + Sync)) -> bool {
        value.is::<T>()
    }
    fn version(&self) -> Option<u64> {
        let s = lock(&self.slot);
        (!s.locked).then_some(s.version)
    }

    fn try_lock_at(&self, seen: Option<u64>) -> Locked {
        let mut s = lock(&self.slot);
        if s.locked {
            return Locked::Busy;
        }
        if seen.is_some_and(|v| v != s.version) {
            return Locked::Stale;
        }
        s.locked = true;
        Locked::Got
    }

    fn commit_one(
        &self,
        seen: Option<u64>,
        value: Arc<dyn Any + Send + Sync>,
        next: fn() -> u64,
    ) -> Result<Vec<Waker>, Locked> {
        // a write log entry always holds the type of its own variable
        let value = value
            .downcast::<T>()
            .expect("STM write must hold the variable's type");
        let mut s = lock(&self.slot);
        if s.locked {
            return Err(Locked::Busy);
        }
        if seen.is_some_and(|v| v != s.version) {
            return Err(Locked::Stale);
        }
        // the new version is drawn with the variable held, as a longer commit draws it with all of its variables held
        s.version = next();
        s.value = value;
        Ok(core::mem::take(&mut s.waiters)
            .into_iter()
            .map(|(_, waker)| waker)
            .collect())
    }

    fn unlock(&self) {
        lock(&self.slot).locked = false;
    }

    fn install(&self, value: Arc<dyn Any + Send + Sync>, version: u64) -> Vec<Waker> {
        let value = value
            .downcast::<T>()
            .expect("STM write type was checked before reservation");
        let mut s = lock(&self.slot);
        s.value = value;
        s.version = version;
        s.locked = false;
        core::mem::take(&mut s.waiters)
            .into_iter()
            .map(|(_, waker)| waker)
            .collect()
    }

    fn watch(&self, seen: u64, waiter: u64, waker: &Waker) -> bool {
        let mut s = lock(&self.slot);
        if s.version != seen {
            return false;
        }
        s.waiters.push((waiter, waker.clone()));
        true
    }

    fn unwatch(&self, waiter: u64) {
        lock(&self.slot).waiters.retain(|(id, _)| *id != waiter);
    }
}

/// A shared variable that is read and written inside a transaction ([`atomically`](crate::atomically)).
///
/// A handle is cheap to clone: every clone is the same variable. Outside a transaction the value can be read with [`TVar::read_atomic`]; every other
/// access goes through a [`Tx`](crate::Tx), which makes a group of reads and writes happen all at once or not at all.
pub struct TVar<T> {
    pub(crate) inner: Arc<Inner<T>>,
}

impl<T: Send + Sync + 'static> TVar<T> {
    /// A new variable holding `value`.
    #[must_use]
    pub fn new(value: T) -> Self {
        Self {
            inner: Arc::new(Inner {
                id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
                slot: Mutex::new(Slot {
                    version: 0,
                    locked: false,
                    value: Arc::new(value),
                    waiters: Vec::new(),
                }),
            }),
        }
    }

    /// The current value, on its own: one variable, no transaction. Two calls on two variables can see a state that never existed together;
    /// read them in one [`atomically`](crate::atomically) when that matters.
    #[must_use]
    pub fn read_atomic(&self) -> T
    where
        T: Clone,
    {
        (*self.inner.peek().1).clone()
    }

    /// Set the value, as a transaction of its own: `atomically(|tx| tx.write(var, value))` in one word, for the plain "store this" that needs no
    /// other variable. Whoever waits on the variable is woken.
    pub fn write_atomic(&self, value: T)
    where
        T: Clone,
    {
        crate::tx::store_one(self, value);
    }

    /// Replace the value with `f` of it, as a transaction of its own, and return the new value. `f` may run more than once.
    pub fn modify_atomic(&self, mut f: impl FnMut(T) -> T) -> T
    where
        T: Clone,
    {
        crate::tx::update_one(self, |old| {
            let new = f(old.clone());
            (new.clone(), new)
        })
    }

    /// Put `value` in and return what the variable held, as a transaction of its own.
    pub fn swap_atomic(&self, value: T) -> T
    where
        T: Clone,
    {
        crate::tx::update_one(self, |old| (value.clone(), old.clone()))
    }

    pub(crate) fn erased(&self) -> Arc<dyn Erased> {
        let erased: Arc<dyn Erased> = self.inner.clone();
        erased
    }

    pub(crate) fn id(&self) -> u64 {
        self.inner.id
    }
}

impl<T> TVar<T> {
    /// The value, taken out, when this handle is the last one to the variable and nothing else holds the value; `None` otherwise. For a `Drop` that
    /// must take a chain of variables apart in a loop instead of letting it fall apart recursively.
    pub(crate) fn take_last_value(&self) -> Option<T>
    where
        T: Default,
    {
        if Arc::strong_count(&self.inner) != 1 {
            return None;
        }
        let mut slot = lock(&self.inner.slot);
        Arc::get_mut(&mut slot.value).map(core::mem::take)
    }
}

impl<T> Clone for TVar<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> PartialEq for TVar<T> {
    /// Two handles are equal when they are the same variable (not when their values are equal).
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}

impl<T> Eq for TVar<T> {}

impl<T: fmt::Debug + Send + Sync + 'static> fmt::Debug for TVar<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (version, value) = self.inner.peek();
        f.debug_struct("TVar")
            .field("id", &self.inner.id)
            .field("version", &version)
            .field("value", &*value)
            .finish()
    }
}
