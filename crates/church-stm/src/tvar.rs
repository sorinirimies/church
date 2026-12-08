//! The transactional variable and the type-erased view of it that a transaction keeps in its logs.

#[cfg(not(loom))]
use crate::sync::PoisonError;
use crate::sync::{Arc, AtomicU64, Mutex, MutexGuard, Ordering};
use std::any::Any;
use std::fmt;
use std::task::Waker;

#[cfg(not(loom))]
static NEXT_ID: AtomicU64 = AtomicU64::new(1);
#[cfg(loom)]
loom::lazy_static! {
    static ref NEXT_ID: AtomicU64 = AtomicU64::new(1);
}

/// Lock a mutex and carry on after a panic elsewhere: a slot is a version and a value, both always consistent between statements.
#[cfg(not(loom))]
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Loom's mutex does not poison.
#[cfg(loom)]
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap()
}

/// What a transaction needs from a variable without knowing its type.
pub(crate) trait Erased: Send + Sync {
    /// The version of the value now in the variable.
    fn version(&self) -> u64;
    /// Replace the value (a `Arc<T>` of this variable's own type) and stamp it with `version`; the waiters that were watching it are returned to be woken.
    fn install(&self, value: Arc<dyn Any + Send + Sync>, version: u64) -> Vec<Waker>;
    /// Ask to be woken when the variable changes from `seen`. `false` when it has changed already: do not wait.
    fn watch(&self, seen: u64, waker: &Waker) -> bool;
}

struct Slot<T> {
    version: u64,
    value: Arc<T>,
    waiters: Vec<Waker>,
}

pub(crate) struct Inner<T> {
    id: u64,
    slot: Mutex<Slot<T>>,
}

impl<T: Send + Sync + 'static> Inner<T> {
    /// The value and the version it was committed at, read together.
    pub(crate) fn snapshot(&self) -> (u64, Arc<T>) {
        let s = lock(&self.slot);
        (s.version, Arc::clone(&s.value))
    }
}

impl<T: Send + Sync + 'static> Erased for Inner<T> {
    fn version(&self) -> u64 {
        lock(&self.slot).version
    }

    fn install(&self, value: Arc<dyn Any + Send + Sync>, version: u64) -> Vec<Waker> {
        let Ok(value) = value.downcast::<T>() else {
            // a write log entry always holds the type of its own variable; nothing to do if it somehow does not
            return Vec::new();
        };
        let mut s = lock(&self.slot);
        s.value = value;
        s.version = version;
        std::mem::take(&mut s.waiters)
    }

    fn watch(&self, seen: u64, waker: &Waker) -> bool {
        let mut s = lock(&self.slot);
        if s.version != seen {
            return false;
        }
        if !s.waiters.iter().any(|w| w.will_wake(waker)) {
            s.waiters.push(waker.clone());
        }
        true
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
        (*self.inner.snapshot().1).clone()
    }

    pub(crate) fn erased(&self) -> Arc<dyn Erased> {
        let erased: Arc<dyn Erased> = self.inner.clone();
        erased
    }

    pub(crate) fn id(&self) -> u64 {
        self.inner.id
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
        let (version, value) = self.inner.snapshot();
        f.debug_struct("TVar")
            .field("id", &self.inner.id)
            .field("version", &version)
            .field("value", &*value)
            .finish()
    }
}
