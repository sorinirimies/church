//! The synchronisation primitives the crate uses, in one place so that `--cfg loom` swaps them for loom's model-checked versions, and the absence of
//! the standard library swaps them for spin locks.

pub(crate) use core::sync::atomic::Ordering;

// `Arc` is never loom's: loom's cannot hold a trait object or be downcast, and a reference count has no ordering to check. What is checked is every
// lock and every atomic, which is where the ordering of commits, reads and wake-ups lives.
pub(crate) use alloc::sync::Arc;

#[cfg(loom)]
pub(crate) use loom::sync::atomic::AtomicU64;
#[cfg(loom)]
pub(crate) use loom::sync::{Mutex, MutexGuard};

#[cfg(shuttle)]
pub(crate) use shuttle::sync::atomic::AtomicU64;
#[cfg(shuttle)]
pub(crate) use shuttle::sync::{Mutex, MutexGuard};

// the locks: the standard library's, or without it spin locks
#[cfg(all(not(any(loom, shuttle)), feature = "std"))]
pub(crate) use std::sync::{Mutex, MutexGuard, PoisonError};

#[cfg(all(not(any(loom, shuttle)), not(feature = "std")))]
pub(crate) use spin::{Mutex, MutexGuard};

// with the standard library its own lock and map are used; `spin` and `hashbrown` are for building without it
#[cfg(all(feature = "std", not(any(loom, shuttle))))]
use {hashbrown as _, spin as _};

/// A 64-bit counter where the chip has 64-bit atomics.
#[cfg(all(not(any(loom, shuttle)), target_has_atomic = "64"))]
pub(crate) use core::sync::atomic::AtomicU64;

/// A 64-bit counter on a chip without 64-bit atomics (most 32-bit microcontrollers): a lock around a `u64`, with the operations the crate uses.
#[cfg(all(not(any(loom, shuttle)), not(target_has_atomic = "64")))]
pub(crate) struct AtomicU64(Mutex<u64>);

#[cfg(all(not(any(loom, shuttle)), not(target_has_atomic = "64")))]
impl core::fmt::Debug for AtomicU64 {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        core::fmt::Debug::fmt(&self.load(Ordering::Relaxed), f)
    }
}

#[cfg(all(not(any(loom, shuttle)), not(target_has_atomic = "64")))]
impl Default for AtomicU64 {
    fn default() -> Self {
        Self::new(0)
    }
}

#[cfg(all(not(any(loom, shuttle)), not(target_has_atomic = "64")))]
impl AtomicU64 {
    pub(crate) const fn new(v: u64) -> Self {
        Self(Mutex::new(v))
    }
    pub(crate) fn load(&self, _: Ordering) -> u64 {
        *lock(&self.0)
    }
    fn update(&self, f: impl FnOnce(u64) -> u64) -> u64 {
        let mut v = lock(&self.0);
        let old = *v;
        *v = f(old);
        old
    }
    pub(crate) fn fetch_add(&self, n: u64, _: Ordering) -> u64 {
        self.update(|v| v.wrapping_add(n))
    }
    pub(crate) fn fetch_sub(&self, n: u64, _: Ordering) -> u64 {
        self.update(|v| v.wrapping_sub(n))
    }
    pub(crate) fn fetch_or(&self, n: u64, _: Ordering) -> u64 {
        self.update(|v| v | n)
    }
    pub(crate) fn fetch_and(&self, n: u64, _: Ordering) -> u64 {
        self.update(|v| v & n)
    }
}

/// Lock a mutex and carry on after a panic elsewhere: what it guards is always consistent between statements.
#[cfg(all(not(any(loom, shuttle)), feature = "std"))]
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Loom's mutex does not poison.
#[cfg(loom)]
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().expect("loom mutexes do not poison")
}

#[cfg(shuttle)]
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().expect("shuttle mutexes do not poison")
}

/// A spin lock does not poison.
#[cfg(all(not(any(loom, shuttle)), not(feature = "std")))]
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock()
}

/// Let another thread run: used while waiting for something another thread is about to finish.
#[cfg(all(not(any(loom, shuttle)), feature = "std"))]
pub(crate) fn pause() {
    std::thread::yield_now();
}
#[cfg(loom)]
pub(crate) fn pause() {
    loom::thread::yield_now();
}
#[cfg(shuttle)]
pub(crate) fn pause() {
    shuttle::thread::yield_now();
}
#[cfg(all(not(any(loom, shuttle)), not(feature = "std")))]
pub(crate) fn pause() {
    core::hint::spin_loop();
}

#[cfg(all(not(any(loom, shuttle)), feature = "std"))]
std::thread_local! {
    /// Whether this thread is running a transaction alone: a transaction started inside it commits without asking the gate (which it holds).
    static RUNS_ALONE: core::cell::Cell<bool> = const { core::cell::Cell::new(false) };
}
#[cfg(loom)]
loom::thread_local! {
    static RUNS_ALONE: core::cell::Cell<bool> = core::cell::Cell::new(false);
}

#[cfg(shuttle)]
shuttle::thread_local! {
    static RUNS_ALONE: core::cell::Cell<bool> = core::cell::Cell::new(false);
}

/// Whether this thread is running a transaction alone.
#[cfg(any(loom, shuttle, feature = "std"))]
pub(crate) fn runs_alone() -> bool {
    RUNS_ALONE.with(core::cell::Cell::get)
}

#[cfg(any(loom, shuttle, feature = "std"))]
pub(crate) fn set_runs_alone(on: bool) {
    RUNS_ALONE.with(|c| c.set(on));
}

/// Without threads there is no "this thread": running alone is not offered (see `Alone::claim`), so nothing ever runs alone.
#[cfg(all(not(any(loom, shuttle)), not(feature = "std")))]
pub(crate) fn runs_alone() -> bool {
    false
}

#[cfg(all(not(any(loom, shuttle)), not(feature = "std")))]
pub(crate) fn set_runs_alone(_: bool) {}

/// Whether a transaction that keeps losing may run alone. Not without the standard library: there is no per-thread flag to mark the one that does,
/// and on one core a transaction's attempt is never interrupted by another anyway.
pub(crate) const CAN_RUN_ALONE: bool = cfg!(any(loom, shuttle, feature = "std"));
