//! What the crate needs from the standard library, and what replaces it without it: locks, hash maps, 64-bit counters (on chips without 64-bit
//! atomics) and keeping a listener's panic from spreading.

// the names the standard library's prelude gives, for the modules to import without it (`format`, `vec` and `ToString` are used by fewer of them)
pub(crate) use alloc::{
    boxed::Box,
    format,
    string::{String, ToString},
    vec,
    vec::Vec,
};

#[cfg(feature = "std")]
pub(crate) use std::collections::{HashMap, HashSet};
// with the standard library its own map is used; `hashbrown` is for building without it
#[cfg(feature = "std")]
use hashbrown as _;
#[cfg(feature = "std")]
pub(crate) use std::sync::{Mutex, MutexGuard};

#[cfg(not(feature = "std"))]
pub(crate) use hashbrown::{HashMap, HashSet};
#[cfg(not(feature = "std"))]
pub(crate) use spin::{Mutex, MutexGuard};

/// Lock a mutex and carry on after a panic elsewhere: what the crate keeps behind a lock is consistent between statements.
#[cfg(feature = "std")]
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A spin lock does not poison.
#[cfg(not(feature = "std"))]
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock()
}

/// Call a listener; with the standard library a panic in it is caught and ignored, so one bad listener breaks neither the policy nor the others.
/// Without it there is no catching (panics abort on most chips): a listener must not panic.
pub(crate) fn isolate(f: impl FnOnce()) {
    #[cfg(feature = "std")]
    {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
    }
    #[cfg(not(feature = "std"))]
    {
        f();
    }
}

/// A 64-bit counter where the chip has 64-bit atomics.
#[cfg(target_has_atomic = "64")]
pub(crate) use core::sync::atomic::AtomicU64;

/// A 64-bit counter on a chip without 64-bit atomics (most 32-bit microcontrollers): a lock around a `u64`, with the operations the crate uses.
#[cfg(not(target_has_atomic = "64"))]
#[derive(Debug, Default)]
pub(crate) struct AtomicU64(SpinMutex<u64>);

#[cfg(not(target_has_atomic = "64"))]
use spin::Mutex as SpinMutex;

#[cfg(not(target_has_atomic = "64"))]
impl AtomicU64 {
    pub(crate) const fn new(v: u64) -> Self {
        Self(SpinMutex::new(v))
    }
    pub(crate) fn load(&self, _: core::sync::atomic::Ordering) -> u64 {
        *self.0.lock()
    }
    pub(crate) fn store(&self, v: u64, _: core::sync::atomic::Ordering) {
        *self.0.lock() = v;
    }
    pub(crate) fn fetch_add(&self, n: u64, _: core::sync::atomic::Ordering) -> u64 {
        let mut v = self.0.lock();
        let old = *v;
        *v = old.wrapping_add(n);
        old
    }
}
