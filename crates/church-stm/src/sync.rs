//! The synchronisation primitives the crate uses, in one place so that `--cfg loom` swaps them for loom's model-checked versions.

#[cfg(not(loom))]
pub(crate) use std::sync::atomic::{AtomicU64, Ordering};
// `Arc` is always std's: loom's cannot hold a trait object or be downcast, and a reference count has no ordering to check. What is checked is
// every lock and every atomic, which is where the ordering of commits, reads and wake-ups lives.
pub(crate) use std::sync::Arc;
#[cfg(not(loom))]
pub(crate) use std::sync::{Mutex, MutexGuard, PoisonError};

#[cfg(loom)]
pub(crate) use loom::sync::atomic::{AtomicU64, Ordering};
#[cfg(loom)]
pub(crate) use loom::sync::{Mutex, MutexGuard};

/// Let another thread run: used while waiting for something another thread is about to finish.
#[cfg(not(loom))]
pub(crate) fn pause() {
    std::thread::yield_now();
}
#[cfg(loom)]
pub(crate) fn pause() {
    loom::thread::yield_now();
}
