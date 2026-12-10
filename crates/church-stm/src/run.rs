//! Running a transaction: again after a conflict, asleep after a retry.

use crate::tvar::{Erased, waiter_id};
use crate::tx::{Alone, Kind, Stm, Tx};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::Pin;
#[cfg(any(loom, feature = "std"))]
use core::pin::pin;
#[cfg(any(loom, feature = "std"))]
use core::task::Waker;
use core::task::{Context, Poll};
#[cfg(loom)]
use loom::thread::{self, Thread};
#[cfg(all(not(loom), feature = "std"))]
use std::task::Wake;
#[cfg(loom)]
use std::task::Wake;
#[cfg(all(not(loom), feature = "std"))]
use std::thread::{self, Thread};

/// After this many conflicts in a row, give the executor a turn instead of spinning.
const CONFLICTS_BEFORE_YIELD: u32 = 64;

/// After this many lost attempts a transaction asks to run its next attempt alone, with no commit beside it. Without this a long read under a steady
/// stream of writes never ends: every write makes something it has read too new. High enough that ordinary contention never gets here.
#[cfg(not(loom))]
const STARVED_AFTER: u32 = 24;
/// Under loom, at once: so that the model explores running alone against every interleaving of the others.
#[cfg(loom)]
const STARVED_AFTER: u32 = 1;

struct Run<F, T> {
    f: F,
    /// Whether a result is to be committed. A failed result of [`atomically_try`] is returned as it is and its writes are dropped.
    keep: fn(&T) -> bool,
    /// The name this transaction waits under, drawn the first time it has to wait.
    waiter: Option<u64>,
    /// The variables that hold its waker while it is asleep in a retry.
    watched: Vec<Arc<dyn Erased>>,
    /// Attempts lost to other transactions since it last got anywhere (a result, or a wait).
    lost: u32,
}

impl<F, T> Unpin for Run<F, T> {}

impl<F, T> Run<F, T> {
    fn new(f: F, keep: fn(&T) -> bool) -> Self {
        Self {
            f,
            keep,
            waiter: None,
            watched: Vec::new(),
            lost: 0,
        }
    }

    /// Take the waker back from every variable it was left with: the wait is over (woken, finished or dropped).
    fn stop_watching(&mut self) {
        if let Some(waiter) = self.waiter {
            for var in self.watched.drain(..) {
                var.unwatch(waiter);
            }
        }
    }
}

impl<F, T> Drop for Run<F, T> {
    /// A transaction dropped while it waits (a cancelled task, a lost `select!`) must not leave its waker behind.
    fn drop(&mut self) {
        self.stop_watching();
    }
}

impl<T, F> Future for Run<F, T>
where
    F: FnMut(&mut Tx) -> Stm<T>,
{
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let this = self.get_mut();
        // woken through one variable, the waker is still with the others it read
        this.stop_watching();
        let mut conflicts = 0;
        loop {
            // starved: this attempt runs with no commit beside it, so nothing it reads can change under it
            let alone = (this.lost >= STARVED_AFTER).then(Alone::claim).flatten();
            let mut tx = Tx::begin();
            let attempt = (this.f)(&mut tx);
            match attempt {
                Ok(value) => {
                    if !(this.keep)(&value) || tx.commit() {
                        return Poll::Ready(value);
                    }
                    conflicts += 1;
                    this.lost += 1;
                    #[cfg(loom)]
                    loom::thread::yield_now();
                }
                Err(abort) if abort.0 == Kind::Retry => {
                    // nothing was read, so nothing can ever change to wake it: say so now instead of sleeping forever (Arrow's `BlockedIndefinitely`)
                    assert!(
                        tx.has_reads(),
                        "church-stm: a transaction retried without reading any TVar, so nothing could ever wake it"
                    );
                    this.lost = 0;
                    let waiter = *this.waiter.get_or_insert_with(waiter_id);
                    if let Some(watched) = tx.watch(waiter, cx.waker()) {
                        this.watched = watched;
                        return Poll::Pending;
                    }
                    // something it read has changed already: run again now
                    #[cfg(loom)]
                    loom::thread::yield_now();
                }
                Err(_) => {
                    conflicts += 1;
                    this.lost += 1;
                }
            }
            drop(alone);
            // the other transaction that caused the conflict needs the processor to finish: give it up (and tell loom that this loop makes no progress alone)
            #[cfg(loom)]
            loom::thread::yield_now();
            // a conflict means another transaction is committing over the same variables: backing off a little (growing with each repeat) lets it
            // finish instead of everyone running again at once
            #[cfg(not(loom))]
            if conflicts > 0 {
                for _ in 0..(1u32 << conflicts.min(8)) {
                    core::hint::spin_loop();
                }
            }
            if conflicts >= CONFLICTS_BEFORE_YIELD {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
        }
    }
}

/// Run `f` as one transaction: all its reads and writes of [`TVar`](crate::TVar)s happen at once or not at all, and it never sees a state that did not exist.
/// It runs again when something it read was committed over, and when it [`retry`](crate::Tx::retry)s it waits until a variable it read changes.
///
/// `f` may run many times and must have no effects of its own. The returned future needs no particular runtime.
pub fn atomically<T, F>(f: F) -> impl Future<Output = T>
where
    F: FnMut(&mut Tx) -> Stm<T>,
{
    Run::new(f, |_| true)
}

/// Like [`atomically`], for a transaction that can fail: when `f` returns `Ok(Err(e))` nothing it wrote is kept and `Err(e)` is the answer.
pub fn atomically_try<T, E, F>(f: F) -> impl Future<Output = Result<T, E>>
where
    F: FnMut(&mut Tx) -> Stm<Result<T, E>>,
{
    Run::new(f, Result::is_ok)
}

/// Run a transaction that never waits to its end, here and now: for state that only changes (a counter, a breaker's state, a queue that is pushed to),
/// on threads or without them. It runs again when something it read was committed over; a transaction that keeps losing runs alone (with the
/// standard library). Works without the standard library, where [`atomically_blocking`] does not exist.
///
/// # Panics
///
/// When `f` waits ([`retry`](crate::Tx::retry), [`check`](crate::check) false, a `pop` on an empty queue): with nothing that could wake it, it would
/// wait for ever. Use [`atomically`] (a future) for a transaction that may wait.
pub fn atomically_now<T, F>(mut f: F) -> T
where
    F: FnMut(&mut Tx) -> Stm<T>,
{
    let mut lost = 0u32;
    loop {
        let alone = (lost >= STARVED_AFTER).then(Alone::claim).flatten();
        let mut tx = Tx::begin();
        match f(&mut tx) {
            Ok(value) => {
                if tx.commit() {
                    return value;
                }
            }
            Err(abort) if abort.0 == Kind::Retry => {
                panic!(
                    "church-stm: a transaction run with `atomically_now` waited; use `atomically`"
                )
            }
            Err(_) => {}
        }
        drop(alone);
        lost = lost.saturating_add(1);
        // back off a little, growing with each loss, so the transaction that won can finish
        for _ in 0..(1u32 << lost.min(8)) {
            core::hint::spin_loop();
        }
        if lost.is_multiple_of(64) {
            crate::sync::pause();
        }
    }
}

#[cfg(any(loom, feature = "std"))]
struct ThreadWaker(Thread);

#[cfg(any(loom, feature = "std"))]
impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Run a future to its end on this thread, parked while it waits.
#[cfg(any(loom, feature = "std"))]
fn block_on<T>(future: impl Future<Output = T>) -> T {
    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(v) = future.as_mut().poll(&mut cx) {
            return v;
        }
        thread::park();
    }
}

/// [`atomically`] for plain threads: the calling thread sleeps while the transaction waits in a [`retry`](crate::Tx::retry).
///
/// ```
/// # use church_stm::{atomically_blocking, TVar};
/// let counter = TVar::new(0);
/// let n = atomically_blocking(|tx| tx.modify(&counter, |n| n + 1));
/// assert_eq!(n, 1);
/// ```
#[cfg(any(loom, feature = "std"))]
pub fn atomically_blocking<T, F>(f: F) -> T
where
    F: FnMut(&mut Tx) -> Stm<T>,
{
    block_on(atomically(f))
}

/// [`atomically_try`] for plain threads.
///
/// ```
/// # use church_stm::{atomically_try_blocking, TVar};
/// let balance = TVar::new(10);
/// let result = atomically_try_blocking(|tx| {
///     let b = tx.read(&balance)?;
///     tx.write(&balance, b - 20);
///     Ok(if b - 20 < 0 { Err("overdrawn") } else { Ok(b - 20) })
/// });
/// assert_eq!(result, Err("overdrawn"));
/// assert_eq!(balance.read_atomic(), 10, "the write was undone");
/// ```
#[cfg(any(loom, feature = "std"))]
pub fn atomically_try_blocking<T, E, F>(f: F) -> Result<T, E>
where
    F: FnMut(&mut Tx) -> Stm<Result<T, E>>,
{
    block_on(atomically_try(f))
}
