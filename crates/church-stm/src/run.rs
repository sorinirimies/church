//! Running a transaction: again after a conflict, asleep after a retry.

use crate::site::Counters;
use crate::tvar::{Erased, waiter_id};
use crate::tx::{Alone, Kind, Stm, Tx};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::Pin;
#[cfg(any(loom, shuttle, feature = "std"))]
use core::pin::pin;
#[cfg(any(loom, shuttle, feature = "std"))]
use core::task::Waker;
use core::task::{Context, Poll};
#[cfg(loom)]
use loom::thread::{self, Thread};
#[cfg(shuttle)]
use shuttle::thread::{self, Thread};
#[cfg(all(not(any(loom, shuttle)), feature = "std"))]
use std::task::Wake;
#[cfg(any(loom, shuttle))]
use std::task::Wake;
#[cfg(all(not(any(loom, shuttle)), feature = "std"))]
use std::thread::{self, Thread};

/// After this many conflicts in a row, give the executor a turn instead of spinning.
const CONFLICTS_BEFORE_YIELD: u32 = 64;

/// After this many lost attempts a transaction asks to run its next attempt alone, with no commit beside it. Without this a long read under a steady
/// stream of writes never ends: every write makes something it has read too new. High enough that ordinary contention never gets here.
#[cfg(not(any(loom, shuttle)))]
const STARVED_AFTER: u32 = 24;
/// Under loom, at once: so that the model explores running alone against every interleaving of the others.
#[cfg(any(loom, shuttle))]
const STARVED_AFTER: u32 = 1;

pub(crate) struct Run<F, T> {
    f: F,
    /// Whether a result is to be committed. A failed result of [`atomically_try`] is returned as it is and its writes are dropped.
    keep: fn(&T) -> bool,
    /// The name this transaction waits under, drawn the first time it has to wait.
    waiter: Option<u64>,
    /// The variables that hold its waker while it is asleep in a retry.
    watched: Vec<Arc<dyn Erased>>,
    /// Attempts lost to other transactions since it last got anywhere (a result, or a wait).
    lost: u32,
    /// Where to count what happens, when it runs at a named [`Site`](crate::Site).
    counters: Option<Arc<Counters>>,
}

impl<F, T> Unpin for Run<F, T> {}

impl<F, T> Run<F, T> {
    pub(crate) fn new(f: F, keep: fn(&T) -> bool) -> Self {
        Self {
            f,
            keep,
            waiter: None,
            watched: Vec::new(),
            lost: 0,
            counters: None,
        }
    }

    pub(crate) fn counted(f: F, keep: fn(&T) -> bool, counters: Arc<Counters>) -> Self {
        let mut run = Self::new(f, keep);
        run.counters = Some(counters);
        run
    }

    fn count(&self, what: impl FnOnce(&Counters)) {
        if let Some(c) = &self.counters {
            what(c);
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
            this.count(|c| {
                c.attempt();
                if alone.is_some() {
                    c.alone();
                }
            });
            let mut tx = Tx::begin();
            let attempt = (this.f)(&mut tx);
            match attempt {
                Ok(value) => {
                    if !(this.keep)(&value) || tx.commit() {
                        this.count(Counters::commit);
                        return Poll::Ready(value);
                    }
                    this.count(Counters::conflict);
                    conflicts += 1;
                    this.lost += 1;
                    #[cfg(any(loom, shuttle))]
                    crate::sync::pause();
                }
                Err(abort) if abort.0 == Kind::Retry => {
                    // nothing was read, so nothing can ever change to wake it: say so now instead of sleeping forever (Arrow's `BlockedIndefinitely`)
                    assert!(
                        tx.has_reads(),
                        "church-stm: a transaction retried without reading any TVar, so nothing could ever wake it"
                    );
                    this.lost = 0;
                    this.count(Counters::wait);
                    let waiter = *this.waiter.get_or_insert_with(waiter_id);
                    if let Some(watched) = tx.watch(waiter, cx.waker()) {
                        this.watched = watched;
                        return Poll::Pending;
                    }
                    // something it read has changed already: run again now
                    #[cfg(any(loom, shuttle))]
                    crate::sync::pause();
                }
                Err(_) => {
                    this.count(Counters::conflict);
                    conflicts += 1;
                    this.lost += 1;
                }
            }
            drop(alone);
            // the other transaction that caused the conflict needs the processor to finish: give it up (and tell loom that this loop makes no progress alone)
            #[cfg(any(loom, shuttle))]
            crate::sync::pause();
            // a conflict means another transaction is committing over the same variables: backing off a little (growing with each repeat) lets it
            // finish instead of everyone running again at once
            #[cfg(not(any(loom, shuttle)))]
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

#[cfg(any(loom, shuttle, feature = "std"))]
struct ThreadWaker(Thread);

#[cfg(any(loom, shuttle, feature = "std"))]
impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Run a future to its end on this thread, parked while it waits.
#[cfg(any(loom, shuttle, feature = "std"))]
pub(crate) fn block_on<T>(future: impl Future<Output = T>) -> T {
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
#[cfg(any(loom, shuttle, feature = "std"))]
pub fn atomically_blocking<T, F>(f: F) -> T
where
    F: FnMut(&mut Tx) -> Stm<T>,
{
    block_on(atomically(f))
}

/// [`atomically_try`] for plain threads.
///
/// # Errors
///
/// Returns the error produced by the transaction and discards its writes.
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
#[cfg(any(loom, shuttle, feature = "std"))]
pub fn atomically_try_blocking<T, E, F>(f: F) -> Result<T, E>
where
    F: FnMut(&mut Tx) -> Stm<Result<T, E>>,
{
    block_on(atomically_try(f))
}

/// [`atomically`], but give up when `timer` finishes first: `None` is the answer then, and nothing the transaction wrote is kept. The timer is a future **you** make
/// (`tokio::time::sleep(limit)`, a hardware timer), so this needs no runtime. A transaction that can finish in the poll the timer fires in does (it is tried first).
///
/// Use it to wait for a condition for a while, such as an item in a queue: `atomically_timeout(sleep(limit), |tx| queue.pop(tx)).await`.
pub async fn atomically_timeout<T, F, Timer>(timer: Timer, f: F) -> Option<T>
where
    F: FnMut(&mut Tx) -> Stm<T>,
    Timer: Future<Output = ()>,
{
    let mut run = Run::new(f, |_| true);
    let mut timer = core::pin::pin!(timer);
    core::future::poll_fn(|cx| {
        if let Poll::Ready(v) = Pin::new(&mut run).poll(cx) {
            return Poll::Ready(Some(v));
        }
        if timer.as_mut().poll(cx).is_ready() {
            // a transaction asleep in a retry takes its waker back
            run.stop_watching();
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

/// [`atomically_timeout`] for plain threads: waits at most `limit`, the calling thread parked meanwhile. `None` when the time ran out.
///
/// ```
/// # use church_stm::{atomically_timeout_blocking, TVar};
/// # use std::time::Duration;
/// let ready = TVar::new(false);
/// // nothing ever sets it: this waits 10 ms and gives up
/// let got = atomically_timeout_blocking(Duration::from_millis(10), |tx| {
///     if !tx.read(&ready)? { return tx.retry(); }
///     Ok(())
/// });
/// assert_eq!(got, None);
/// ```
#[cfg(all(not(any(loom, shuttle)), feature = "std"))]
pub fn atomically_timeout_blocking<T, F>(limit: core::time::Duration, f: F) -> Option<T>
where
    F: FnMut(&mut Tx) -> Stm<T>,
{
    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut run = Run::new(f, |_| true);
    let deadline = std::time::Instant::now() + limit;
    loop {
        if let Poll::Ready(v) = Pin::new(&mut run).poll(&mut cx) {
            return Some(v);
        }
        let now = std::time::Instant::now();
        if now >= deadline {
            run.stop_watching();
            return None;
        }
        thread::park_timeout(deadline - now);
    }
}
