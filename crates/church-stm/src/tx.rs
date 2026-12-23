//! A transaction: its read and write logs, validation and commit.
//!
//! The scheme is the one of TL2: a global clock counts commits; a transaction notes the clock when it starts (its read version) and refuses to read
//! anything committed after it, so it never sees half of someone else's commit (a transaction that did would be a zombie, acting on a state that
//! never existed). Writes are kept in a log and installed by a commit that locks only the variables it writes, after checking that nothing the
//! transaction read has changed.

use crate::map::HashMap;
use crate::sync::{Arc, AtomicU64, Ordering};
use crate::tvar::{Erased, Locked, TVar, Waiters};
use alloc::vec::Vec;
use core::any::Any;
use core::task::Waker;
use smallvec::SmallVec;

#[cfg(not(any(loom, shuttle)))]
static CLOCK: AtomicU64 = AtomicU64::new(0);
#[cfg(loom)]
loom::lazy_static! {
    static ref CLOCK: AtomicU64 = AtomicU64::new(0);
}
#[cfg(shuttle)]
shuttle::lazy_static! {
    static ref CLOCK: AtomicU64 = AtomicU64::new(0);
}

/// How many counters the commits in flight are spread over. With many threads one shared counter is a cache line that every write commit must own in turn, which
/// makes commits to different variables wait for each other: each thread counts on a counter of its own (several threads may share one), and the rare transaction that
/// has to know that no commit is in flight adds them up. Loom and chips without threads have one.
#[cfg(all(not(any(loom, shuttle)), feature = "std"))]
const STRIPES: usize = 64;
#[cfg(not(all(not(any(loom, shuttle)), feature = "std")))]
const STRIPES: usize = 1;

/// A counter alone on its cache line (128 bytes covers the adjacent-line prefetch of x86 and the lines of Apple chips).
#[repr(align(128))]
struct Stripe(AtomicU64);

/// The gate between ordinary commits and a transaction that runs alone: the commits in flight (from their first lock to their last install), counted per stripe, and
/// a flag set by a transaction that has lost too often and now runs with no commit beside it.
///
/// A commit adds one to its stripe and then looks at the flag; a transaction that wants to run alone sets the flag and then waits for every stripe to be empty. Both
/// orders are sequentially consistent, so one of the two always sees the other: either the commit sees the flag and steps back, or the claim sees the commit and waits.
struct Gate {
    alone: AtomicU64,
    counts: [Stripe; STRIPES],
}

impl Gate {
    #[cfg(not(any(loom, shuttle)))]
    const fn new() -> Self {
        Self {
            alone: AtomicU64::new(0),
            counts: [const { Stripe(AtomicU64::new(0)) }; STRIPES],
        }
    }

    #[cfg(any(loom, shuttle))]
    fn new() -> Self {
        Self {
            alone: AtomicU64::new(0),
            counts: core::array::from_fn(|_| Stripe(AtomicU64::new(0))),
        }
    }

    fn in_flight(&self) -> u64 {
        self.counts.iter().map(|s| s.0.load(Ordering::SeqCst)).sum()
    }
}

#[cfg(not(any(loom, shuttle)))]
static GATE: Gate = Gate::new();
#[cfg(loom)]
loom::lazy_static! {
    static ref GATE: Gate = Gate::new();
}
#[cfg(shuttle)]
shuttle::lazy_static! {
    static ref GATE: Gate = Gate::new();
}

/// The stripe of the calling thread: threads are dealt the stripes in turn the first time they commit.
#[cfg(all(not(any(loom, shuttle)), feature = "std"))]
fn my_stripe() -> usize {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    std::thread_local! {
        static MINE: usize = usize::try_from(NEXT.fetch_add(1, Ordering::Relaxed) % STRIPES as u64).unwrap_or(0);
    }
    MINE.with(|m| *m)
}
#[cfg(not(all(not(any(loom, shuttle)), feature = "std")))]
fn my_stripe() -> usize {
    0
}

/// A commit's pass through the gate; gives it back when dropped.
struct InFlight {
    /// The stripe it was counted on; `None` when a transaction that runs alone on this thread is the one committing (it holds the gate itself).
    stripe: Option<usize>,
}

impl InFlight {
    /// `None` while a transaction runs alone: the commit gives up and runs again.
    fn enter() -> Option<Self> {
        if crate::sync::runs_alone() {
            return Some(Self { stripe: None });
        }
        let i = my_stripe();
        GATE.counts[i].0.fetch_add(1, Ordering::SeqCst);
        if GATE.alone.load(Ordering::SeqCst) != 0 {
            GATE.counts[i].0.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        Some(Self { stripe: Some(i) })
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(i) = self.stripe {
            GATE.counts[i].0.fetch_sub(1, Ordering::SeqCst);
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
            || GATE.alone.fetch_or(1, Ordering::SeqCst) != 0
        {
            return None;
        }
        // the commits already past the gate finish first: each holds it for the few instructions of an install
        while GATE.in_flight() != 0 {
            crate::sync::pause();
        }
        crate::sync::set_runs_alone(true);
        Some(Self(()))
    }
}

impl Drop for Alone {
    fn drop(&mut self) {
        crate::sync::set_runs_alone(false);
        GATE.alone.fetch_and(!1, Ordering::SeqCst);
    }
}

/// The next version of the clock: one more than the last commit's.
pub(crate) fn next_version() -> u64 {
    CLOCK.fetch_add(1, Ordering::SeqCst) + 1
}

/// Commit one variable alone (see [`Erased::commit_one`]), spinning a little while another commit holds it. The caller has passed the gate.
fn wake_waiters(waiters: Waiters) {
    for (_, waker) in waiters {
        waker.wake();
    }
}

pub(crate) fn commit_one(
    var: &dyn Erased,
    seen: Option<u64>,
    value: &Arc<dyn Any + Send + Sync>,
) -> Result<Waiters, Locked> {
    let mut spins = 0;
    loop {
        match var.commit_one(seen, Arc::clone(value), next_version) {
            Err(Locked::Busy) if spins < SPINS => {
                spins += 1;
                core::hint::spin_loop();
                #[cfg(any(loom, shuttle))]
                crate::sync::pause();
            }
            other => return other,
        }
    }
}

/// How many times a one-variable update tries before it hands over to a full transaction (which can claim to run alone, so it always ends).
const FAST_TRIES: u32 = 24;

/// Read `var`, compute its new value with `f` (no lock is held while `f` runs, so it may do anything, and runs again when someone wrote in between)
/// and install it: a transaction of one variable with no logs. It passes the gate and draws its version from the clock like any commit, so a
/// transaction running alone and the readers of the clock cannot tell the difference.
pub(crate) fn update_one<T, R>(var: &TVar<T>, mut f: impl FnMut(&T) -> (T, R)) -> R
where
    T: Clone + Send + Sync + 'static,
{
    for _ in 0..FAST_TRIES {
        let Some((version, current)) = var.inner.snapshot() else {
            crate::sync::pause();
            continue;
        };
        let (value, result) = f(&current);
        drop(current);
        let Some(in_flight) = InFlight::enter() else {
            break;
        };
        let value: Arc<dyn Any + Send + Sync> = Arc::new(value);
        match commit_one(&*var.inner, Some(version), &value) {
            Ok(woken) => {
                drop(in_flight);
                wake_waiters(woken);
                return result;
            }
            Err(_) => drop(in_flight),
        }
    }
    // it keeps losing: a full transaction has the means to win in the end
    crate::run::atomically_now(|tx| {
        let current = tx.read(var)?;
        let (value, result) = f(&current);
        tx.write(var, value);
        Ok(result)
    })
}

/// Replace the value of `var` without looking at it: a blind write.
pub(crate) fn store_one<T>(var: &TVar<T>, value: T)
where
    T: Clone + Send + Sync + 'static,
{
    // one allocation, made once; a copy of the value is made only if the short way keeps failing
    let value = Arc::new(value);
    let boxed: Arc<dyn Any + Send + Sync> = value.clone();
    for _ in 0..FAST_TRIES {
        let Some(in_flight) = InFlight::enter() else {
            break;
        };
        let done = commit_one(&*var.inner, None, &boxed);
        drop(in_flight);
        if let Ok(woken) = done {
            wake_waiters(woken);
            return;
        }
        crate::sync::pause();
    }
    crate::run::atomically_now(|tx| {
        tx.write(var, T::clone(&value));
        Ok(())
    });
}

/// How many times a commit tries a lock another commit holds before it gives up and runs again.
#[cfg(not(any(loom, shuttle)))]
const SPINS: u32 = 64;
/// Under loom a spin is a wasted interleaving to explore.
#[cfg(loom)]
const SPINS: u32 = 0;
/// Shuttle explores sampled schedules; one spin also keeps the retry path exercised.
#[cfg(shuttle)]
const SPINS: u32 = 1;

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
    list: SmallVec<[ReadEntry; 4]>,
    index: Option<HashMap<u64, usize>>,
}

impl Reads {
    fn new() -> Self {
        Self {
            list: SmallVec::new(),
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
struct Writes(SmallVec<[(u64, WriteEntry); 2]>);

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
        let Some(in_flight) = InFlight::enter() else {
            return false;
        };
        // one variable written, and nothing else read: take it, check it and install, in one visit to the variable
        if let [(id, w)] = self.writes.0.as_slice() {
            let seen = match self.reads.list.as_slice() {
                [] => Some(None),
                [r] if r.id == *id => Some(Some(r.version)),
                _ => None,
            };
            if let Some(seen) = seen {
                return match commit_one(&*w.var, seen, &w.value) {
                    Ok(woken) => {
                        // the gate is given back before the wake-ups, as in `update_one`: a transaction waiting to run alone need not wait for them
                        drop(in_flight);
                        wake_waiters(woken);
                        true
                    }
                    Err(_) => false,
                };
            }
        }
        // Check the erased types before taking any reservations so this invariant cannot cause a partial commit.
        assert!(
            self.writes
                .0
                .iter()
                .all(|(_, w)| w.var.accepts_value(&*w.value)),
            "STM writes must hold their variables' types"
        );
        // the writes are sorted, so the locks held at any moment are the first `held` of them: no list is kept to know which to give back
        let release = |held: usize| {
            self.writes.0[..held]
                .iter()
                .for_each(|(_, w)| w.var.unlock())
        };
        for (held, (id, w)) in self.writes.0.iter().enumerate() {
            // a variable that was read too is checked as it is taken: one visit for both
            let seen = self.reads.get(*id).map(|r| r.version);
            // a lock is held only for the few instructions of an install: a short spin usually gets it, and avoids a whole attempt run again
            let mut got = w.var.try_lock_at(seen);
            for _ in 0..SPINS {
                if got != Locked::Busy {
                    break;
                }
                core::hint::spin_loop();
                got = w.var.try_lock_at(seen);
            }
            if got != Locked::Got {
                release(held);
                return false;
            }
        }
        // what was only read must still be at the version that was read (what was also written is checked above, with the lock)
        let valid = self
            .reads
            .list
            .iter()
            .all(|r| self.writes.find(r.id).is_ok() || r.var.version() == Some(r.version));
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
            .map(|(_, waker)| waker)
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

#[cfg(all(test, not(any(loom, shuttle)), feature = "std"))]
mod gate_tests {
    use super::*;
    use std::sync::Mutex as StdMutex;

    /// The gate is one for the whole process, and these tests look at all of it: they take turns.
    static TURN: StdMutex<()> = StdMutex::new(());

    fn turn() -> std::sync::MutexGuard<'static, ()> {
        TURN.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[test]
    fn a_commit_counts_on_its_stripe_and_gives_it_back() {
        let _t = turn();
        let before = GATE.in_flight();
        let a = InFlight::enter().expect("open");
        let b = InFlight::enter().expect("open");
        assert_eq!(GATE.in_flight(), before + 2);
        drop(a);
        assert_eq!(GATE.in_flight(), before + 1);
        drop(b);
        assert_eq!(GATE.in_flight(), before);
    }

    #[test]
    fn threads_are_dealt_different_stripes_and_all_counts_return_to_zero_after_a_storm() {
        let _t = turn();
        let stripes: Vec<usize> = (0..STRIPES * 2)
            .map(|_| std::thread::spawn(my_stripe).join().expect("a thread"))
            .collect();
        let distinct: std::collections::BTreeSet<_> = stripes.iter().collect();
        assert_eq!(
            distinct.len(),
            STRIPES,
            "every stripe is used: {distinct:?}"
        );
        let vars: Vec<TVar<u64>> = (0..8).map(TVar::new).collect();
        let hs: Vec<_> = (0..32)
            .map(|t| {
                let vars = vars.clone();
                std::thread::spawn(move || {
                    for i in 0..200usize {
                        let v = &vars[(t + i) % vars.len()];
                        if i % 2 == 0 {
                            v.modify_atomic(|n| n + 1);
                        } else {
                            v.write_atomic(1);
                        }
                    }
                })
            })
            .collect();
        hs.into_iter().for_each(|h| h.join().expect("a thread"));
        assert_eq!(GATE.in_flight(), 0, "no commit left itself counted");
        assert!(GATE.counts.iter().all(|s| s.0.load(Ordering::SeqCst) == 0));
    }

    #[test]
    fn a_transaction_that_runs_alone_waits_for_a_commit_in_flight_on_another_thread_and_shuts_the_gate()
     {
        let _t = turn();
        // Wait until the holder really is in flight: a fixed sleep is flaky on slow CI runners.
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let held = std::thread::spawn(move || {
            let guard = InFlight::enter().expect("open");
            entered_tx.send(()).expect("signal");
            std::thread::sleep(std::time::Duration::from_millis(100));
            drop(guard);
        });
        entered_rx.recv().expect("holder entered");
        let started = std::time::Instant::now();
        let alone = Alone::claim().expect("claimed");
        assert!(
            started.elapsed() >= std::time::Duration::from_millis(60),
            "it waited for the commit that was past the gate: {:?}",
            started.elapsed()
        );
        assert_eq!(GATE.in_flight(), 0);
        // while it runs alone, a commit on another thread is turned away, and on this one it passes (it is the one alone)
        assert!(
            std::thread::spawn(|| InFlight::enter().is_none())
                .join()
                .expect("a thread")
        );
        assert!(InFlight::enter().expect("the one alone").stripe.is_none());
        // a second claim does not get it
        assert!(
            std::thread::spawn(|| Alone::claim().is_none())
                .join()
                .expect("a thread")
        );
        drop(alone);
        assert!(
            std::thread::spawn(|| InFlight::enter().is_some())
                .join()
                .expect("a thread"),
            "open again"
        );
        held.join().expect("the holder");
        assert_eq!(GATE.in_flight(), 0);
    }

    #[test]
    fn a_commit_turned_away_leaves_no_count_behind() {
        let _t = turn();
        let alone = Alone::claim().expect("claimed");
        for _ in 0..10 {
            std::thread::spawn(|| assert!(InFlight::enter().is_none()))
                .join()
                .expect("a thread");
        }
        drop(alone);
        assert_eq!(GATE.in_flight(), 0);
    }
}
