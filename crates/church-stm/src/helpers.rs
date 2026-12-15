//! Small shared structures built from [`TVar`]s, ported from the Kotlin `arrow-resilience-kit` STM helpers: a counter, a gauge, a state machine, a
//! semaphore and a sliding rate window. Each is a handle (cheap to clone) whose operations take a [`Tx`], so several can be combined, with each
//! other or with your own variables, in one transaction.

use crate::{Stm, TVar, Tx, atomically, check};
use alloc::vec::Vec;

/// A counter.
#[derive(Debug, Clone)]
pub struct Counter {
    value: TVar<i64>,
}

impl Counter {
    /// A counter starting at `initial`.
    #[must_use]
    pub fn new(initial: i64) -> Self {
        Self {
            value: TVar::new(initial),
        }
    }

    /// The value, as seen by the transaction.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn get(&self, tx: &mut Tx) -> Stm<i64> {
        tx.read(&self.value)
    }

    /// Set the value.
    pub fn set(&self, tx: &mut Tx, value: i64) {
        tx.write(&self.value, value);
    }

    /// Add one and return the new value.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn increment(&self, tx: &mut Tx) -> Stm<i64> {
        self.add(tx, 1)
    }

    /// Subtract one and return the new value.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn decrement(&self, tx: &mut Tx) -> Stm<i64> {
        self.add(tx, -1)
    }

    /// Add `amount` (saturating) and return the new value.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn add(&self, tx: &mut Tx, amount: i64) -> Stm<i64> {
        tx.modify(&self.value, |v| v.saturating_add(amount))
    }

    /// The value now, on its own.
    #[must_use]
    pub fn value(&self) -> i64 {
        self.value.read_atomic()
    }
}

/// A value that remembers the lowest and highest it has been set to.
#[derive(Debug, Clone)]
pub struct Gauge {
    value: TVar<f64>,
    min: TVar<f64>,
    max: TVar<f64>,
}

impl Gauge {
    /// A gauge starting at `initial` (which is also its first minimum and maximum; a NaN `initial` leaves them unset until the first real value).
    #[must_use]
    pub fn new(initial: f64) -> Self {
        Self {
            value: TVar::new(initial),
            min: TVar::new(initial),
            max: TVar::new(initial),
        }
    }

    /// The value.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn get(&self, tx: &mut Tx) -> Stm<f64> {
        tx.read(&self.value)
    }

    /// Set the value and widen the minimum and maximum if it falls outside them. A NaN is ignored: it is neither lower nor higher than anything.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn set(&self, tx: &mut Tx, value: f64) -> Stm<()> {
        if value.is_nan() {
            return Ok(());
        }
        tx.write(&self.value, value);
        // a gauge that started at NaN has no minimum or maximum yet: the first real value is both
        let min = tx.read(&self.min)?;
        if value < min || min.is_nan() {
            tx.write(&self.min, value);
        }
        let max = tx.read(&self.max)?;
        if value > max || max.is_nan() {
            tx.write(&self.max, value);
        }
        Ok(())
    }

    /// The lowest value set.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn min(&self, tx: &mut Tx) -> Stm<f64> {
        tx.read(&self.min)
    }

    /// The highest value set.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn max(&self, tx: &mut Tx) -> Stm<f64> {
        tx.read(&self.max)
    }

    /// The value now, on its own.
    #[must_use]
    pub fn value(&self) -> f64 {
        self.value.read_atomic()
    }
}

/// A state, changed only by a transition you ask for, with the guarded form `transition_if` that makes a state machine safe to share.
pub struct StateMachine<S> {
    state: TVar<S>,
}

impl<S> Clone for StateMachine<S> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
        }
    }
}

impl<S: core::fmt::Debug + Send + Sync + 'static> core::fmt::Debug for StateMachine<S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("StateMachine")
            .field("state", &self.state)
            .finish()
    }
}

impl<S: Clone + PartialEq + Send + Sync + 'static> StateMachine<S> {
    /// A machine in `initial`.
    #[must_use]
    pub fn new(initial: S) -> Self {
        Self {
            state: TVar::new(initial),
        }
    }

    /// The state.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn current(&self, tx: &mut Tx) -> Stm<S> {
        tx.read(&self.state)
    }

    /// Go to `to`, whatever the state is.
    pub fn transition(&self, tx: &mut Tx, to: S) {
        tx.write(&self.state, to);
    }

    /// Go to `to` only when the state is `from`; `true` when it did. The check and the change are one step: of several callers racing for the same
    /// transition, exactly one gets `true`.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn transition_if(&self, tx: &mut Tx, from: &S, to: S) -> Stm<bool> {
        if tx.read(&self.state)? == *from {
            tx.write(&self.state, to);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Wait until the state is `wanted`.
    ///
    /// # Errors
    ///
    /// A retry while it is not.
    pub fn await_state(&self, tx: &mut Tx, wanted: &S) -> Stm<()> {
        check(tx.read(&self.state)? == *wanted)
    }

    /// The state now, on its own.
    #[must_use]
    pub fn state(&self) -> S {
        self.state.read_atomic()
    }
}

/// A counting semaphore.
///
/// [`try_acquire`](Semaphore::try_acquire) answers at once; [`acquire`](Semaphore::acquire) waits for a permit, and a waiting acquire is woken by a release
/// without polling.
#[derive(Debug, Clone)]
pub struct Semaphore {
    permits: TVar<usize>,
    max: usize,
}

impl Semaphore {
    /// A semaphore with `permits` permits, which is also the most it ever holds.
    #[must_use]
    pub fn new(permits: usize) -> Self {
        Self {
            permits: TVar::new(permits),
            max: permits,
        }
    }

    /// Take a permit if there is one; `false` when there is none.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn try_acquire(&self, tx: &mut Tx) -> Stm<bool> {
        let n = tx.read(&self.permits)?;
        if n == 0 {
            return Ok(false);
        }
        tx.write(&self.permits, n - 1);
        Ok(true)
    }

    /// Take a permit, waiting for one.
    ///
    /// # Errors
    ///
    /// A retry while there is none.
    pub fn acquire(&self, tx: &mut Tx) -> Stm<()> {
        let n = tx.read(&self.permits)?;
        check(n > 0)?;
        tx.write(&self.permits, n - 1);
        Ok(())
    }

    /// Give a permit back. A release beyond the number the semaphore was made with is ignored: it cannot hand out more than it has.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn release(&self, tx: &mut Tx) -> Stm<()> {
        let n = tx.read(&self.permits)?;
        if n < self.max {
            tx.write(&self.permits, n + 1);
        }
        Ok(())
    }

    /// The permits free, as the transaction sees them.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn available(&self, tx: &mut Tx) -> Stm<usize> {
        tx.read(&self.permits)
    }

    /// Take a permit, waiting for one, on its own (no other transaction to join).
    pub async fn acquire_now(&self) {
        atomically(|tx| self.acquire(tx)).await;
    }

    /// The permits free now, on its own.
    #[must_use]
    pub fn available_now(&self) -> usize {
        self.permits.read_atomic()
    }
}

/// A sliding window of request times: at most `max` in any `window_ms`.
#[derive(Debug, Clone)]
pub struct RateWindow {
    requests: TVar<Vec<u64>>,
    window_ms: u64,
}

impl RateWindow {
    /// A window of `window_ms` milliseconds.
    #[must_use]
    pub fn new(window_ms: u64) -> Self {
        Self {
            requests: TVar::new(Vec::new()),
            window_ms,
        }
    }

    fn live(&self, requests: &[u64], now_ms: u64) -> Vec<u64> {
        requests
            .iter()
            .copied()
            .filter(|t| now_ms.saturating_sub(*t) < self.window_ms)
            .collect()
    }

    /// Record a request at `now_ms` if fewer than `max` happened in the window; `false` (and nothing recorded) otherwise. The time is an argument, so
    /// the window is deterministic to test.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn try_acquire(&self, tx: &mut Tx, max: usize, now_ms: u64) -> Stm<bool> {
        let recorded = tx.read(&self.requests)?;
        let mut live = self.live(&recorded, now_ms);
        let ok = live.len() < max;
        if ok {
            live.push(now_ms);
        }
        // a refusal with nothing to forget changes nothing: leave the variable alone, so it wakes and conflicts with no one
        if live.len() != recorded.len() || ok {
            tx.write(&self.requests, live);
        }
        Ok(ok)
    }

    /// [`try_acquire`](Self::try_acquire) that says how long to wait when there is no room: `Err(ms)` is the time until the oldest request leaves
    /// the window (at least 1), which is what a `Retry-After` header wants.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn acquire_or_wait(&self, tx: &mut Tx, max: usize, now_ms: u64) -> Stm<Result<(), u64>> {
        if self.try_acquire(tx, max, now_ms)? {
            return Ok(Ok(()));
        }
        // the refusal above left the live requests in the variable (or in this transaction's write of them)
        let oldest = tx.read(&self.requests)?.iter().copied().min();
        let wait = oldest.map_or(self.window_ms, |t| {
            t.saturating_add(self.window_ms).saturating_sub(now_ms)
        });
        Ok(Err(wait.max(1)))
    }

    /// How many requests are in the window at `now_ms`.
    ///
    /// # Errors
    ///
    /// An [`Abort`](crate::Abort) to pass on with `?`.
    pub fn count(&self, tx: &mut Tx, now_ms: u64) -> Stm<usize> {
        let recorded = tx.read(&self.requests)?;
        let live = self.live(&recorded, now_ms);
        let n = live.len();
        // forget what has left the window; with nothing to forget this stays a read
        if n != recorded.len() {
            tx.write(&self.requests, live);
        }
        Ok(n)
    }

    /// Forget every request.
    pub fn reset(&self, tx: &mut Tx) {
        tx.write(&self.requests, Vec::new());
    }
}
