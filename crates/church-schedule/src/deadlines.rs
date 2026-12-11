//! [`Deadlines`]: a set of timers for a state machine that keeps no clock. It stores *when* things are due and says what is due *now*; the caller owns time:
//! it passes `now_ms` in, sleeps until [`Deadlines::next`] by whatever means it has (a tokio sleep, a hardware timer, the next loop turn), and then asks
//! for what [`Deadlines::pop_due`] gives.
//!
//! `now_ms` is monotonic milliseconds since any fixed start (never the wall clock); what is stored and what is asked is in the same unit and the same
//! start. Nothing here reads a time, so a test advances it by passing a bigger number.
//!
//! Timers fire in order of their deadline, and timers with the same deadline in the order they were set (a moved one keeps its place in that order). A timer can be moved or cancelled by its [`TimerId`].
//!
//! ```
//! use church_schedule::Deadlines;
//!
//! let mut timers = Deadlines::new();
//! let resend = timers.insert(250, "resend 7");
//! timers.insert(100, "ack overdue");
//! assert_eq!(timers.next(), Some(100)); // sleep until then
//! assert_eq!(timers.pop_due(100), Some("ack overdue"));
//! assert_eq!(timers.pop_due(100), None); // nothing else is due yet
//! timers.cancel(resend); // the ack came
//! assert!(timers.is_empty());
//! ```

use alloc::collections::BTreeMap;
use core::time::Duration;

/// A timer that was set, to cancel or move it. Not reused within one set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TimerId(u64);

/// A set of timers carrying a value each. See the module docs above.
#[derive(Debug, Clone)]
pub struct Deadlines<T> {
    /// By deadline, then by the order set.
    due: BTreeMap<(u64, u64), T>,
    /// Where each timer is in `due`.
    at: BTreeMap<u64, u64>,
    next_id: u64,
}

impl<T> Default for Deadlines<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Deadlines<T> {
    /// No timers.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            due: BTreeMap::new(),
            at: BTreeMap::new(),
            next_id: 0,
        }
    }

    /// Set a timer due at `at_ms`, carrying `value`.
    pub fn insert(&mut self, at_ms: u64, value: T) -> TimerId {
        let id = self.next_id;
        self.next_id += 1;
        self.due.insert((at_ms, id), value);
        self.at.insert(id, at_ms);
        TimerId(id)
    }

    /// Set a timer due `delay` after `now_ms` (what a [`Schedule`](crate::Schedule) gives): a delay too long for the clock saturates at the end of time.
    pub fn after(&mut self, now_ms: u64, delay: Duration, value: T) -> TimerId {
        let ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        self.insert(now_ms.saturating_add(ms), value)
    }

    /// Cancel a timer: its value, or `None` when it already fired or was cancelled.
    pub fn cancel(&mut self, id: TimerId) -> Option<T> {
        let at = self.at.remove(&id.0)?;
        self.due.remove(&(at, id.0))
    }

    /// Move a timer to `at_ms`; whether it was there. Among timers with the same deadline it keeps its place by the order it was first set.
    pub fn reschedule(&mut self, id: TimerId, at_ms: u64) -> bool {
        let Some(old) = self.at.get_mut(&id.0) else {
            return false;
        };
        let Some(value) = self.due.remove(&(*old, id.0)) else {
            return false;
        };
        *old = at_ms;
        self.due.insert((at_ms, id.0), value);
        true
    }

    /// When the first timer is due: sleep until then.
    #[must_use]
    pub fn next(&self) -> Option<u64> {
        self.due.keys().next().map(|(at, _)| *at)
    }

    /// The first timer that is due at `now_ms` (its deadline is not after it), removed; `None` when none is. Ask again for the next.
    pub fn pop_due(&mut self, now_ms: u64) -> Option<T> {
        let &(at, id) = self.due.keys().next()?;
        if at > now_ms {
            return None;
        }
        self.at.remove(&id);
        self.due.remove(&(at, id))
    }

    /// Every timer due at `now_ms`, in the order they fire, removed.
    pub fn drain_due(&mut self, now_ms: u64) -> impl Iterator<Item = T> + '_ {
        core::iter::from_fn(move || self.pop_due(now_ms))
    }

    /// How many timers are set.
    #[must_use]
    pub fn len(&self) -> usize {
        self.due.len()
    }

    /// Whether none is.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.due.is_empty()
    }
}
