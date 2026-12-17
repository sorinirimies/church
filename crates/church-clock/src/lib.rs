//! One `Clock` for the church crates: **monotonic milliseconds since any fixed start**, given by the caller.
//!
//! `church-seal` takes a `now_ms`, `church-resilience` takes a [`Clock`], `church-schedule`'s `Deadlines` takes a `now_ms`: they all mean the same thing, and this crate
//! is where it is said once. A reading is only ever compared with another reading of the same clock (an age, a window, a deadline), so the start does not
//! matter, but it must not go back: the wall clock (`SystemTime`) can jump in both directions and is the wrong thing to give. For a state shared between
//! processes, where every instance must agree what time it is, a wall clock is the point: that is the one exception, and it is named
//! (`church_resilience::EpochClock`).
//!
//! ```
//! # #[cfg(feature = "std")]
//! # {
//! use church_clock::{Clock, ManualClock};
//!
//! let clock = ManualClock::new();
//! let started = clock.now_ms();
//! clock.advance_ms(250); // a test moves time by hand, nothing sleeps
//! assert_eq!(clock.now_ms() - started, 250);
//! # }
//! ```

#![cfg_attr(not(feature = "std"), no_std)]

/// The README examples are compiled with the documentation tests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

/// A source of milliseconds since some fixed moment. **Monotonic: it never goes back**, and it is not the wall clock (it says nothing about the date).
pub trait Clock: Send + Sync {
    /// Milliseconds since this clock started.
    fn now_ms(&self) -> u64;
}

impl<C: Clock + ?Sized> Clock for &C {
    fn now_ms(&self) -> u64 {
        (**self).now_ms()
    }
}

#[cfg(feature = "std")]
impl<C: Clock + ?Sized> Clock for std::sync::Arc<C> {
    fn now_ms(&self) -> u64 {
        (**self).now_ms()
    }
}

#[cfg(feature = "std")]
impl<C: Clock + ?Sized> Clock for Box<C> {
    fn now_ms(&self) -> u64 {
        (**self).now_ms()
    }
}

/// A moment by which something must be done: on a [`Clock`], as milliseconds since its start. One value carried through a chain of calls (policies, nodes) so that they
/// share one budget instead of each adding a timeout of its own. A value, no clock inside: pass the clock to ask how much is left.
///
/// ```
/// # #[cfg(feature = "std")]
/// # {
/// use church_clock::{Clock, Deadline, ManualClock};
/// use core::time::Duration;
///
/// let clock = ManualClock::new();
/// let deadline = Deadline::after(&clock, Duration::from_millis(500));
/// clock.advance_ms(200);
/// assert_eq!(deadline.remaining(&clock), Duration::from_millis(300));
/// clock.advance_ms(300);
/// assert!(deadline.is_expired(&clock));
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Deadline(u64);

impl Deadline {
    /// The deadline at `ms` on the clock it will be asked with.
    #[must_use]
    pub const fn at_ms(ms: u64) -> Self {
        Self(ms)
    }

    /// `after` from now on `clock` (saturating at the end of time).
    #[must_use]
    pub fn after(clock: &(impl Clock + ?Sized), after: core::time::Duration) -> Self {
        let ms = u64::try_from(after.as_millis()).unwrap_or(u64::MAX);
        Self(clock.now_ms().saturating_add(ms))
    }

    /// When it is, in milliseconds on the clock.
    #[must_use]
    pub const fn as_ms(self) -> u64 {
        self.0
    }

    /// The time left on `clock`: zero when it has passed.
    #[must_use]
    pub fn remaining(self, clock: &(impl Clock + ?Sized)) -> core::time::Duration {
        core::time::Duration::from_millis(self.0.saturating_sub(clock.now_ms()))
    }

    /// Whether no time is left on `clock` (a deadline is met at the very moment it is: nothing remains then).
    #[must_use]
    pub fn is_expired(self, clock: &(impl Clock + ?Sized)) -> bool {
        clock.now_ms() >= self.0
    }

    /// The earlier of two deadlines: a call under both must meet the first.
    #[must_use]
    pub fn earlier(self, other: Self) -> Self {
        Self(self.0.min(other.0))
    }
}

/// The real clock: milliseconds since it was made (`Instant`, so it never goes back).
#[cfg(feature = "std")]
#[derive(Debug, Clone)]
pub struct SystemClock {
    start: std::time::Instant,
}

#[cfg(feature = "std")]
impl SystemClock {
    /// A clock that starts now.
    #[must_use]
    pub fn new() -> Self {
        Self {
            start: std::time::Instant::now(),
        }
    }
}

#[cfg(feature = "std")]
impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "std")]
impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

/// A clock you move by hand, for tests: the clones share one time.
#[cfg(feature = "std")]
#[derive(Debug, Clone, Default)]
pub struct ManualClock {
    now: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

#[cfg(feature = "std")]
impl ManualClock {
    /// A clock at 0 ms.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Move the clock forward (saturating at the end of time).
    pub fn advance_ms(&self, ms: u64) {
        use std::sync::atomic::Ordering::SeqCst;
        let mut seen = self.now.load(SeqCst);
        while let Err(now) =
            self.now
                .compare_exchange_weak(seen, seen.saturating_add(ms), SeqCst, SeqCst)
        {
            seen = now;
        }
    }

    /// Set the clock. A test that sets it lower than it was is testing a clock that goes back: a thing a [`Clock`] must not do, and what the callers are
    /// built to survive.
    pub fn set_ms(&self, ms: u64) {
        self.now.store(ms, std::sync::atomic::Ordering::SeqCst);
    }
}

#[cfg(feature = "std")]
impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.now.load(std::sync::atomic::Ordering::SeqCst)
    }
}
