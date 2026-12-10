//! Time as an argument: every pattern that looks at the clock takes a [`Clock`], so tests move it by hand instead of sleeping.

use crate::sync::AtomicU64;
use alloc::sync::Arc;
use core::sync::atomic::Ordering;
#[cfg(feature = "std")]
use std::time::Instant;

/// A source of milliseconds since some fixed moment. **Monotonic: it never goes back**, and it is not the wall clock (it says nothing about the date).
/// `church_seal` takes the same kind of `now_ms`: give it this clock's reading, not the time of day.
pub trait Clock: Send + Sync {
    /// Milliseconds since this clock started.
    fn now_ms(&self) -> u64;
}

/// The real clock: milliseconds since it was made.
#[cfg(feature = "std")]
#[derive(Debug, Clone)]
pub struct SystemClock {
    start: Instant,
}

#[cfg(feature = "std")]
impl SystemClock {
    /// A clock that starts now.
    #[must_use]
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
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

/// The wall clock: milliseconds since the Unix epoch. For state shared between processes (a distributed limiter or breaker), where every instance must agree what time it
/// is; the instances' clocks must be synchronised (NTP) to within the windows they use.
#[cfg(feature = "std")]
#[derive(Debug, Clone, Copy, Default)]
pub struct EpochClock;

#[cfg(feature = "std")]
impl Clock for EpochClock {
    fn now_ms(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }
}

/// [`EpochClock`], ready to share.
#[cfg(feature = "std")]
#[must_use]
pub fn epoch_clock() -> SharedClock {
    Arc::new(EpochClock)
}

/// A clock you move by hand, for tests: shared between clones.
#[derive(Debug, Clone, Default)]
pub struct ManualClock {
    now: Arc<AtomicU64>,
}

impl ManualClock {
    /// A clock at 0 ms.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Move the clock forward.
    pub fn advance_ms(&self, ms: u64) {
        self.now.fetch_add(ms, Ordering::SeqCst);
    }

    /// Set the clock.
    pub fn set_ms(&self, ms: u64) {
        self.now.store(ms, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.now.load(Ordering::SeqCst)
    }
}

/// A shared clock handle.
pub type SharedClock = Arc<dyn Clock>;

/// The real clock, ready to share.
#[cfg(feature = "std")]
#[must_use]
pub fn system_clock() -> SharedClock {
    Arc::new(SystemClock::new())
}

/// The clock of the timer in use ([`set_timer`](crate::set_timer)): without the standard library there is no system clock, and the timer's is the
/// one the policies sleep by.
#[cfg(not(feature = "std"))]
#[must_use]
pub fn system_clock() -> SharedClock {
    Arc::new(TimerClock)
}

/// Milliseconds on the timer in use.
#[cfg(not(feature = "std"))]
#[derive(Debug, Clone, Copy, Default)]
struct TimerClock;

#[cfg(not(feature = "std"))]
impl Clock for TimerClock {
    fn now_ms(&self) -> u64 {
        u64::try_from(crate::runtime::now().as_millis()).unwrap_or(u64::MAX)
    }
}
