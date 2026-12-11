//! Time as an argument: every pattern that looks at the clock takes a [`Clock`], so tests move it by hand instead of sleeping.

#[cfg(not(feature = "std"))]
use crate::sync::AtomicU64;
use alloc::sync::Arc;
#[cfg(not(feature = "std"))]
use core::sync::atomic::Ordering;

/// The one clock trait of the church crates, from `church-clock`: monotonic milliseconds, never the wall clock.
pub use church_clock::Clock;
/// The real clock (`Instant`), from `church-clock`.
#[cfg(feature = "std")]
pub use church_clock::SystemClock;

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

/// A clock you move by hand, for tests: shared between clones (`church-clock`'s).
#[cfg(feature = "std")]
pub use church_clock::ManualClock;

/// A clock you move by hand, for tests: shared between clones. Without `std` it is this one, on the crate's own 64-bit counter (a chip may have no 64-bit atomics).
#[cfg(not(feature = "std"))]
#[derive(Debug, Clone, Default)]
pub struct ManualClock {
    now: Arc<AtomicU64>,
}

#[cfg(not(feature = "std"))]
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

#[cfg(not(feature = "std"))]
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
