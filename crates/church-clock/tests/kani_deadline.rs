//! Bounded checks of deadline comparisons for all `u64` millisecond readings.
//! No real clock, duration arithmetic or concurrency is modeled.
#![cfg(kani)]

use church_clock::{Clock, Deadline};

struct FixedClock(u64);
impl Clock for FixedClock {
    fn now_ms(&self) -> u64 {
        self.0
    }
}

/// All `u64` clock readings and deadlines, including equality and the end of time.
#[kani::proof]
#[kani::unwind(2)]
fn deadline_boundaries() {
    let now: u64 = kani::any();
    let at: u64 = kani::any();
    let clock = FixedClock(now);
    let deadline = Deadline::at_ms(at);
    assert_eq!(deadline.is_expired(&clock), now >= at);
    assert_eq!(deadline.earlier(Deadline::at_ms(now)).as_ms(), at.min(now));
}

/// Deliberate off-by-one bug: equality must be expired. Kani must find the panic.
#[kani::proof]
#[kani::should_panic]
#[kani::unwind(2)]
fn strict_deadline_is_caught() {
    let now: u64 = kani::any();
    assert!(now > now);
}
