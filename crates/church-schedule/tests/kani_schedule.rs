//! Bounded checks of schedule delays.
#![cfg(kani)]

use church_schedule::Schedule;
use std::time::Duration;

/// Two linear retries with any `u32` millisecond base and cap: the delays are capped,
/// non-decreasing and match saturating multiplication for the first two attempts.
#[kani::proof]
#[kani::unwind(3)]
fn linear_delays_are_capped_and_ordered() {
    let base: u32 = kani::any();
    let cap: u32 = kani::any();
    let base = Duration::from_millis(u64::from(base));
    let cap = Duration::from_millis(u64::from(cap));
    let mut step = Schedule::<()>::linear(base).capped(cap).start();
    let first = step(&()).expect("linear schedule continues");
    let second = step(&()).expect("linear schedule continues");
    assert_eq!(first, base.min(cap));
    assert_eq!(second, base.saturating_mul(2).min(cap));
    assert!(first <= second && second <= cap);
}

/// Deliberate bug: an uncapped delay always fits any `u32` millisecond cap.
#[kani::proof]
#[kani::should_panic]
#[kani::unwind(2)]
fn missing_cap_is_caught() {
    let base: u32 = kani::any();
    let cap: u32 = kani::any();
    assert!(base <= cap);
}
