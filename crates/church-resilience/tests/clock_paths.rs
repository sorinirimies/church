//! `Clock`, `SystemClock` and `ManualClock` moved to `church-clock` in 0.8 and are re-exported here: the paths of 0.7 still work, and are the same types.
#![cfg(feature = "std")]

use church_resilience::{Clock, ManualClock, SystemClock};
use std::sync::Arc;

fn reading(clock: &dyn Clock) -> u64 {
    clock.now_ms()
}

#[test]
fn the_clocks_are_importable_from_where_they_always_were_and_are_the_shared_ones() {
    let manual = ManualClock::new();
    manual.advance_ms(40);
    assert_eq!(reading(&manual), 40);
    assert!(reading(&SystemClock::new()) < 1_000);
    // the same trait as church-clock's (the compiler would refuse to coerce otherwise): one clock serves both
    let shared: Arc<dyn Clock> = Arc::new(manual);
    assert_eq!(shared.now_ms(), 40);
}
