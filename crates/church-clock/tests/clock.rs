//! The clocks: the manual one moves only by hand and its clones share time; the real one starts near zero and never goes back; the trait works through
//! references, boxes and shared handles.
#![cfg(feature = "std")]

use church_clock::{Clock, ManualClock, SystemClock};
use std::sync::Arc;
use std::time::Duration;

#[test]
fn a_manual_clock_moves_only_when_told_and_its_clones_share_the_time() {
    let a = ManualClock::new();
    let b = a.clone();
    assert_eq!(a.now_ms(), 0);
    a.advance_ms(100);
    assert_eq!((a.now_ms(), b.now_ms()), (100, 100));
    b.advance_ms(50);
    assert_eq!(a.now_ms(), 150);
    a.set_ms(10);
    assert_eq!(b.now_ms(), 10);
    assert!(format!("{a:?}").contains("ManualClock"));
}

#[test]
fn advancing_cannot_wrap_round_to_the_start() {
    let c = ManualClock::new();
    c.set_ms(u64::MAX - 1);
    c.advance_ms(10);
    assert_eq!(c.now_ms(), u64::MAX);
}

#[test]
fn the_real_clock_starts_near_zero_counts_in_milliseconds_and_never_goes_back() {
    let c = SystemClock::new();
    let first = c.now_ms();
    assert!(first < 1_000, "starts when made: {first}");
    std::thread::sleep(Duration::from_millis(30));
    let later = c.now_ms();
    assert!((30..5_000).contains(&(later - first)), "{first} -> {later}");
    let mut last = 0;
    for _ in 0..1_000 {
        let now = c.now_ms();
        assert!(now >= last);
        last = now;
    }
    assert!(SystemClock::default().now_ms() < 1_000);
}

fn reading(clock: impl Clock) -> u64 {
    clock.now_ms()
}

#[test]
fn a_clock_is_a_clock_behind_a_reference_a_box_or_a_shared_handle() {
    let m = ManualClock::new();
    m.set_ms(7);
    assert_eq!(reading(&m), 7);
    assert_eq!(reading(Arc::new(m.clone())), 7);
    let boxed: Box<dyn Clock> = Box::new(m.clone());
    assert_eq!(reading(boxed), 7);
    let shared: Arc<dyn Clock> = Arc::new(m);
    assert_eq!(reading(Arc::clone(&shared)), 7);
    assert_eq!(reading(&*shared), 7);
}

#[test]
fn a_deadline_counts_down_on_the_clock_it_is_asked_with_and_is_met_at_the_moment_it_is() {
    use church_clock::Deadline;
    let clock = ManualClock::new();
    clock.set_ms(1_000);
    let d = Deadline::after(&clock, Duration::from_millis(500));
    assert_eq!((d.as_ms(), d), (1_500, Deadline::at_ms(1_500)));
    assert_eq!(d.remaining(&clock), Duration::from_millis(500));
    assert!(!d.is_expired(&clock));
    clock.set_ms(1_499);
    assert_eq!(d.remaining(&clock), Duration::from_millis(1));
    assert!(!d.is_expired(&clock), "a millisecond left");
    clock.set_ms(1_500);
    assert_eq!(d.remaining(&clock), Duration::ZERO);
    assert!(
        d.is_expired(&clock),
        "met at the moment it is: nothing remains"
    );
    clock.set_ms(9_000);
    assert_eq!(d.remaining(&clock), Duration::ZERO, "never negative");
    // saturating at the end of time, and the earlier of two
    clock.set_ms(u64::MAX - 10);
    assert_eq!(Deadline::after(&clock, Duration::MAX).as_ms(), u64::MAX);
    assert_eq!(
        Deadline::at_ms(5).earlier(Deadline::at_ms(9)),
        Deadline::at_ms(5)
    );
    assert_eq!(
        Deadline::at_ms(9).earlier(Deadline::at_ms(5)),
        Deadline::at_ms(5)
    );
    assert!(Deadline::at_ms(1) < Deadline::at_ms(2));
    // works through a shared handle too
    let shared: Arc<dyn Clock> = Arc::new(clock);
    assert!(Deadline::at_ms(0).is_expired(&shared));
}
