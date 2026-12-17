//! The clock trait and deadlines work with a caller-provided clock without the std feature.
use church_clock::{Clock, Deadline};
use core::time::Duration;

struct Fixed(u64);
impl Clock for Fixed {
    fn now_ms(&self) -> u64 {
        self.0
    }
}

#[test]
fn deadline_with_a_caller_clock() {
    let deadline = Deadline::after(&Fixed(10), Duration::from_millis(5));
    assert_eq!(deadline.remaining(&Fixed(14)), Duration::from_millis(1));
    assert!(deadline.is_expired(&Fixed(15)));
}
