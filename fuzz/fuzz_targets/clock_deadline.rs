#![no_main]
//! `Deadline` arithmetic from any numbers: no panic or overflow, `remaining` is zero exactly when the deadline has passed, `earlier` is the smaller and the same either way round.

use church_clock::{Clock, Deadline, ManualClock};
use libfuzzer_sys::fuzz_target;
use std::time::Duration;

fuzz_target!(|data: &[u8]| {
    if data.len() < 32 {
        return;
    }
    let u = |i: usize| u64::from_le_bytes(data[i * 8..i * 8 + 8].try_into().expect("8 bytes"));
    let clock = ManualClock::new();
    clock.set_ms(u(0));
    let d = Deadline::at_ms(u(1));
    let e = Deadline::after(&clock, Duration::new(u(2), (u(3) % 1_000_000_000) as u32));
    for x in [d, e] {
        let remaining = x.remaining(&clock);
        assert_eq!(
            x.is_expired(&clock),
            remaining.is_zero(),
            "expired and zero remaining disagree"
        );
        if !x.is_expired(&clock) {
            assert!(
                remaining
                    <= Duration::from_millis(x.as_ms() - clock.now_ms().min(x.as_ms()))
                        + Duration::from_millis(1)
            );
        }
    }
    assert_eq!(d.earlier(e), e.earlier(d));
    assert_eq!(d.earlier(e).as_ms(), d.as_ms().min(e.as_ms()));
    // time passing only ever uses up the budget
    let before = d.remaining(&clock);
    clock.advance_ms(u(3) % 1_000_000);
    assert!(d.remaining(&clock) <= before);
});
