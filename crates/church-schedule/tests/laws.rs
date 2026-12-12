//! Laws for deterministic schedules, observed as sequences of delays.
use church_schedule::Schedule;
use proptest::prelude::*;
use std::time::Duration;

fn schedule(delay: u64, rounds: u8) -> Schedule<()> {
    Schedule::constant(Duration::from_millis(delay)).take(u32::from(rounds))
}

fn trace(s: &Schedule<()>) -> Vec<Option<Duration>> {
    let mut step = s.start();
    (0..12).map(|_| step(&())).collect()
}

proptest! {
    #[test]
    fn and_and_or_are_associative(a in (0u64..100, 0u8..8), b in (0u64..100, 0u8..8), c in (0u64..100, 0u8..8)) {
        let (a, b, c) = (schedule(a.0, a.1), schedule(b.0, b.1), schedule(c.0, c.1));
        prop_assert_eq!(trace(&a.clone().and(b.clone()).and(c.clone())), trace(&a.clone().and(b.clone().and(c.clone()))));
        prop_assert_eq!(trace(&a.clone().or(b.clone()).or(c.clone())), trace(&a.or(b.or(c))));
    }

    #[test]
    fn identities_leave_delays_unchanged(delay in 0u64..100, rounds in 0u8..8) {
        let a = schedule(delay, rounds);
        prop_assert_eq!(trace(&a.clone().and(Schedule::forever())), trace(&a));
        prop_assert_eq!(trace(&a.clone().or(Schedule::recurs(0))), trace(&a));
    }

    #[test]
    fn contramap_reuses_input_and_keeps_each_run_independent(values in prop::collection::vec(0u8..5, 0..15)) {
        let base = Schedule::linear(Duration::from_millis(1)).while_input(|v: &u8| *v < 3);
        let mapped = base.clone().contramap(|pair: &(u8, bool)| pair.0);
        let (mut original, mut adapted) = (base.start(), mapped.start());
        for value in values {
            prop_assert_eq!(original(&value), adapted(&(value, true)));
        }
        prop_assert_eq!(mapped.start()(&(0, false)), Some(Duration::from_millis(1)));
    }
}
