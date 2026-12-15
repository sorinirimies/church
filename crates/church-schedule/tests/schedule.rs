//! The schedule algebra: pure, so every delay is asserted exactly and nothing sleeps.

use church_schedule::Schedule;
use std::time::Duration;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// The delays a schedule hands out for `rounds` rounds with input `()`, stopping at the first `None`.
fn delays(s: &Schedule<()>, rounds: usize) -> Vec<Option<Duration>> {
    let mut step = s.start();
    (0..rounds).map(|_| step(&())).collect()
}

fn some(v: &[u64]) -> Vec<Option<Duration>> {
    v.iter().map(|n| Some(ms(*n))).collect()
}

#[test]
fn the_basic_shapes_hand_out_the_delays_they_name() {
    assert_eq!(delays(&Schedule::constant(ms(5)), 3), some(&[5, 5, 5]));
    assert_eq!(
        delays(&Schedule::linear(ms(10)), 4),
        some(&[10, 20, 30, 40])
    );
    assert_eq!(
        delays(&Schedule::exponential(ms(10), 2.0), 5),
        some(&[10, 20, 40, 80, 160])
    );
    assert_eq!(
        delays(&Schedule::exponential(ms(100), 1.5), 3),
        some(&[100, 150, 225])
    );
    assert_eq!(
        delays(&Schedule::fibonacci(ms(10)), 6),
        some(&[10, 10, 20, 30, 50, 80])
    );
    assert_eq!(delays(&Schedule::<()>::forever(), 3), some(&[0, 0, 0]));
}

#[test]
fn recurs_allows_exactly_n_more_rounds_and_then_stops_for_good() {
    let d = delays(&Schedule::recurs(2), 5);
    assert_eq!(
        d,
        vec![Some(Duration::ZERO), Some(Duration::ZERO), None, None, None]
    );
    assert_eq!(delays(&Schedule::recurs(0), 2), vec![None, None]);
}

#[test]
fn a_schedule_is_a_recipe_so_every_run_starts_from_the_beginning() {
    let s = Schedule::exponential(ms(1), 2.0).take(2);
    assert_eq!(delays(&s, 3), vec![Some(ms(1)), Some(ms(2)), None]);
    assert_eq!(
        delays(&s, 3),
        vec![Some(ms(1)), Some(ms(2)), None],
        "no state leaks from the first run"
    );
    let copy = s.clone();
    assert_eq!(delays(&copy, 1), vec![Some(ms(1))]);
    assert_eq!(
        delays(&s, 1),
        vec![Some(ms(1))],
        "a clone is the same recipe, and running one does not advance the other"
    );
}

#[test]
fn and_needs_both_and_takes_the_longer_delay_or_needs_either_and_takes_the_shorter() {
    let slow = Schedule::constant(ms(100)).take(2);
    let fast = Schedule::constant(ms(10)).take(4);
    assert_eq!(
        delays(&slow.clone().and(fast.clone()), 5),
        vec![Some(ms(100)), Some(ms(100)), None, None, None],
        "stops with the shorter run, waits the longer delay"
    );
    assert_eq!(
        delays(&slow.or(fast), 6),
        vec![
            Some(ms(10)),
            Some(ms(10)),
            Some(ms(10)),
            Some(ms(10)),
            None,
            None
        ],
        "the fast one outlives the slow one; the shorter delay wins while both run"
    );
}

#[test]
fn exponential_with_a_cap_levels_off_and_take_ends_it() {
    let s = Schedule::exponential(ms(100), 2.0).capped(ms(500)).take(6);
    assert_eq!(
        delays(&s, 7),
        vec![
            Some(ms(100)),
            Some(ms(200)),
            Some(ms(400)),
            Some(ms(500)),
            Some(ms(500)),
            Some(ms(500)),
            None
        ]
    );
}

#[test]
fn jitter_stays_within_its_band_and_a_seed_makes_it_repeatable() {
    let base = Schedule::constant(ms(1_000)).take(200);
    let a = base.clone().jittered_seeded(0.1, 42);
    let first = delays(&a, 200);
    assert!(
        first
            .iter()
            .flatten()
            .all(|d| *d >= ms(900) && *d <= ms(1_100)),
        "plus or minus 10 %"
    );
    assert!(
        first.iter().flatten().any(|d| *d != ms(1_000)),
        "and it does vary"
    );
    assert_eq!(first, delays(&a, 200), "same seed, same jitter, every run");
    assert_ne!(
        first,
        delays(&base.clone().jittered_seeded(0.1, 43), 200),
        "another seed, another sequence"
    );
    // unseeded runs differ from each other
    let free = base.jittered(0.1);
    assert_ne!(delays(&free, 50), delays(&free, 50));
    // a factor of 0 or an absurd one changes nothing or is clamped
    assert_eq!(
        delays(&Schedule::constant(ms(7)).jittered(0.0), 3),
        some(&[7, 7, 7])
    );
    assert!(
        delays(&Schedule::constant(ms(100)).jittered(50.0), 50)
            .iter()
            .flatten()
            .all(|d| *d <= ms(200)),
        "clamped to 100 %"
    );
    assert_eq!(
        delays(&Schedule::constant(ms(7)).jittered(f64::NAN), 2),
        some(&[7, 7])
    );
}

#[test]
fn nonsense_numbers_cannot_panic_or_overflow() {
    for factor in [0.0, -2.0, f64::NAN, f64::INFINITY] {
        assert_eq!(
            delays(&Schedule::exponential(ms(5), factor), 3),
            some(&[5, 5, 5]),
            "{factor} counts as 1"
        );
    }
    // enormous growth saturates instead of overflowing
    let mut step = Schedule::<()>::exponential(Duration::from_secs(1), 1_000_000.0).start();
    let last = (0..400).filter_map(|_| step(&())).last();
    assert_eq!(last, Some(Duration::MAX));
    let mut fib = Schedule::<()>::fibonacci(Duration::from_secs(1)).start();
    assert!((0..300).all(|_| fib(&()).is_some()));
    let mut lin = Schedule::<()>::linear(Duration::MAX).start();
    assert_eq!(lin(&()), Some(Duration::MAX));
}

#[test]
fn input_decides_when_to_stop_and_which_delay_to_use() {
    let s: Schedule<u32> = Schedule::constant(ms(10)).while_input(|n| *n < 3);
    let mut step = s.start();
    assert_eq!(
        (step(&1), step(&2), step(&3), step(&1)),
        (Some(ms(10)), Some(ms(10)), None, Some(ms(10))),
        "the input that fails the test ends that round only"
    );
    let u: Schedule<u32> = Schedule::constant(ms(10)).until_input(|n| *n == 0);
    let mut step = u.start();
    assert_eq!((step(&5), step(&0)), (Some(ms(10)), None));
    // a server-supplied delay wins where there is one
    let d: Schedule<u32> =
        Schedule::constant(ms(10)).delay_from_input(|n| (*n >= 500).then(|| ms(u64::from(*n))));
    let mut step = d.start();
    assert_eq!((step(&503), step(&200)), (Some(ms(503)), Some(ms(10))));
}

#[test]
fn map_delay_and_a_total_waiting_budget() {
    assert_eq!(
        delays(&Schedule::constant(ms(10)).map_delay(|d| d * 3).take(2), 3),
        vec![Some(ms(30)), Some(ms(30)), None]
    );
    // delays of 100, 200, 400, 800 add up to 100, 300, 700, 1500: a budget of 700 allows three rounds
    let s = Schedule::exponential(ms(100), 2.0).within(ms(700));
    assert_eq!(
        delays(&s, 5),
        vec![Some(ms(100)), Some(ms(200)), Some(ms(400)), None, None]
    );
}

#[test]
fn debug_prints_without_needing_the_input_type_to_be_debug() {
    struct Opaque;
    let s: Schedule<Opaque> = Schedule::recurs(1);
    assert!(format!("{s:?}").contains("Schedule"));
}

#[test]
fn jitter_on_a_delay_that_is_already_the_longest_saturates_instead_of_panicking() {
    // an uncapped exponential schedule reaches the largest duration; spreading that upwards used to overflow in `Duration::mul_f64` and panic
    let s: Schedule<()> = Schedule::constant(Duration::MAX).jittered_seeded(1.0, 7);
    let mut step = s.start();
    for _ in 0..200 {
        assert!(step(&()).is_some());
    }
    let long: Schedule<()> = Schedule::exponential(ms(1), 2.0).jittered_seeded(0.5, 3);
    let mut step = long.start();
    assert!((0..300).all(|_| step(&()).is_some()));
}

#[test]
fn an_exponential_schedule_from_zero_stays_at_zero_however_long_it_runs() {
    // factor^n becomes infinite after about a thousand rounds, and zero times infinity is not a number
    let s: Schedule<()> = Schedule::exponential(Duration::ZERO, 2.0);
    let mut step = s.start();
    assert!((0..2_000).all(|_| step(&()) == Some(Duration::ZERO)));
}

#[test]
fn a_seeded_generator_repeats_stays_in_range_and_a_zero_seed_still_works() {
    use church_schedule::Rng;
    let (mut a, mut b, mut zero) = (Rng::seeded(42), Rng::seeded(42), Rng::seeded(0));
    let mut seen = std::collections::HashSet::new();
    for _ in 0..1_000 {
        let x = a.next_f64();
        assert_eq!(x.to_bits(), b.next_f64().to_bits());
        assert!((0.0..1.0).contains(&x));
        // an all-zero state would give zero for ever
        let z = zero.next_f64();
        assert!((0.0..1.0).contains(&z));
        seen.insert(z.to_bits());
    }
    assert!(seen.len() > 990);
}

#[test]
fn a_seeded_generator_gives_the_numbers_of_xorshift64_star() {
    use church_schedule::Rng;
    // worked out by hand from the algorithm (shifts of 12, 25 and 27, the multiplier, the top 53 bits): a seed with many bits set, so every step matters
    let mut rng = Rng::seeded(0xDEAD_BEEF_CAFE_F00D);
    let top = |x: f64| (x * (1u64 << 53) as f64) as u64;
    assert_eq!(
        [
            top(rng.next_f64()),
            top(rng.next_f64()),
            top(rng.next_f64())
        ],
        [
            2_860_559_221_411_561,
            4_363_800_167_307_458,
            5_602_953_634_355_663
        ]
    );
}

#[test]
fn seeded_jitter_moves_a_delay_up_for_a_high_draw_and_down_for_a_low_one() {
    use church_schedule::Rng;
    for seed in 1..50 {
        // the draw the schedule makes first, and where it must put a delay of one second with a spread of 0.5
        let draw = Rng::seeded(seed).next_f64();
        let want = Duration::from_secs_f64(1.0 + (draw - 0.5));
        let got = delays(&Schedule::constant(ms(1_000)).jittered_seeded(0.5, seed), 1)[0]
            .expect("a delay");
        let apart = got.abs_diff(want);
        assert!(
            apart < Duration::from_micros(1),
            "seed {seed}: {got:?}, not {want:?}"
        );
    }
}

fn draws(s: &Schedule<()>, n: usize) -> Vec<Duration> {
    let mut step = s.start();
    (0..n).map(|_| step(&()).expect("a delay")).collect()
}

#[test]
fn full_jitter_is_anywhere_between_nothing_and_the_delay_and_uses_the_whole_range() {
    let d = draws(
        &Schedule::constant(ms(1_000)).full_jittered_seeded(1),
        2_000,
    );
    assert!(d.iter().all(|x| *x <= ms(1_000)));
    assert!(
        d.iter().any(|x| *x < ms(100)) && d.iter().any(|x| *x > ms(900)),
        "the whole range is used"
    );
    let mean = d.iter().map(Duration::as_secs_f64).sum::<f64>() / 2_000.0;
    assert!((0.45..0.55).contains(&mean), "about half: {mean}");
    assert_eq!(
        d,
        draws(
            &Schedule::constant(ms(1_000)).full_jittered_seeded(1),
            2_000
        ),
        "a seed repeats"
    );
    assert_ne!(
        d,
        draws(
            &Schedule::constant(ms(1_000)).full_jittered_seeded(2),
            2_000
        )
    );
}

#[test]
fn equal_jitter_keeps_at_least_half_the_delay_and_never_more_than_all_of_it() {
    let d = draws(
        &Schedule::constant(ms(1_000)).equal_jittered_seeded(3),
        2_000,
    );
    assert!(
        d.iter().all(|x| *x >= ms(500) && *x <= ms(1_000)),
        "{:?} {:?}",
        d.iter().min(),
        d.iter().max()
    );
    assert!(d.iter().any(|x| *x < ms(520)) && d.iter().any(|x| *x > ms(980)));
    // it follows the schedule under it
    let g = draws(
        &Schedule::exponential(ms(100), 2.0).equal_jittered_seeded(3),
        6,
    );
    for (i, x) in g.iter().enumerate() {
        let full = 100u64 << i;
        assert!(
            *x >= ms(full / 2) && *x <= ms(full),
            "step {i}: {x:?} of {full} ms"
        );
    }
    // the unseeded forms differ from one run to the next
    assert_ne!(
        draws(&Schedule::constant(ms(1_000)).full_jittered(), 20),
        draws(&Schedule::constant(ms(1_000)).full_jittered(), 20)
    );
    assert_ne!(
        draws(&Schedule::constant(ms(1_000)).equal_jittered(), 20),
        draws(&Schedule::constant(ms(1_000)).equal_jittered(), 20)
    );
}

#[test]
fn decorrelated_jitter_grows_from_the_base_never_passes_the_cap_and_each_step_is_within_three_times_the_last()
 {
    let (base, cap) = (ms(100), ms(10_000));
    let d = draws(&Schedule::decorrelated_seeded(base, cap, 7), 500);
    assert!(d.iter().all(|x| *x >= base && *x <= cap));
    for w in d.windows(2) {
        assert!(w[1] <= (w[0] * 3).min(cap), "{:?} then {:?}", w[0], w[1]);
    }
    assert!(
        d.iter().any(|x| *x > ms(5_000)),
        "it reaches up towards the cap: {:?}",
        d.iter().max()
    );
    assert!(
        d.windows(2).any(|w| w[1] < w[0]),
        "and is not monotonic: that is the point"
    );
    assert_eq!(d, draws(&Schedule::decorrelated_seeded(base, cap, 7), 500));
    assert_ne!(d, draws(&Schedule::decorrelated_seeded(base, cap, 8), 500));
    // a cap below the base is the base; it can be bounded like any schedule
    assert!(
        draws(&Schedule::decorrelated_seeded(ms(100), ms(10), 1), 20)
            .iter()
            .all(|x| *x == ms(100))
    );
    let mut step = Schedule::<()>::decorrelated(base, cap).take(3).start();
    assert!(
        step(&()).is_some() && step(&()).is_some() && step(&()).is_some() && step(&()).is_none()
    );
}
