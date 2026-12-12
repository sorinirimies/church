#![no_main]
//! Schedules built from any numbers (zero, huge, NaN, infinite, negative, a cap below the base): no panic and no overflow; a capped schedule never exceeds its cap, a decorrelated one
//! stays between its base and its cap, `take(n)` gives at most `n` delays, and a seeded schedule repeats.

use church_schedule::Schedule;
use libfuzzer_sys::fuzz_target;
use std::time::Duration;

fn take<I: 'static>(s: &Schedule<I>, input: &I, n: usize) -> Vec<Duration> {
    let mut step = s.start();
    (0..n).map_while(|_| step(input)).collect()
}

fuzz_target!(|data: &[u8]| {
    if data.len() < 40 {
        return;
    }
    let u = |i: usize| u64::from_le_bytes(data[i * 8..i * 8 + 8].try_into().expect("8 bytes"));
    // a mix of tiny, ordinary and enormous durations
    let dur = |x: u64| match x % 4 {
        0 => Duration::from_nanos(x >> 2),
        1 => Duration::from_millis((x >> 2) % 100_000),
        2 => Duration::from_secs((x >> 2) % 10_000_000),
        _ => Duration::new(x >> 2, ((x >> 40) % 1_000_000_000) as u32),
    };
    let (base, cap, factor, seed) = (dur(u(0)), dur(u(1)), f64::from_bits(u(2)), u(3));
    let n = usize::from(data[32] % 64);
    let amount = f64::from_bits(u(4));
    let plain = Schedule::<()>::exponential(base, factor).jittered_seeded(amount, seed);
    let _ = take(&plain, &(), 50);
    let _ = take(
        &Schedule::<()>::fibonacci(base).full_jittered_seeded(seed),
        &(),
        50,
    );
    let _ = take(
        &Schedule::<()>::linear(base).equal_jittered_seeded(seed),
        &(),
        50,
    );
    let _ = take(
        &Schedule::<()>::constant(base).jittered_seeded(amount, seed),
        &(),
        50,
    );

    let capped = Schedule::<()>::exponential(base, factor).capped(cap);
    assert!(
        take(&capped, &(), 50).iter().all(|d| *d <= cap),
        "a delay above the cap"
    );

    let dec = Schedule::<()>::decorrelated_seeded(base, cap, seed);
    let top = cap.max(base);
    let got = take(&dec, &(), 50);
    assert!(
        got.iter().all(|d| *d >= base && *d <= top),
        "decorrelated left [base, cap]: {got:?}"
    );
    assert_eq!(
        got,
        take(&dec, &(), 50),
        "a seeded schedule does not repeat"
    );

    let limited = Schedule::<()>::constant(base).take(u32::try_from(n).unwrap_or(0));
    assert_eq!(take(&limited, &(), 100).len(), n);
});
