//! What a schedule says, printed, and a retry and a poll that follow one.
//!
//! `cargo run -p church-schedule --example backoff`

use church_schedule::{Schedule, repeat_until, retry_with_history};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

fn show(name: &str, schedule: &Schedule<()>) {
    let mut step = schedule.start();
    let delays: Vec<String> = std::iter::from_fn(|| step(&()))
        .take(8)
        .map(|d| format!("{} ms", d.as_millis()))
        .collect();
    println!("{name:>34}: {}", delays.join(", "));
}

#[tokio::main]
async fn main() {
    let ms = Duration::from_millis;
    show(
        "constant(50 ms).take(4)",
        &Schedule::constant(ms(50)).take(4),
    );
    show("linear(10 ms)", &Schedule::linear(ms(10)));
    show("fibonacci(10 ms)", &Schedule::fibonacci(ms(10)));
    show(
        "exponential(10 ms, 2).capped(200)",
        &Schedule::exponential(ms(10), 2.0).capped(ms(200)),
    );
    show(
        "exponential, at most 100 ms in all",
        &Schedule::exponential(ms(10), 2.0).within(ms(100)),
    );
    show(
        "exponential, jittered by 50 %",
        &Schedule::exponential(ms(10), 2.0).jittered_seeded(0.5, 7),
    );

    // a service that answers at the fourth call
    let calls = AtomicU32::new(0);
    let schedule = Schedule::exponential(ms(10), 2.0).take(5);
    let history = retry_with_history(&schedule, || async {
        match calls.fetch_add(1, Ordering::SeqCst) + 1 {
            n if n < 4 => Err(format!("attempt {n}: unavailable")),
            n => Ok(format!("attempt {n}: done")),
        }
    })
    .await;
    println!(
        "retry: {:?} after {} attempts and {} ms",
        history.result,
        history.attempts.len(),
        history.total.as_millis()
    );

    // polling: run again while the job is not finished
    let polls = AtomicU32::new(0);
    let finished = repeat_until(
        &Schedule::constant(ms(20)).take(10),
        |progress: &u32| *progress >= 100,
        || async { polls.fetch_add(1, Ordering::SeqCst) * 40 },
    )
    .await;
    println!(
        "poll: {finished:?} after {} polls",
        polls.load(Ordering::SeqCst)
    );
}
