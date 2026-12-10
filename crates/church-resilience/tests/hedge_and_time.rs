//! Hedged requests and the time limiter, on paused tokio time so every delay is exact and nothing sleeps for real.
#![cfg(feature = "tokio")]

use church_resilience::{Hedge, HedgeConfig, Policy, PolicyExt, Rejected, TimeLimiter};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

type Out<T> = Result<T, Rejected<String>>;

fn hedge(delay_ms: u64, extra: u32) -> Hedge {
    Hedge::new(HedgeConfig {
        delay: Duration::from_millis(delay_ms),
        max_hedges: extra,
    })
}

/// An operation whose n-th call takes `latencies[n]` ms and then answers with the call number (or fails when `fail` says so).
fn timed(
    latencies: Vec<u64>,
    calls: &Arc<AtomicU32>,
    fail: Vec<bool>,
) -> impl Fn() -> std::pin::Pin<Box<dyn Future<Output = Out<u32>> + Send>> + Send + Sync + use<> {
    let calls = Arc::clone(calls);
    move || {
        let n = calls.fetch_add(1, Ordering::SeqCst) as usize;
        let (ms, bad) = (
            latencies.get(n).copied().unwrap_or(0),
            fail.get(n).copied().unwrap_or(false),
        );
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            if bad {
                Err(Rejected::Failed(format!("call {n} failed")))
            } else {
                Ok(n as u32)
            }
        })
    }
}

#[tokio::test(start_paused = true)]
async fn a_fast_first_attempt_wins_and_no_hedge_is_started() {
    let calls = Arc::new(AtomicU32::new(0));
    let r = hedge(100, 2).execute(timed(vec![30], &calls, vec![])).await;
    assert_eq!(r, Ok(0));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "it finished before the hedge delay"
    );
}

#[tokio::test(start_paused = true)]
async fn a_slow_first_attempt_is_beaten_by_the_hedge_and_the_loser_is_dropped() {
    let calls = Arc::new(AtomicU32::new(0));
    let start = tokio::time::Instant::now();
    // the first takes 1000 ms; the hedge starts at 100 ms and takes 20 ms: it answers at 120 ms
    let r = hedge(100, 1)
        .execute(timed(vec![1_000, 20], &calls, vec![]))
        .await;
    assert_eq!(r, Ok(1), "the second attempt answered first");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(start.elapsed(), Duration::from_millis(120));
}

#[tokio::test(start_paused = true)]
async fn the_third_attempt_starts_after_two_delays_and_extra_attempts_stop_at_the_maximum() {
    let calls = Arc::new(AtomicU32::new(0));
    let start = tokio::time::Instant::now();
    let r = hedge(100, 2)
        .execute(timed(vec![10_000, 10_000, 10], &calls, vec![]))
        .await;
    assert_eq!(r, Ok(2));
    assert_eq!(
        start.elapsed(),
        Duration::from_millis(210),
        "started at 200 ms, took 10"
    );
    // with max_hedges 1 only two attempts ever run, however slow
    let calls = Arc::new(AtomicU32::new(0));
    let r = hedge(50, 1)
        .execute(timed(vec![500, 500, 500], &calls, vec![]))
        .await;
    assert_eq!(r, Ok(0));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn a_failure_does_not_end_it_while_another_attempt_can_still_succeed() {
    let calls = Arc::new(AtomicU32::new(0));
    // the first fails quickly, the hedge succeeds
    let r = hedge(100, 1)
        .execute(timed(vec![10, 30], &calls, vec![true, false]))
        .await;
    assert_eq!(r, Ok(1));
    // every attempt fails: the last error comes back
    let calls = Arc::new(AtomicU32::new(0));
    let r = hedge(100, 2)
        .execute(timed(vec![10, 10, 10], &calls, vec![true, true, true]))
        .await;
    assert_eq!(r, Err(Rejected::Failed("call 2 failed".into())));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "a failed attempt with none left running starts the next one at once"
    );
}

#[tokio::test(start_paused = true)]
async fn the_time_limiter_cuts_a_slow_call_and_counts_timeouts_apart_from_failures() {
    let tl = TimeLimiter::new(Duration::from_millis(100));
    let r: Out<u32> = tl.execute(|| async { Ok(1) }).await;
    assert_eq!(r, Ok(1));
    let r: Out<u32> = tl
        .execute(|| async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(2)
        })
        .await;
    assert_eq!(r, Err(Rejected::TimedOut));
    let r: Out<u32> = tl
        .execute(|| async { Err(Rejected::Failed("own error".to_string())) })
        .await;
    assert_eq!(r, Err(Rejected::Failed("own error".into())));
    let s = tl.statistics();
    assert_eq!((s.total, s.succeeded, s.timed_out, s.failed), (3, 1, 1, 1));
}

#[tokio::test(start_paused = true)]
async fn a_time_limiter_around_a_hedge_bounds_the_whole_thing() {
    let calls = Arc::new(AtomicU32::new(0));
    let both = TimeLimiter::new(Duration::from_millis(150)).then(hedge(100, 1));
    // both attempts are slow: the limiter gives up at 150 ms
    let r = both
        .execute(timed(vec![5_000, 5_000], &calls, vec![]))
        .await;
    assert_eq!(r, Err(Rejected::TimedOut));
}

#[tokio::test(start_paused = true)]
async fn an_early_failure_does_not_end_the_call_while_a_slower_attempt_is_still_running() {
    let calls = Arc::new(AtomicU32::new(0));
    // attempt 0 is slow and would succeed at 500 ms; the hedge at 100 ms fails at once: the slow one is still the answer
    let r = hedge(100, 1)
        .execute(timed(vec![500, 0], &calls, vec![false, true]))
        .await;
    assert_eq!(r, Ok(0));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn an_attempt_that_fails_while_another_runs_does_not_push_the_next_hedge_back() {
    let calls = Arc::new(AtomicU32::new(0));
    let start = tokio::time::Instant::now();
    // the first fails at 150 ms, while the second (started at 100 ms) is still running; the third is due at 200 ms whatever the first did
    let r = hedge(100, 2)
        .execute(timed(
            vec![150, 10_000, 10],
            &calls,
            vec![true, false, false],
        ))
        .await;
    assert_eq!(r, Ok(2));
    assert_eq!(
        start.elapsed(),
        Duration::from_millis(210),
        "started at 200 ms, not a full delay after the failure"
    );
}
