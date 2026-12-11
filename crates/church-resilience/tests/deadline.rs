//! One deadline through the policies: `DeadlineLimit` is the time left, and `Retry::execute_by` neither starts an attempt after the deadline nor waits for a retry that
//! could not begin before it. Time is tokio's, paused; the clock the deadline is read on follows it.
#![cfg(feature = "tokio")]

use church_clock::Clock;
use church_resilience::{Deadline, DeadlineLimit, Policy, Rejected, Retry, SharedClock};
use church_schedule::Schedule;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use tokio::time::Instant;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

struct Tokio(Instant);

impl Clock for Tokio {
    fn now_ms(&self) -> u64 {
        u64::try_from(self.0.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

fn clock() -> SharedClock {
    Arc::new(Tokio(Instant::now()))
}

#[tokio::test(start_paused = true)]
async fn a_call_is_dropped_when_the_time_left_runs_out_and_not_before() {
    let c = clock();
    let limit = DeadlineLimit::new(Deadline::after(&*c, ms(300)), Arc::clone(&c));
    assert_eq!(limit.remaining(), ms(300));
    assert_eq!(limit.deadline().as_ms(), 300);
    assert!(format!("{limit:?}").contains("DeadlineLimit"));
    let t0 = Instant::now();
    let r: Result<u32, Rejected<String>> = limit
        .execute(|| async {
            tokio::time::sleep(ms(10_000)).await;
            Ok(1)
        })
        .await;
    assert_eq!(r, Err(Rejected::TimedOut));
    assert_eq!(
        t0.elapsed(),
        ms(300),
        "given up at the deadline, not at the call's own time"
    );
    // a call that finishes inside is its own result
    let c = clock();
    let limit = DeadlineLimit::new(Deadline::after(&*c, ms(300)), Arc::clone(&c));
    let ok: Result<u32, Rejected<String>> = limit
        .execute(|| async {
            tokio::time::sleep(ms(100)).await;
            Ok(5)
        })
        .await;
    assert_eq!(ok, Ok(5));
    // and its own failure is returned as it is
    let failed: Result<u32, Rejected<String>> = limit
        .execute(|| async { Err(Rejected::Failed("no".to_string())) })
        .await;
    assert_eq!(failed, Err(Rejected::Failed("no".to_string())));
}

#[tokio::test(start_paused = true)]
async fn with_no_time_left_the_call_is_not_made_at_all() {
    let c = clock();
    tokio::time::sleep(ms(500)).await;
    let calls = AtomicU32::new(0);
    let limit = DeadlineLimit::new(Deadline::at_ms(500), Arc::clone(&c));
    let r: Result<u32, Rejected<String>> = limit
        .execute(|| async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(1)
        })
        .await;
    assert_eq!(
        (r, calls.load(Ordering::SeqCst)),
        (Err(Rejected::TimedOut), 0)
    );
    // one millisecond before, it is made
    let early = DeadlineLimit::new(Deadline::at_ms(501), c);
    let ok: Result<u32, Rejected<String>> = early.execute(|| async { Ok(2) }).await;
    assert_eq!(ok, Ok(2));
}

#[tokio::test(start_paused = true)]
async fn a_retry_that_would_begin_after_the_deadline_is_not_waited_for() {
    let c = clock();
    let retry = Retry::with_schedule(Schedule::constant(ms(100)).take(50));
    let calls = AtomicU32::new(0);
    let t0 = Instant::now();
    let r: Result<u32, Rejected<String>> = retry
        .execute_by(Deadline::after(&*c, ms(350)), &c, || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(Rejected::Failed("down".to_string()))
        })
        .await;
    // attempts at 0, 100, 200, 300; the one at 400 would be after the deadline: after the 300 attempt only 50 ms are left, less than the 100 ms wait
    assert_eq!(
        r,
        Err(Rejected::Failed("down".to_string())),
        "the last failure is returned, not a time-out"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(
        t0.elapsed(),
        ms(300),
        "and it returns when the last attempt fails, not at the deadline"
    );
}

#[tokio::test(start_paused = true)]
async fn the_delay_that_exactly_fits_is_not_taken_and_the_one_that_fits_with_a_millisecond_spare_is()
 {
    let c = clock();
    let retry = Retry::with_schedule(Schedule::constant(ms(100)).take(10));
    let attempts = |deadline_ms: u64| {
        let (retry, c) = (retry.clone(), Arc::clone(&c));
        async move {
            let calls = Arc::new(AtomicU32::new(0));
            let n = Arc::clone(&calls);
            let start = c.now_ms();
            let _: Result<u32, Rejected<String>> = retry
                .execute_by(Deadline::at_ms(start + deadline_ms), &c, || {
                    let n = Arc::clone(&n);
                    async move {
                        n.fetch_add(1, Ordering::SeqCst);
                        Err(Rejected::Failed("x".to_string()))
                    }
                })
                .await;
            calls.load(Ordering::SeqCst)
        }
    };
    // a deadline 100 ms away: after the first attempt exactly 100 ms remain, which is the wait: the retry would begin at the deadline, not before
    assert_eq!(attempts(100).await, 1);
    // 101 ms: a retry can begin a millisecond before the deadline
    assert_eq!(attempts(101).await, 2);
}

#[tokio::test(start_paused = true)]
async fn each_attempt_is_bounded_by_what_is_left_and_a_time_out_counts_as_a_failure_to_retry() {
    let c = clock();
    let retry = Retry::with_schedule(Schedule::constant(ms(10)).take(10));
    let calls = AtomicU32::new(0);
    let t0 = Instant::now();
    let r: Result<u32, Rejected<String>> = retry
        .execute_by(Deadline::after(&*c, ms(250)), &c, || async {
            calls.fetch_add(1, Ordering::SeqCst);
            // the first attempt hangs; later ones answer
            if calls.load(Ordering::SeqCst) == 1 {
                tokio::time::sleep(ms(10_000)).await;
            }
            Ok(7)
        })
        .await;
    // the hung first attempt is dropped at the deadline: nothing is left for a retry
    assert_eq!(r, Err(Rejected::TimedOut));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(t0.elapsed(), ms(250));
    // with no time left at the start nothing is called
    let none: Result<u32, Rejected<String>> = retry
        .execute_by(Deadline::at_ms(0), &c, || async { Ok(1) })
        .await;
    assert_eq!(none, Err(Rejected::TimedOut));
    // success and non-retried refusals are as before
    let ok: Result<u32, Rejected<String>> = retry
        .execute_by(Deadline::after(&*c, ms(100)), &c, || async { Ok(3) })
        .await;
    assert_eq!(ok, Ok(3));
    let refused: Result<u32, Rejected<String>> = retry
        .execute_by(Deadline::after(&*c, ms(100)), &c, || async {
            Err(Rejected::CircuitOpen)
        })
        .await;
    assert_eq!(
        refused,
        Err(Rejected::CircuitOpen),
        "a refusal from another policy is not retried"
    );
}

#[tokio::test(start_paused = true)]
async fn the_limit_composes_with_other_policies_so_a_whole_chain_shares_one_budget() {
    let c = clock();
    let limit = DeadlineLimit::new(Deadline::after(&*c, ms(500)), Arc::clone(&c));
    let retry = Retry::with_schedule(Schedule::constant(ms(100)).take(50));
    let calls = AtomicU32::new(0);
    let t0 = Instant::now();
    // the limit around a plain retry: the retry knows nothing of the budget, the limit ends it
    let chain = church_resilience::PolicyExt::then(limit, retry);
    let r: Result<u32, Rejected<String>> = chain
        .execute(|| async {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(Rejected::Failed("down".to_string()))
        })
        .await;
    assert_eq!(r, Err(Rejected::TimedOut));
    assert_eq!(t0.elapsed(), ms(500));
    assert!(calls.load(Ordering::SeqCst) >= 5);
}
