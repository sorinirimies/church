//! The retry and repeat runners, on paused tokio time: delays are exact and nothing really sleeps.
#![cfg(feature = "runners")]

use church_schedule::{
    Attempt, ConditionNotMet, Retrier, Schedule, repeat, repeat_and_collect, repeat_or_else,
    repeat_until, repeat_while, repeat_with_timeout, retry, retry_if, retry_or_else,
    retry_with_history, retry_with_history_and_clock,
};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use tokio::time::Instant;

#[tokio::test]
async fn retry_history_uses_the_caller_clock_and_sleep() {
    let now = std::cell::Cell::new(Duration::ZERO);
    let mut attempts = 0;
    let result = retry_with_history_and_clock(
        &Schedule::constant(ms(7)).take(2),
        || {
            attempts += 1;
            async move {
                if attempts < 3 {
                    Err("fail")
                } else {
                    Ok(attempts)
                }
            }
        },
        || now.get(),
        |delay| {
            now.set(now.get() + delay);
            async {}
        },
    )
    .await;
    assert_eq!(result.result, Ok(3));
    assert_eq!(result.attempt_count(), 3);
    assert_eq!(result.total, ms(14));
}

#[tokio::test]
async fn retrier_hooks_use_the_supplied_sleep() {
    let waits = std::cell::RefCell::new(Vec::new());
    let mut attempts = 0;
    let retry = Retrier::new(Schedule::constant(Duration::from_millis(5)).take(2))
        .retry_when(|_: &u32, _| true);
    let result = retry
        .run_with_sleep(
            || {
                attempts += 1;
                async move { Err::<(), _>(attempts) }
            },
            |duration| {
                waits.borrow_mut().push(duration);
                async {}
            },
        )
        .await;
    assert_eq!(result, Err(3));
    assert_eq!(*waits.borrow(), [Duration::from_millis(5); 2]);
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// An operation that fails with "n" for its first `fail` calls and then succeeds with the call number.
fn flaky(
    fail: u32,
    calls: &Arc<AtomicU32>,
) -> impl FnMut() -> std::future::Ready<Result<u32, String>> + use<> {
    let calls = Arc::clone(calls);
    move || {
        let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
        std::future::ready(if n <= fail {
            Err(format!("attempt {n}"))
        } else {
            Ok(n)
        })
    }
}

#[tokio::test(start_paused = true)]
async fn retry_waits_as_the_schedule_says_and_returns_the_first_success() {
    let calls = Arc::new(AtomicU32::new(0));
    let start = Instant::now();
    let r = retry(
        &Schedule::exponential(ms(100), 2.0).take(5),
        flaky(3, &calls),
    )
    .await;
    assert_eq!(r, Ok(4));
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(
        start.elapsed(),
        ms(700),
        "100 + 200 + 400 between four attempts"
    );
}

#[tokio::test(start_paused = true)]
async fn retry_returns_the_last_error_when_the_schedule_runs_out() {
    let calls = Arc::new(AtomicU32::new(0));
    let r = retry(&Schedule::constant(ms(10)).take(2), flaky(100, &calls)).await;
    assert_eq!(
        r,
        Err("attempt 3".to_string()),
        "two retries: three attempts, and the third error is returned"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    // no retries at all: one attempt
    let calls = Arc::new(AtomicU32::new(0));
    assert_eq!(
        retry(&Schedule::recurs(0), flaky(100, &calls)).await,
        Err("attempt 1".to_string())
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn retry_if_returns_an_error_it_does_not_want_to_retry_at_once() {
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    let r: Result<u32, &str> = retry_if(
        &Schedule::constant(ms(10)).take(5),
        |e: &&str| *e == "transient",
        move || {
            let n = c.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err(if n < 2 { "transient" } else { "permanent" }))
        },
    )
    .await;
    assert_eq!(r, Err("permanent"));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "two transient failures retried, then the permanent one ends it"
    );
}

#[tokio::test(start_paused = true)]
async fn retry_or_else_hands_the_last_error_to_a_fallback() {
    let calls = Arc::new(AtomicU32::new(0));
    let v = retry_or_else(
        &Schedule::constant(ms(1)).take(2),
        flaky(100, &calls),
        |e| async move { e.len() as u32 },
    )
    .await;
    assert_eq!(v, "attempt 3".len() as u32);
    let calls = Arc::new(AtomicU32::new(0));
    let ok = retry_or_else(
        &Schedule::constant(ms(1)).take(2),
        flaky(1, &calls),
        |_| async { 0 },
    )
    .await;
    assert_eq!(ok, 2, "a success never reaches the fallback");
}

#[tokio::test(start_paused = true)]
async fn the_history_lists_every_attempt_and_the_total_time() {
    let calls = Arc::new(AtomicU32::new(0));
    let lost = retry_with_history(&Schedule::constant(ms(50)).take(1), flaky(9, &calls)).await;
    assert!(!lost.is_success(), "every attempt failed");
    assert_eq!(lost.attempt_count(), 2);
    calls.store(0, Ordering::SeqCst);
    let out = retry_with_history(&Schedule::constant(ms(50)).take(5), flaky(2, &calls)).await;
    assert!(out.is_success());
    assert_eq!(out.attempt_count(), 3);
    assert_eq!(out.total, ms(100));
    assert_eq!(
        out.attempts,
        vec![
            Attempt {
                number: 1,
                failed: true,
                error: Some("attempt 1".to_string()),
                duration: Duration::ZERO
            },
            Attempt {
                number: 2,
                failed: true,
                error: Some("attempt 2".to_string()),
                duration: Duration::ZERO
            },
            Attempt {
                number: 3,
                failed: false,
                error: None,
                duration: Duration::ZERO
            },
        ]
    );
    // when it ends in failure the last error is the result, not an attempt's `error`
    let calls = Arc::new(AtomicU32::new(0));
    let out = retry_with_history(&Schedule::recurs(1), flaky(100, &calls)).await;
    assert_eq!(out.result, Err("attempt 2".to_string()));
    assert_eq!(out.attempts.len(), 2);
    assert_eq!(
        (out.attempts[1].failed, out.attempts[1].error.is_none()),
        (true, true)
    );
}

#[tokio::test(start_paused = true)]
async fn a_retrier_applies_its_hooks_a_server_delay_a_veto_and_a_listener() {
    let seen: Arc<Mutex<Vec<(u32, Duration)>>> = Arc::default();
    let s2 = Arc::clone(&seen);
    let retrier = Retrier::new(Schedule::constant(ms(10)).take(10))
        .delay_from(|_: &String, n| (n == 2).then(|| ms(250)))
        .on_retry(move |_, n, d| s2.lock().unwrap().push((n, d)))
        .retry_when(|_, n| n <= 3);
    let calls = Arc::new(AtomicU32::new(0));
    let start = Instant::now();
    let r = retrier.run(flaky(100, &calls)).await;
    assert_eq!(
        r,
        Err("attempt 4".to_string()),
        "the veto at retry 4 ends it"
    );
    assert_eq!(
        *seen.lock().unwrap(),
        vec![(1, ms(10)), (2, ms(250)), (3, ms(10))]
    );
    assert_eq!(start.elapsed(), ms(270));
    assert!(format!("{retrier:?}").contains("Retrier"));
}

#[tokio::test(start_paused = true)]
async fn repeat_runs_once_then_as_often_as_the_schedule_allows() {
    let n = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&n);
    let start = Instant::now();
    let last = repeat(&Schedule::constant(ms(100)).take(3), move || {
        let v = c.fetch_add(1, Ordering::SeqCst) + 1;
        async move { v }
    })
    .await;
    assert_eq!(last, 4, "the first run and three repeats");
    assert_eq!(start.elapsed(), ms(300));
}

#[tokio::test(start_paused = true)]
async fn repeat_and_collect_and_repeat_while_keep_every_value() {
    let n = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&n);
    let all = repeat_and_collect(&Schedule::constant(ms(1)).take(3), move || {
        let v = c.fetch_add(1, Ordering::SeqCst);
        async move { v }
    })
    .await;
    assert_eq!(all, vec![0, 1, 2, 3]);
    let c = Arc::new(AtomicU32::new(0));
    let c2 = Arc::clone(&c);
    let while_small = repeat_while(
        &Schedule::forever(),
        |v: &u32| *v < 3,
        move || {
            let v = c2.fetch_add(1, Ordering::SeqCst);
            async move { v }
        },
    )
    .await;
    assert_eq!(
        while_small,
        vec![0, 1, 2, 3],
        "the value that failed the test is kept, and it stops there"
    );
}

#[tokio::test(start_paused = true)]
async fn repeat_until_polls_for_a_condition_and_says_so_when_it_never_comes() {
    let n = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&n);
    let start = Instant::now();
    let r = repeat_until(
        &Schedule::constant(ms(500)).take(10),
        |v: &u32| *v >= 3,
        move || {
            let v = c.fetch_add(1, Ordering::SeqCst) + 1;
            async move { v }
        },
    )
    .await;
    assert_eq!(r, Ok(3));
    assert_eq!(start.elapsed(), ms(1_000), "two waits");
    let never = repeat_until(
        &Schedule::constant(ms(1)).take(2),
        |_: &u32| false,
        || async { 9 },
    )
    .await;
    assert_eq!(
        never,
        Err(ConditionNotMet {
            attempts: 3,
            last: 9
        })
    );
    assert!(never.unwrap_err().to_string().contains("3 attempts"));
}

#[tokio::test(start_paused = true)]
async fn repeat_or_else_returns_the_first_failure_but_routes_later_ones_to_the_handler() {
    // the first run fails: that error is returned
    let r: Result<u32, &str> = repeat_or_else(
        &Schedule::constant(ms(1)).take(3),
        || async { Err("first") },
        |_, _| async { 0 },
    )
    .await;
    assert_eq!(r, Err("first"));
    // a later failure goes to the handler with the repeat number, and its value is the answer
    let n = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&n);
    let r: Result<u32, String> = repeat_or_else(
        &Schedule::constant(ms(1)).take(5),
        move || {
            let k = c.fetch_add(1, Ordering::SeqCst);
            async move {
                if k < 2 {
                    Ok(k)
                } else {
                    Err(format!("broke at run {k}"))
                }
            }
        },
        |e, run| async move { 100 + run + e.len() as u32 },
    )
    .await;
    assert_eq!(r, Ok(100 + 2 + "broke at run 2".len() as u32));
    // all runs succeed: the last value
    let ok: Result<u32, String> = repeat_or_else(
        &Schedule::constant(ms(1)).take(2),
        || async { Ok(5) },
        |_, _| async { 0 },
    )
    .await;
    assert_eq!(ok, Ok(5));
}

#[tokio::test(start_paused = true)]
async fn repeat_with_timeout_gives_up_when_the_whole_thing_takes_too_long() {
    let done = repeat_with_timeout(ms(1_000), &Schedule::constant(ms(100)).take(3), || async {
        1
    })
    .await;
    assert_eq!(done, Ok(1), "300 ms of waiting fits in a second");
    let late = repeat_with_timeout(ms(250), &Schedule::constant(ms(100)).take(10), || async {
        1
    })
    .await;
    assert!(late.is_err(), "a second of waiting does not");
}

#[tokio::test(start_paused = true)]
async fn retry_if_retries_what_it_accepts_until_it_succeeds_or_the_schedule_ends() {
    let schedule: Schedule<String> = Schedule::constant(ms(5)).take(2);
    let calls = Arc::new(AtomicU32::new(0));
    assert_eq!(retry_if(&schedule, |_| true, flaky(2, &calls)).await, Ok(3));
    // accepted every time, but only two retries are allowed: the third failure is the answer
    let calls = Arc::new(AtomicU32::new(0));
    assert_eq!(
        retry_if(&schedule, |_| true, flaky(10, &calls)).await,
        Err("attempt 3".to_string())
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn a_retrier_without_hooks_is_a_plain_retry() {
    let retrier = Retrier::new(Schedule::<String>::constant(ms(5)).take(2));
    let calls = Arc::new(AtomicU32::new(0));
    assert_eq!(retrier.run(flaky(0, &calls)).await, Ok(1), "no failure");
    let calls = Arc::new(AtomicU32::new(0));
    let start = Instant::now();
    assert_eq!(
        retrier.run(flaky(10, &calls)).await,
        Err("attempt 3".to_string()),
        "the schedule ran out"
    );
    assert_eq!(start.elapsed(), ms(10));
}
