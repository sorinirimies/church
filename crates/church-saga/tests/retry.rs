//! `retried` and `bounded`: the waiting is given, so the tests count it instead of waiting; and a saga that uses them to undo what is flaky and to bound what hangs.

#![cfg(feature = "retry")]

use church_saga::{Bounded, Saga, bounded, retried};
use church_schedule::Schedule;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A `sleep` that does not wait and writes down how long it was asked to.
fn recording(log: &Rc<RefCell<Vec<Duration>>>) -> impl Fn(Duration) -> std::future::Ready<()> {
    let log = Rc::clone(log);
    move |d| {
        log.borrow_mut().push(d);
        std::future::ready(())
    }
}

#[tokio::test]
async fn a_flaky_call_is_tried_again_after_each_delay_of_the_schedule_and_the_first_try_is_at_once()
{
    let waits = Rc::new(RefCell::new(Vec::new()));
    let calls = AtomicU32::new(0);
    let r = retried(
        Schedule::exponential(ms(10), 2.0).take(5),
        recording(&waits),
        || async {
            let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
            if n < 4 {
                Err(format!("failure {n}"))
            } else {
                Ok(n)
            }
        },
    )
    .await;
    assert_eq!(r, Ok(4));
    assert_eq!(
        *waits.borrow(),
        [ms(10), ms(20), ms(40)],
        "a wait after each failure, none after the success"
    );
}

#[tokio::test]
async fn when_the_schedule_ends_the_error_of_the_last_attempt_is_returned_not_the_first() {
    let waits = Rc::new(RefCell::new(Vec::new()));
    let calls = AtomicU32::new(0);
    let r: Result<(), String> = retried(
        Schedule::constant(ms(5)).take(2),
        recording(&waits),
        || async {
            Err(format!(
                "failure {}",
                calls.fetch_add(1, Ordering::SeqCst) + 1
            ))
        },
    )
    .await;
    assert_eq!(
        r,
        Err("failure 3".to_string()),
        "the first try and two more"
    );
    assert_eq!(waits.borrow().len(), 2, "no wait after the last failure");
    // a schedule of nothing tries once
    let once: Result<(), String> = retried(
        Schedule::constant(ms(5)).take(0),
        recording(&waits),
        || async { Err("no".to_string()) },
    )
    .await;
    assert_eq!(once, Err("no".to_string()));
    assert_eq!(waits.borrow().len(), 2);
}

#[tokio::test]
async fn the_schedule_is_given_the_error_so_it_can_stop_on_the_one_that_is_not_worth_another_try() {
    let calls = AtomicU32::new(0);
    // `while_` stops the schedule on an error of that kind
    let schedule = Schedule::constant(ms(1)).while_input(|e: &String| e != "fatal");
    let r: Result<(), String> = retried(
        schedule,
        |_| std::future::ready(()),
        || async {
            if calls.fetch_add(1, Ordering::SeqCst) < 2 {
                Err("busy".to_string())
            } else {
                Err("fatal".to_string())
            }
        },
    )
    .await;
    assert_eq!(r, Err("fatal".to_string()));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "the fatal one ended it, the busy ones did not"
    );
}

#[tokio::test(start_paused = true)]
async fn with_a_real_sleep_the_waits_add_up() {
    let t0 = tokio::time::Instant::now();
    let calls = AtomicU32::new(0);
    let r: Result<u32, String> = retried(
        Schedule::constant(ms(100)).take(5),
        tokio::time::sleep,
        || async {
            if calls.fetch_add(1, Ordering::SeqCst) < 3 {
                Err("x".to_string())
            } else {
                Ok(9)
            }
        },
    )
    .await;
    assert_eq!(r, Ok(9));
    assert_eq!(t0.elapsed(), ms(300));
}

#[tokio::test(start_paused = true)]
async fn a_step_that_finishes_in_time_is_its_own_result_and_one_that_does_not_is_timed_out() {
    let ok: Result<u32, Bounded<String>> = bounded(tokio::time::sleep(ms(100)), async {
        tokio::time::sleep(ms(50)).await;
        Ok(5)
    })
    .await;
    assert_eq!(ok, Ok(5));
    let failed: Result<u32, Bounded<String>> = bounded(tokio::time::sleep(ms(100)), async {
        tokio::time::sleep(ms(50)).await;
        Err("declined".to_string())
    })
    .await;
    assert_eq!(failed, Err(Bounded::Failed("declined".to_string())));
    let t0 = tokio::time::Instant::now();
    let slow: Result<u32, Bounded<String>> = bounded(tokio::time::sleep(ms(100)), async {
        tokio::time::sleep(ms(10_000)).await;
        Ok(1)
    })
    .await;
    assert_eq!(slow, Err(Bounded::TimedOut));
    assert_eq!(
        t0.elapsed(),
        ms(100),
        "given up on when the time ran out, not when the step would have ended"
    );
    assert_eq!(
        Bounded::<String>::TimedOut.to_string(),
        "the step ran out of time"
    );
    assert_eq!(Bounded::Failed("e".to_string()).to_string(), "e");
}

#[tokio::test(start_paused = true)]
async fn a_step_that_ends_in_the_very_moment_the_timer_does_counts_as_finished() {
    let r: Result<u32, Bounded<String>> = bounded(tokio::time::sleep(ms(100)), async {
        tokio::time::sleep(ms(100)).await;
        Ok(7)
    })
    .await;
    assert_eq!(r, Ok(7), "the step is polled first");
}

#[tokio::test(start_paused = true)]
async fn a_saga_bounds_a_step_that_hangs_and_retries_the_undo_that_is_flaky() {
    let undo_tries = Arc::new(AtomicU32::new(0));
    let undo = |tries: Arc<AtomicU32>| {
        move |_: u32| async move {
            retried(
                Schedule::constant(ms(50)).take(5),
                tokio::time::sleep,
                || {
                    let tries = Arc::clone(&tries);
                    async move {
                        if tries.fetch_add(1, Ordering::SeqCst) < 2 {
                            Err("busy".to_string())
                        } else {
                            Ok(())
                        }
                    }
                },
            )
            .await
        }
    };
    let t0 = tokio::time::Instant::now();
    let outcome = Saga::start(
        "reserve",
        |n: u32| async move { Ok::<_, String>(n) },
        undo(Arc::clone(&undo_tries)),
    )
    .then(
        "charge",
        |n| async move {
            // a payment service that never answers: bounded to a second
            bounded(tokio::time::sleep(ms(1_000)), async move {
                std::future::pending::<()>().await;
                Ok::<u32, String>(n)
            })
            .await
            .map_err(|e| e.to_string())
        },
        |_| async { Ok(()) },
    )
    .run(1)
    .await;
    let failure = outcome.failure().expect("fails");
    assert_eq!(
        (failure.step, failure.error.as_str()),
        ("charge", "the step ran out of time")
    );
    assert_eq!(
        outcome.compensated,
        ["reserve"],
        "what was done is undone, after the undo's own retries"
    );
    assert_eq!(undo_tries.load(Ordering::SeqCst), 3);
    assert_eq!(
        t0.elapsed(),
        ms(1_000 + 50 + 50),
        "a second for the hung step, two waits for the flaky undo"
    );
}
