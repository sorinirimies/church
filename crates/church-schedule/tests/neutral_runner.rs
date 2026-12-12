//! Executor-neutral runners accept their own sleep function, including without std features.
use church_schedule::{
    Schedule, repeat_or_else_with_sleep, repeat_until_with_sleep, repeat_while_with_sleep,
    repeat_with_deadline, repeat_with_sleep, retry_if_with_sleep, retry_or_else_with_sleep,
    retry_with_sleep,
};
use std::cell::RefCell;
use std::time::Duration;

#[tokio::test]
async fn caller_deadline_stops_pending_work_and_ready_work_wins_ties() {
    let stopped = repeat_with_deadline(
        &Schedule::<u32>::forever(),
        || async { core::future::pending::<u32>().await },
        |_| async {},
        async {},
    )
    .await;
    assert_eq!(stopped, None);
    let ready =
        repeat_with_deadline(&Schedule::recurs(0), || async { 7 }, |_| async {}, async {}).await;
    assert_eq!(ready, Some(7));
}

#[tokio::test]
async fn ready_deadline_stops_before_starting_another_ready_repeat() {
    let mut calls = 0;
    let result = repeat_with_deadline(
        &Schedule::recurs(3),
        || {
            calls += 1;
            core::future::ready(calls)
        },
        |_| core::future::ready(()),
        core::future::ready(()),
    )
    .await;
    assert_eq!(result, None);
    assert_eq!(calls, 1);
}

#[tokio::test]
async fn ready_repeats_finish_if_the_deadline_stays_pending() {
    let mut calls = 0;
    let result = repeat_with_deadline(
        &Schedule::recurs(3),
        || {
            calls += 1;
            core::future::ready(calls)
        },
        |_| core::future::ready(()),
        core::future::pending(),
    )
    .await;
    assert_eq!(result, Some(4));
}

#[tokio::test]
async fn fallbacks_work_with_supplied_sleeps() {
    let waits = RefCell::new(Vec::new());
    let result = retry_or_else_with_sleep(
        &Schedule::recurs(1),
        || async { Err::<u32, _>(3) },
        |e| async move { e * 2 },
        |d| {
            waits.borrow_mut().push(d);
            async {}
        },
    )
    .await;
    assert_eq!(result, 6);
    let mut calls = 0;
    let result = repeat_or_else_with_sleep(
        &Schedule::recurs(3),
        || {
            calls += 1;
            async move { if calls == 1 { Ok(5) } else { Err("later") } }
        },
        |_, n| async move { n },
        |d| {
            waits.borrow_mut().push(d);
            async {}
        },
    )
    .await;
    assert_eq!(result, Ok(1));
    assert_eq!(waits.borrow().len(), 2);
    let failure = repeat_until_with_sleep(
        &Schedule::recurs(1),
        |v| *v == 2,
        || async { 1 },
        |_| async {},
    )
    .await
    .expect_err("never met");
    assert_eq!((failure.attempts, failure.last), (2, 1));
    let success = repeat_until_with_sleep(
        &Schedule::recurs(0),
        |v| *v == 2,
        || async { 2 },
        |_| async {},
    )
    .await;
    assert_eq!(success, Ok(2));
}

#[tokio::test]
async fn retry_uses_supplied_sleep_and_returns_the_last_error() {
    let waits = RefCell::new(Vec::new());
    let mut attempts = 0;
    let result = retry_with_sleep(
        &Schedule::linear(Duration::from_millis(2)).take(2),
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
    assert_eq!(
        *waits.borrow(),
        [Duration::from_millis(2), Duration::from_millis(4)]
    );
}

#[tokio::test]
async fn conditional_runners_stop_without_sleeping_after_a_refusal() {
    let waits = RefCell::new(Vec::new());
    let mut attempts = 0;
    let result = retry_if_with_sleep(
        &Schedule::forever(),
        |e: &u32| *e < 2,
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
    assert_eq!(result, Err(2));
    assert_eq!(waits.borrow().len(), 1);
    let mut count = 0;
    let values = repeat_while_with_sleep(
        &Schedule::forever(),
        |v| *v < 3,
        || {
            count += 1;
            async move { count }
        },
        |duration| {
            waits.borrow_mut().push(duration);
            async {}
        },
    )
    .await;
    assert_eq!(values, [1, 2, 3]);
    assert_eq!(waits.borrow().len(), 3);
}

#[tokio::test]
async fn repeat_uses_its_own_wait_and_returns_last_value() {
    let waits = RefCell::new(Vec::new());
    let mut attempts = 0;
    let result = repeat_with_sleep(
        &Schedule::constant(Duration::from_millis(5)).take(2),
        || {
            attempts += 1;
            async move { attempts }
        },
        |duration| {
            waits.borrow_mut().push(duration);
            async {}
        },
    )
    .await;
    assert_eq!(result, 3);
    assert_eq!(*waits.borrow(), [Duration::from_millis(5); 2]);
}
