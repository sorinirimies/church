//! The circuit breaker, on a hand-moved clock: every transition is deterministic.
#![cfg(feature = "tokio")]

use church_resilience::{
    CircuitBreaker, CircuitBreakerConfig, CircuitState, ManualClock, Policy, Rejected,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use tokio::sync::Notify;

type R = Result<u32, Rejected<String>>;

fn breaker(threshold: u32, successes: u32, trials: u32) -> (CircuitBreaker, ManualClock) {
    let clock = ManualClock::new();
    let b = CircuitBreaker::new(
        CircuitBreakerConfig {
            failure_threshold: threshold,
            reset_timeout: Duration::from_secs(10),
            half_open_success_threshold: successes,
            half_open_max_calls: trials,
        },
        Arc::new(clock.clone()),
    );
    (b, clock)
}

async fn ok(b: &CircuitBreaker) -> R {
    b.execute(|| async { Ok(1) }).await
}

async fn fail(b: &CircuitBreaker) -> R {
    b.execute(|| async { Err(Rejected::Failed("down".to_string())) })
        .await
}

#[tokio::test]
async fn it_opens_after_the_threshold_in_a_row_and_a_success_in_between_starts_the_count_over() {
    let (b, _) = breaker(3, 2, 3);
    assert_eq!(fail(&b).await, Err(Rejected::Failed("down".into())));
    assert_eq!(fail(&b).await, Err(Rejected::Failed("down".into())));
    assert_eq!((b.state(), b.failures()), (CircuitState::Closed, 2));
    assert!(ok(&b).await.is_ok());
    assert_eq!(b.failures(), 0, "a success resets the run of failures");
    for _ in 0..3 {
        let _ = fail(&b).await;
    }
    assert_eq!(b.state(), CircuitState::Open);
    assert_eq!(
        ok(&b).await,
        Err(Rejected::CircuitOpen),
        "refused without running"
    );
}

#[tokio::test]
async fn an_open_breaker_does_not_run_the_operation() {
    let (b, _) = breaker(1, 1, 1);
    let _ = fail(&b).await;
    let ran = Arc::new(AtomicU32::new(0));
    let r = Arc::clone(&ran);
    let result: Result<(), Rejected<String>> = b
        .execute(move || {
            let r = Arc::clone(&r);
            async move {
                r.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .await;
    assert_eq!(result, Err(Rejected::CircuitOpen));
    assert_eq!(ran.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn after_the_timeout_trial_calls_pass_and_enough_successes_close_it() {
    let (b, clock) = breaker(1, 2, 3);
    let _ = fail(&b).await;
    assert_eq!(ok(&b).await, Err(Rejected::CircuitOpen));
    clock.advance_ms(9_999);
    assert_eq!(ok(&b).await, Err(Rejected::CircuitOpen), "not yet");
    clock.advance_ms(1);
    assert!(ok(&b).await.is_ok());
    assert_eq!(b.state(), CircuitState::HalfOpen, "one success of two");
    assert!(ok(&b).await.is_ok());
    assert_eq!(b.state(), CircuitState::Closed);
    assert_eq!(b.failures(), 0);
}

#[tokio::test]
async fn a_failed_trial_opens_it_again_and_restarts_the_timeout() {
    let (b, clock) = breaker(1, 2, 3);
    let _ = fail(&b).await;
    clock.advance_ms(10_000);
    let _ = fail(&b).await; // the trial fails
    assert_eq!(b.state(), CircuitState::Open);
    clock.advance_ms(5_000);
    assert_eq!(
        ok(&b).await,
        Err(Rejected::CircuitOpen),
        "the timeout restarted at the failed trial"
    );
    clock.advance_ms(5_000);
    assert!(ok(&b).await.is_ok());
}

fn held(
    b: &CircuitBreaker,
    gate: &Arc<Notify>,
) -> tokio::task::JoinHandle<Result<(), Rejected<String>>> {
    let (b, gate) = (b.clone(), Arc::clone(gate));
    tokio::spawn(async move {
        b.execute(move || {
            let gate = Arc::clone(&gate);
            async move {
                gate.notified().await;
                Ok(())
            }
        })
        .await
    })
}

#[tokio::test]
async fn only_the_allowed_number_of_trial_calls_run_at_once() {
    let (b, clock) = breaker(1, 5, 2);
    let _ = fail(&b).await;
    clock.advance_ms(10_000);
    let gate = Arc::new(Notify::new());
    let (t1, t2) = (held(&b, &gate), held(&b, &gate));
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        ok(&b).await,
        Err(Rejected::CircuitOpen),
        "both trial slots are taken"
    );
    gate.notify_waiters();
    assert_eq!(t1.await.unwrap(), Ok(()));
    assert_eq!(t2.await.unwrap(), Ok(()));
    assert!(ok(&b).await.is_ok(), "the slots were given back");
}

#[tokio::test]
async fn of_many_concurrent_callers_racing_for_the_trial_slots_no_more_than_allowed_get_one() {
    let (b, clock) = breaker(1, 100, 3);
    let _ = fail(&b).await;
    clock.advance_ms(10_000);
    let (running, peak, gate) = (
        Arc::new(AtomicU32::new(0)),
        Arc::new(AtomicU32::new(0)),
        Arc::new(Notify::new()),
    );
    let tasks: Vec<_> = (0..20)
        .map(|_| {
            let (b, running, peak, gate) = (
                b.clone(),
                Arc::clone(&running),
                Arc::clone(&peak),
                Arc::clone(&gate),
            );
            tokio::spawn(async move {
                b.execute(move || {
                    let (running, peak, gate) =
                        (Arc::clone(&running), Arc::clone(&peak), Arc::clone(&gate));
                    async move {
                        let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(now, Ordering::SeqCst);
                        gate.notified().await;
                        running.fetch_sub(1, Ordering::SeqCst);
                        Ok::<(), Rejected<String>>(())
                    }
                })
                .await
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        peak.load(Ordering::SeqCst) <= 3,
        "peak {}",
        peak.load(Ordering::SeqCst)
    );
    gate.notify_waiters();
    let mut refused = 0;
    for t in tasks {
        if t.await.unwrap() == Err(Rejected::CircuitOpen) {
            refused += 1;
        }
    }
    assert!(
        refused >= 17,
        "at most 3 of 20 were admitted at the start: {refused} refused"
    );
}

#[tokio::test]
async fn a_refusal_from_an_inner_policy_is_not_a_failure_of_the_dependency() {
    let (b, _) = breaker(2, 1, 1);
    for _ in 0..5 {
        let _: Result<(), _> = b.execute(|| async { Err(Rejected::<String>::Full) }).await;
    }
    assert_eq!(
        (b.state(), b.failures()),
        (CircuitState::Closed, 0),
        "being full is not the service failing"
    );
    for _ in 0..2 {
        let _: Result<(), _> = b
            .execute(|| async { Err(Rejected::<String>::TimedOut) })
            .await;
    }
    assert_eq!(b.state(), CircuitState::Open, "but a timeout is");
}

#[tokio::test]
async fn trip_and_reset_work_by_hand_and_a_dropped_trial_gives_its_slot_back() {
    let (b, clock) = breaker(5, 1, 1);
    b.trip();
    assert_eq!(b.state(), CircuitState::Open);
    b.reset();
    assert_eq!((b.state(), b.failures()), (CircuitState::Closed, 0));
    b.trip();
    clock.advance_ms(10_000);
    let b2 = b.clone();
    let task = tokio::spawn(async move {
        b2.execute(|| async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok::<(), Rejected<String>>(())
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        ok(&b).await,
        Err(Rejected::CircuitOpen),
        "the one trial slot is taken"
    );
    task.abort();
    let _ = task.await;
    assert!(
        ok(&b).await.is_ok(),
        "the cancelled trial freed its slot and counted as neither success nor failure"
    );
}

#[tokio::test]
async fn a_call_admitted_while_closed_that_succeeds_after_the_breaker_opened_does_not_close_it() {
    let (b, _) = breaker(1, 1, 1);
    let gate = Arc::new(Notify::new());
    let (b2, g2) = (b.clone(), Arc::clone(&gate));
    let slow = tokio::spawn(async move {
        b2.execute(move || {
            let g = Arc::clone(&g2);
            async move {
                g.notified().await;
                Ok::<u32, Rejected<String>>(1)
            }
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    // meanwhile the dependency fails for others and the breaker opens
    let _ = fail(&b).await;
    assert_eq!(b.state(), CircuitState::Open);
    gate.notify_waiters();
    assert_eq!(
        slow.await.unwrap(),
        Ok(1),
        "its own result is returned to it"
    );
    assert_eq!(
        b.state(),
        CircuitState::Open,
        "a success from before the breaker opened is not evidence that it has recovered"
    );
}

#[tokio::test]
async fn a_trial_that_is_refused_by_an_inner_policy_frees_its_slot_without_counting_either_way() {
    let (b, clock) = breaker(1, 1, 1);
    let _ = fail(&b).await;
    clock.advance_ms(10_000);
    let refused: Result<(), _> = b.execute(|| async { Err(Rejected::<String>::Full) }).await;
    assert_eq!(refused, Err(Rejected::Full));
    assert_eq!(
        b.state(),
        CircuitState::HalfOpen,
        "neither a success nor a failure of the dependency"
    );
    assert!(
        ok(&b).await.is_ok(),
        "the trial slot was given back, and a real success closes it"
    );
    assert_eq!(b.state(), CircuitState::Closed);
}

#[tokio::test]
async fn a_trial_that_outlives_its_half_open_round_does_not_decide_the_next_one() {
    // one success closes it, two trials at a time
    let (b, clock) = breaker(1, 1, 2);
    let _ = fail(&b).await;
    clock.advance_ms(10_000);
    // round one: a slow trial starts...
    let old_gate = Arc::new(Notify::new());
    let (b2, g2) = (b.clone(), Arc::clone(&old_gate));
    let old_trial = tokio::spawn(async move {
        b2.execute(move || {
            let g = Arc::clone(&g2);
            async move {
                g.notified().await;
                Ok::<u32, Rejected<String>>(1)
            }
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(b.state(), CircuitState::HalfOpen);
    // ...and another trial fails, which opens the breaker again
    let _ = fail(&b).await;
    assert_eq!(b.state(), CircuitState::Open);
    // round two, a timeout later: both trial slots are taken by calls still running
    clock.advance_ms(10_000);
    let new_gate = Arc::new(Notify::new());
    let new_trials: Vec<_> = (0..2)
        .map(|_| {
            let (b2, g2) = (b.clone(), Arc::clone(&new_gate));
            tokio::spawn(async move {
                b2.execute(move || {
                    let g = Arc::clone(&g2);
                    async move {
                        g.notified().await;
                        Ok::<u32, Rejected<String>>(2)
                    }
                })
                .await
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(b.state(), CircuitState::HalfOpen);
    // the trial of round one succeeds at last: it is news about the past
    old_gate.notify_waiters();
    assert_eq!(old_trial.await.unwrap(), Ok(1));
    assert_eq!(
        b.state(),
        CircuitState::HalfOpen,
        "a success from an earlier round must not close the breaker"
    );
    assert_eq!(
        ok(&b).await,
        Err(Rejected::CircuitOpen),
        "nor free a trial slot of this round"
    );
    // this round's own trials decide it
    new_gate.notify_waiters();
    for t in new_trials {
        assert_eq!(t.await.unwrap(), Ok(2));
    }
    assert_eq!(b.state(), CircuitState::Closed);
}

#[tokio::test]
async fn a_trial_still_running_when_the_breaker_is_reset_does_not_count_afterwards() {
    let (b, clock) = breaker(1, 1, 1);
    let _ = fail(&b).await;
    clock.advance_ms(10_000);
    let gate = Arc::new(Notify::new());
    let (b2, g2) = (b.clone(), Arc::clone(&gate));
    let trial = tokio::spawn(async move {
        b2.execute(move || {
            let g = Arc::clone(&g2);
            async move {
                g.notified().await;
                Err::<u32, _>(Rejected::Failed("late".to_string()))
            }
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    b.reset();
    gate.notify_waiters();
    assert!(trial.await.unwrap().is_err());
    assert_eq!(
        (b.state(), b.failures()),
        (CircuitState::Closed, 0),
        "a trial from before the reset says nothing about the closed breaker"
    );
}
