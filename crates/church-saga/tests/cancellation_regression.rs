//! Cancellation during rollback and irreversible steps.
#![cfg(feature = "std")]

use church_saga::{OnCompensationFailure, Rollback, Saga};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn cancellation_during_compensation_hands_over_undos_not_yet_started() {
    let handed: Arc<Mutex<Option<Rollback<'static, &'static str>>>> = Arc::default();
    let slot = Arc::clone(&handed);
    let saga = Saga::start(
        "first",
        |()| async { Ok::<_, &str>(1) },
        |_| async { Ok(()) },
    )
    .then(
        "second",
        |n| async move { Ok(n + 1) },
        |_| async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(())
        },
    )
    .then(
        "fail",
        |_| async { Err::<i32, _>("failed") },
        |_| async { Ok(()) },
    );
    let run = saga.run_guarded((), move |rollback| {
        *slot.lock().expect("slot") = Some(rollback);
    });
    assert!(
        tokio::time::timeout(Duration::from_secs(1), run)
            .await
            .is_err()
    );
    let rollback = handed.lock().expect("slot").take().expect("handoff");
    assert_eq!(rollback.steps(), ["first"]);
    assert_eq!(rollback.run().await.0, ["first"]);
}

#[tokio::test]
async fn guarded_rollback_follows_the_failure_policy() {
    for policy in [OnCompensationFailure::Continue, OnCompensationFailure::Stop] {
        let saga = Saga::start(
            "first",
            |()| async { Ok::<_, &str>(1) },
            |_| async { Ok(()) },
        )
        .then(
            "second",
            |n| async move { Ok(n + 1) },
            |_| async { Err("undo failed") },
        )
        .then(
            "fail",
            |_| async { Err::<i32, _>("failed") },
            |_| async { Ok(()) },
        )
        .on_compensation_failure(policy);
        let outcome = saga.run_guarded((), |_| panic!("completed")).await;
        assert_eq!(outcome.compensation_failures.len(), 1);
        let expected = if policy == OnCompensationFailure::Continue {
            vec!["first"]
        } else {
            vec![]
        };
        assert_eq!(outcome.compensated, expected);
        assert!(!outcome.fully_compensated());
    }
}

#[tokio::test]
async fn an_irreversible_effect_is_not_reported_as_compensated() {
    let saga = || {
        Saga::start(
            "reserve",
            |()| async { Ok::<_, &str>(1) },
            |_| async { Ok(()) },
        )
        .then_irreversible("ship", |n| async move { Ok(n + 1) })
        .then(
            "fail",
            |_| async { Err::<i32, _>("failed") },
            |_| async { Ok(()) },
        )
    };
    let outcome = saga().run(()).await;
    assert_eq!(outcome.completed, ["reserve", "ship"]);
    assert_eq!(outcome.compensated, ["reserve"]);
    assert!(!outcome.fully_compensated());
    let guarded = saga().run_guarded((), |_| panic!("completed")).await;
    assert_eq!(guarded, outcome);
}
