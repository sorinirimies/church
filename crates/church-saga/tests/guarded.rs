//! `run_guarded`: a saga whose future is dropped half way hands what it had done to a callback, which can undo it.
#![cfg(feature = "std")]

use church_saga::{OnCompensationFailure, Saga};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Log = Arc<Mutex<Vec<String>>>;

fn note(log: &Log, s: &str) {
    log.lock().expect("a log").push(s.to_string());
}

fn names(log: &Log) -> Vec<String> {
    log.lock().expect("a log").clone()
}

/// reserve -> charge -> (hangs when told) ship, each noting what it did and undid.
fn saga(
    log: &Log,
    hang_at: Option<&'static str>,
    fail_ship: bool,
) -> Saga<'static, u32, u32, String> {
    let step = |name: &'static str| {
        let (a, u) = (Arc::clone(log), Arc::clone(log));
        (
            move |n: u32| async move {
                note(&a, &format!("do {name}"));
                if hang_at == Some(name) {
                    tokio::time::sleep(Duration::from_secs(3_600)).await;
                }
                if fail_ship && name == "ship" {
                    return Err("no stock".to_string());
                }
                Ok(n + 1)
            },
            move |_: u32| async move {
                note(&u, &format!("undo {name}"));
                Ok::<(), String>(())
            },
        )
    };
    let ((d1, u1), (d2, u2), (d3, u3)) = (step("reserve"), step("charge"), step("ship"));
    Saga::start("reserve", d1, u1)
        .then("charge", d2, u2)
        .then("ship", d3, u3)
}

#[tokio::test(start_paused = true)]
async fn a_saga_dropped_while_a_step_runs_hands_over_the_compensations_of_the_steps_that_had_succeeded()
 {
    let log: Log = Arc::default();
    let handed: Arc<Mutex<Option<church_saga::Rollback<'static, String>>>> = Arc::default();
    let h = Arc::clone(&handed);
    let run = saga(&log, Some("ship"), false).run_guarded(1, move |r| {
        *h.lock().expect("a slot") = Some(r);
    });
    // cancelled by a timeout while "ship" hangs
    let timed_out = tokio::time::timeout(Duration::from_secs(1), run).await;
    assert!(timed_out.is_err());
    assert_eq!(names(&log), ["do reserve", "do charge", "do ship"]);
    let rollback = handed
        .lock()
        .expect("a slot")
        .take()
        .expect("called at the drop");
    assert_eq!(
        rollback.steps(),
        ["reserve", "charge"],
        "the step that was running is not one of them: it did not finish"
    );
    assert!(format!("{rollback:?}").contains("Rollback"));
    let (undone, failed) = rollback.run().await;
    assert_eq!(
        (undone, failed.len()),
        (vec!["charge", "reserve"], 0),
        "newest first"
    );
    assert_eq!(names(&log)[3..], ["undo charge", "undo reserve"]);
}

#[tokio::test(start_paused = true)]
async fn the_rollback_can_be_run_on_a_task_from_the_callback_which_is_what_it_is_for() {
    let log: Log = Arc::default();
    let run = saga(&log, Some("charge"), false).run_guarded(1, |r| {
        tokio::spawn(async move {
            let _ = r.run().await;
        });
    });
    assert!(
        tokio::time::timeout(Duration::from_secs(1), run)
            .await
            .is_err()
    );
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(names(&log), ["do reserve", "do charge", "undo reserve"]);
}

#[tokio::test(start_paused = true)]
async fn nothing_is_handed_over_when_nothing_had_succeeded_or_when_the_saga_finished() {
    let called = Arc::new(Mutex::new(0u32));
    // dropped in the first step: nothing to undo
    let c = Arc::clone(&called);
    let log: Log = Arc::default();
    let run =
        saga(&log, Some("reserve"), false).run_guarded(1, move |_| *c.lock().expect("n") += 1);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), run)
            .await
            .is_err()
    );
    assert_eq!(*called.lock().expect("n"), 0);
    // dropped before it was ever polled
    let c = Arc::clone(&called);
    drop(saga(&log, None, false).run_guarded(1, move |_| *c.lock().expect("n") += 1));
    assert_eq!(*called.lock().expect("n"), 0);
    // ran to its end
    let c = Arc::clone(&called);
    let log: Log = Arc::default();
    let outcome = saga(&log, None, false)
        .run_guarded(1, move |_| *c.lock().expect("n") += 1)
        .await;
    assert_eq!(outcome.result, Ok(4));
    assert_eq!(outcome.completed, ["reserve", "charge", "ship"]);
    assert_eq!(*called.lock().expect("n"), 0);
}

#[tokio::test(start_paused = true)]
async fn a_saga_that_fails_undoes_itself_as_run_does_and_hands_nothing_over() {
    let called = Arc::new(Mutex::new(0u32));
    let c = Arc::clone(&called);
    let log: Log = Arc::default();
    let outcome = saga(&log, None, true)
        .run_guarded(1, move |_| *c.lock().expect("n") += 1)
        .await;
    assert_eq!(outcome.failure().expect("fails").step, "ship");
    assert_eq!(outcome.compensated, ["charge", "reserve"]);
    assert!(outcome.fully_compensated());
    assert_eq!(
        *called.lock().expect("n"),
        0,
        "it finished: nothing was cancelled"
    );
    assert_eq!(
        names(&log),
        [
            "do reserve",
            "do charge",
            "do ship",
            "undo charge",
            "undo reserve"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_dropped_saga_is_the_same_whichever_step_it_is_dropped_in() {
    for hang in ["reserve", "charge", "ship"] {
        let log: Log = Arc::default();
        let steps: Arc<Mutex<Vec<&'static str>>> = Arc::default();
        let s = Arc::clone(&steps);
        let run = saga(&log, Some(hang), false).run_guarded(1, move |r| {
            *s.lock().expect("steps") = r.steps();
        });
        let _ = tokio::time::timeout(Duration::from_secs(1), run).await;
        let want: &[&str] = match hang {
            "reserve" => &[],
            "charge" => &["reserve"],
            _ => &["reserve", "charge"],
        };
        assert_eq!(*steps.lock().expect("steps"), want, "dropped in {hang}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_rollback_follows_the_compensation_policy_of_the_saga() {
    let log: Log = Arc::default();
    for (policy, want, failures) in [
        (
            OnCompensationFailure::Continue,
            vec!["undo two failed", "undo one"],
            1,
        ),
        (OnCompensationFailure::Stop, vec!["undo two failed"], 1),
    ] {
        log.lock().expect("a log").clear();
        let handed: Arc<Mutex<Option<church_saga::Rollback<'static, String>>>> = Arc::default();
        let h = Arc::clone(&handed);
        let saga = {
            // the saga is rebuilt for each policy (it is consumed by a run)
            let (a, u1, u2) = (Arc::clone(&log), Arc::clone(&log), Arc::clone(&log));
            Saga::start(
                "one",
                |n: u32| async move { Ok::<_, String>(n) },
                move |_| async move {
                    note(&u1, "undo one");
                    Ok(())
                },
            )
            .then(
                "two",
                |n| async move { Ok(n) },
                move |_| async move {
                    note(&u2, "undo two failed");
                    Err("cannot".to_string())
                },
            )
            .then(
                "three",
                move |n| async move {
                    note(&a, "do three");
                    tokio::time::sleep(Duration::from_secs(3_600)).await;
                    Ok(n)
                },
                |_| async { Ok(()) },
            )
            .on_compensation_failure(policy)
        };
        let run = saga.run_guarded(1, move |r| *h.lock().expect("a slot") = Some(r));
        let _ = tokio::time::timeout(Duration::from_secs(1), run).await;
        let rollback = handed.lock().expect("a slot").take().expect("handed");
        let (_, failed) = rollback.run().await;
        assert_eq!(failed.len(), failures);
        assert_eq!(names(&log)[1..], want, "{policy:?}");
    }
}
