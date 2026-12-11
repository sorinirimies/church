//! Sagas: forward order, compensation in reverse, typed hand-over, failing compensations, and a cart that really is undone.

use church_saga::{OnCompensationFailure, PlannedStep, Saga};
use std::sync::{Arc, Mutex};

type Log = Arc<Mutex<Vec<String>>>;

fn note(log: &Log, what: impl Into<String>) {
    log.lock().expect("test lock").push(what.into());
}

#[tokio::test]
async fn every_step_runs_in_order_and_the_output_is_the_last_steps() {
    let log: Log = Arc::default();
    let (l1, l2, l3) = (Arc::clone(&log), Arc::clone(&log), Arc::clone(&log));
    let outcome = Saga::start(
        "one",
        move |n: u32| async move {
            note(&l1, "one");
            Ok::<_, String>(n + 1)
        },
        |_| async { Ok(()) },
    )
    .then(
        "two",
        move |n| async move {
            note(&l2, format!("two got {n}"));
            Ok(n * 10)
        },
        |_| async { Ok(()) },
    )
    .then(
        "three",
        move |n| async move {
            note(&l3, format!("three got {n}"));
            Ok(format!("done {n}"))
        },
        |_| async { Ok(()) },
    )
    .run(1)
    .await;
    assert_eq!(
        outcome.result,
        Ok("done 20".to_string()),
        "a different type at the end: the chain is typed"
    );
    assert_eq!(outcome.completed, ["one", "two", "three"]);
    assert!(outcome.compensated.is_empty() && outcome.is_success());
    assert_eq!(
        *log.lock().expect("test lock"),
        ["one", "two got 2", "three got 20"]
    );
}

#[tokio::test]
async fn a_failing_step_undoes_the_ones_before_it_newest_first_and_never_the_failed_or_later_ones()
{
    let log: Log = Arc::default();
    let step = |name: &'static str, log: &Log| {
        let (run, undo) = (Arc::clone(log), Arc::clone(log));
        (
            move |n: u32| async move {
                note(&run, format!("do {name}"));
                Ok::<_, String>(n + 1)
            },
            move |_n: u32| async move {
                note(&undo, format!("undo {name}"));
                Ok(())
            },
        )
    };
    let (a_do, a_undo) = step("a", &log);
    let (b_do, b_undo) = step("b", &log);
    let (d_do, d_undo) = step("d", &log);
    let log_c = Arc::clone(&log);
    let outcome = Saga::start("a", a_do, a_undo)
        .then("b", b_do, b_undo)
        .then(
            "c",
            move |_n: u32| async move {
                note(&log_c, "do c (fails)");
                Err::<u32, _>("c broke".to_string())
            },
            |_n: u32| async { Ok(()) },
        )
        .then("d", d_do, d_undo)
        .run(0)
        .await;
    assert_eq!(
        outcome.failure().map(|f| (f.step, f.error.as_str())),
        Some(("c", "c broke"))
    );
    assert_eq!(outcome.completed, ["a", "b"]);
    assert_eq!(outcome.compensated, ["b", "a"]);
    assert!(outcome.fully_compensated());
    assert_eq!(
        *log.lock().expect("test lock"),
        ["do a", "do b", "do c (fails)", "undo b", "undo a"],
        "d never ran, c is not undone"
    );
}

#[tokio::test]
async fn a_compensation_receives_what_its_step_produced() {
    let seen: Arc<Mutex<Option<u32>>> = Arc::default();
    let s2 = Arc::clone(&seen);
    let outcome = Saga::start(
        "reserve",
        |()| async { Ok::<_, String>(42u32) },
        move |reservation| async move {
            *s2.lock().expect("test lock") = Some(reservation);
            Ok(())
        },
    )
    .then_irreversible("explode", |_| async { Err::<u32, _>("boom".to_string()) })
    .run(())
    .await;
    assert!(outcome.fully_compensated());
    assert_eq!(
        *seen.lock().expect("test lock"),
        Some(42),
        "the id to release is the one the step returned"
    );
}

#[tokio::test]
async fn a_failing_compensation_is_reported_and_by_default_the_rest_are_still_undone() {
    let log: Log = Arc::default();
    let (l_a, l_c) = (Arc::clone(&log), Arc::clone(&log));
    let outcome = Saga::start(
        "a",
        |()| async { Ok::<_, String>(1u32) },
        move |_| async move {
            note(&l_a, "undo a");
            Ok(())
        },
    )
    .then(
        "b",
        |n| async move { Ok::<_, String>(n + 1) },
        |_| async { Err("cannot undo b".to_string()) },
    )
    .then(
        "c",
        |n| async move { Ok(n + 1) },
        move |_| async move {
            note(&l_c, "undo c");
            Ok(())
        },
    )
    .then_irreversible("d", |_| async { Err::<u32, _>("d failed".to_string()) })
    .run(())
    .await;
    assert_eq!(
        outcome.compensated,
        ["c", "a"],
        "c and a were undone; b could not be"
    );
    assert_eq!(outcome.compensation_failures.len(), 1);
    assert_eq!(
        (
            outcome.compensation_failures[0].step,
            outcome.compensation_failures[0].error.as_str()
        ),
        ("b", "cannot undo b")
    );
    assert!(
        !outcome.fully_compensated(),
        "something was left undone: a person needs to know"
    );
    assert_eq!(*log.lock().expect("test lock"), ["undo c", "undo a"]);
}

#[tokio::test]
async fn with_stop_the_first_failed_compensation_ends_the_rollback() {
    let log: Log = Arc::default();
    let l_a = Arc::clone(&log);
    let outcome = Saga::start(
        "a",
        |()| async { Ok::<_, String>(1u32) },
        move |_| async move {
            note(&l_a, "undo a");
            Ok(())
        },
    )
    .then(
        "b",
        |n| async move { Ok::<_, String>(n + 1) },
        |_| async { Err("stuck".to_string()) },
    )
    .then_irreversible("c", |_| async { Err::<u32, _>("fail".to_string()) })
    .on_compensation_failure(OnCompensationFailure::Stop)
    .run(())
    .await;
    assert_eq!(outcome.compensation_failures.len(), 1);
    assert!(outcome.compensated.is_empty());
    assert!(
        log.lock().expect("test lock").is_empty(),
        "a was left alone after b's compensation failed"
    );
}

#[tokio::test]
async fn a_saga_that_fails_at_the_first_step_has_nothing_to_undo() {
    let outcome = Saga::start(
        "only",
        |()| async { Err::<u32, _>("no".to_string()) },
        |_| async { Ok(()) },
    )
    .run(())
    .await;
    assert_eq!(outcome.failure().map(|f| f.step), Some("only"));
    assert!(
        outcome.completed.is_empty()
            && outcome.compensated.is_empty()
            && outcome.fully_compensated()
    );
}

#[tokio::test]
async fn a_cart_checkout_across_three_services_ends_done_or_undone() {
    #[derive(Default)]
    struct Shop {
        stock: Mutex<u32>,
        money_held: Mutex<u32>,
        shipments: Mutex<u32>,
    }
    async fn checkout(
        shop: Arc<Shop>,
        courier_available: bool,
    ) -> church_saga::Outcome<u32, String> {
        let (s1, s2, s3, s4, s5) = (
            Arc::clone(&shop),
            Arc::clone(&shop),
            Arc::clone(&shop),
            Arc::clone(&shop),
            Arc::clone(&shop),
        );
        let _ = (&s4, &s5);
        Saga::start(
            "reserve",
            move |qty: u32| async move {
                let mut stock = s1.stock.lock().expect("test lock");
                if *stock < qty {
                    return Err("out of stock".to_string());
                }
                *stock -= qty;
                Ok(qty)
            },
            {
                let s = Arc::clone(&s2);
                move |qty| async move {
                    *s.stock.lock().expect("test lock") += qty;
                    Ok(())
                }
            },
        )
        .then(
            "charge",
            {
                let s = Arc::clone(&s3);
                move |qty| async move {
                    *s.money_held.lock().expect("test lock") += qty * 10;
                    Ok(qty)
                }
            },
            {
                let s = Arc::clone(&shop);
                move |qty| async move {
                    *s.money_held.lock().expect("test lock") -= qty * 10;
                    Ok(())
                }
            },
        )
        .then_irreversible("ship", {
            let s = Arc::clone(&shop);
            move |qty| async move {
                if !courier_available {
                    return Err("no courier".to_string());
                }
                *s.shipments.lock().expect("test lock") += 1;
                Ok(qty)
            }
        })
        .run(3)
        .await
    }
    let shop = Arc::new(Shop {
        stock: Mutex::new(10),
        ..Shop::default()
    });
    assert!(checkout(Arc::clone(&shop), true).await.is_success());
    assert_eq!(
        (
            *shop.stock.lock().expect("test lock"),
            *shop.money_held.lock().expect("test lock"),
            *shop.shipments.lock().expect("test lock")
        ),
        (7, 30, 1)
    );
    let failed = checkout(Arc::clone(&shop), false).await;
    assert_eq!(failed.failure().map(|f| f.step), Some("ship"));
    assert!(failed.fully_compensated());
    assert_eq!(
        (
            *shop.stock.lock().expect("test lock"),
            *shop.money_held.lock().expect("test lock"),
            *shop.shipments.lock().expect("test lock")
        ),
        (7, 30, 1),
        "the failed checkout changed nothing"
    );
}

#[test]
fn a_saga_can_be_printed_without_its_steps_types_being_debug() {
    let saga = Saga::start(
        "a",
        |()| async { Ok::<u32, String>(1) },
        |_| async { Ok(()) },
    );
    assert!(format!("{saga:?}").contains("Saga"));
}

#[tokio::test]
async fn failures_are_errors_that_name_the_step_and_carry_the_cause() {
    use std::error::Error;
    let outcome = Saga::start(
        "reserve",
        |()| async { Ok::<_, std::fmt::Error>(1u32) },
        |_| async { Err(std::fmt::Error) },
    )
    .then(
        "charge",
        |_| async { Err::<u32, _>(std::fmt::Error) },
        |_| async { Ok(()) },
    )
    .run(())
    .await;
    let failure = outcome.failure().expect("the second step failed");
    assert_eq!(
        failure.to_string(),
        format!("saga step \"charge\" failed: {}", std::fmt::Error)
    );
    assert!(failure.source().is_some());
    let undo = &outcome.compensation_failures[0];
    assert_eq!(
        undo.to_string(),
        format!(
            "the compensation of saga step \"reserve\" failed: {}",
            std::fmt::Error
        )
    );
    assert!(undo.source().is_some());
    assert!(!outcome.fully_compensated());
}

#[tokio::test(start_paused = true)]
async fn several_sagas_run_at_the_same_time_and_one_failing_leaves_the_others_alone() {
    use church_saga::run_all;
    use std::time::Duration;
    let log: Log = Arc::default();
    // each saga: a step that takes 100 ms, then one that fails for odd inputs
    let saga = |log: &Log| {
        let (l1, l2) = (Arc::clone(log), Arc::clone(log));
        Saga::start(
            "reserve",
            |n: u32| async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Ok::<u32, String>(n)
            },
            move |n: u32| {
                let l = Arc::clone(&l1);
                async move {
                    note(&l, format!("release {n}"));
                    Ok(())
                }
            },
        )
        .then_irreversible("charge", move |n: u32| {
            let l = Arc::clone(&l2);
            async move {
                if n % 2 == 1 {
                    return Err(format!("card {n} declined"));
                }
                note(&l, format!("charged {n}"));
                Ok(n * 10)
            }
        })
    };
    let start = tokio::time::Instant::now();
    let outcomes = run_all((0..6u32).map(|n| (saga(&log), n))).await;
    assert_eq!(
        start.elapsed(),
        Duration::from_millis(100),
        "together, not one after the other"
    );
    let results: Vec<Option<u32>> = outcomes
        .iter()
        .map(|o| o.result.as_ref().ok().copied())
        .collect();
    assert_eq!(
        results,
        [Some(0), None, Some(20), None, Some(40), None],
        "in the order given"
    );
    assert!(
        outcomes
            .iter()
            .all(|o| o.is_success() || o.fully_compensated())
    );
    let mut seen = log.lock().unwrap().clone();
    seen.sort();
    assert_eq!(
        seen,
        [
            "charged 0",
            "charged 2",
            "charged 4",
            "release 1",
            "release 3",
            "release 5"
        ]
    );
    // none at all is none at all
    let none: Vec<church_saga::Outcome<u32, String>> =
        run_all(Vec::<(Saga<'_, u32, u32, String>, u32)>::new()).await;
    assert!(none.is_empty());
}

#[tokio::test]
async fn a_plan_lists_the_steps_without_running_anything() {
    let log: Log = Arc::default();
    let (l1, l2, l3) = (Arc::clone(&log), Arc::clone(&log), Arc::clone(&log));
    let saga = Saga::start(
        "create",
        move |n: u32| async move {
            note(&l1, "create ran");
            Ok::<_, String>(n)
        },
        |_| async { Ok(()) },
    )
    .describe("create container 101")
    .then(
        "start",
        move |n| async move {
            note(&l2, "start ran");
            Ok(n)
        },
        |_| async { Ok(()) },
    )
    .then_irreversible("notify", move |n| async move {
        note(&l3, "notify ran");
        Ok(n)
    })
    .describe("tell the owner");
    let plan = saga.plan();
    assert_eq!(
        plan,
        [
            PlannedStep {
                name: "create",
                description: "create container 101".into(),
                reversible: true,
            },
            PlannedStep {
                name: "start",
                description: String::new(),
                reversible: true,
            },
            PlannedStep {
                name: "notify",
                description: "tell the owner".into(),
                reversible: false,
            },
        ]
    );
    assert!(
        log.lock().expect("test lock").is_empty(),
        "a plan runs nothing"
    );
    // planning twice gives the same, and the saga still runs after being planned: the plan is what it then did
    assert_eq!(saga.plan(), plan);
    let outcome = saga.run(1).await;
    let ran: Vec<_> = plan.iter().map(|p| p.name).collect();
    assert_eq!(outcome.completed, ran);
    assert_eq!(log.lock().expect("test lock").len(), 3);
}

#[tokio::test]
async fn describing_twice_keeps_the_last_words() {
    let saga = Saga::start(
        "only",
        |n: u32| async move { Ok::<_, String>(n) },
        |_| async { Ok(()) },
    )
    .describe("first")
    .describe("second");
    assert_eq!(saga.plan()[0].description, "second");
}
