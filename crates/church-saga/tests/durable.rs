//! Durable sagas: a saga cut off at any point is finished by the next life without redoing what was done, and what was half undone is undone to the end.

#![cfg(feature = "std")]

use church_saga::{
    DurableError, DurableSaga, FileSagaLog, LogEvent, MemoryLog, OnCompensationFailure, Persist,
    RecoveryStatus, ResumeError, SagaLog,
};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

type Calls = Arc<Mutex<Vec<String>>>;

fn note(calls: &Calls, what: &str) {
    calls.lock().expect("a log").push(what.to_string());
}

/// A three-step saga: reserve (n -> n + 1), charge (-> n * 10), ship (-> a text). `fail_at` makes a step fail; `crash_at` makes the run stop dead after that step
/// has done its work (before its output is written) by returning a future that never ends.
struct Plan {
    fail_at: Option<&'static str>,
    calls: Calls,
}

fn saga<'a>(
    run: &str,
    log: Arc<dyn SagaLog>,
    plan: &'a Plan,
) -> DurableSaga<'a, u32, String, String> {
    let step = move |name: &'static str, ok: bool| {
        let calls = Arc::clone(&plan.calls);
        move || {
            note(&calls, name);
            ok
        }
    };
    let (r, c, s) = (
        step("reserve", true),
        step("charge", plan.fail_at != Some("charge")),
        step("ship", plan.fail_at != Some("ship")),
    );
    let undo = |plan: &'a Plan, name: &'static str| {
        let calls = Arc::clone(&plan.calls);
        move |_: u32| {
            let calls = Arc::clone(&calls);
            async move {
                note(&calls, &format!("undo {name}"));
                Ok::<(), String>(())
            }
        }
    };
    let undo_text = |plan: &'a Plan, name: &'static str| {
        let calls = Arc::clone(&plan.calls);
        move |_: String| {
            let calls = Arc::clone(&calls);
            async move {
                note(&calls, &format!("undo {name}"));
                Ok::<(), String>(())
            }
        }
    };
    DurableSaga::start(
        run,
        log,
        "reserve",
        move |n: u32| async move {
            r();
            Ok::<_, String>(n + 1)
        },
        undo(plan, "reserve"),
    )
    .expect("a readable log")
    .then(
        "charge",
        move |n| async move {
            if c() {
                Ok(n * 10)
            } else {
                Err("card declined".to_string())
            }
        },
        undo(plan, "charge"),
    )
    .then(
        "ship",
        move |n| async move {
            if s() {
                Ok(format!("shipped {n}"))
            } else {
                Err("no stock".to_string())
            }
        },
        undo_text(plan, "ship"),
    )
}

fn plan(fail_at: Option<&'static str>) -> Plan {
    Plan {
        fail_at,
        calls: Arc::default(),
    }
}

fn seen(p: &Plan) -> Vec<String> {
    p.calls.lock().expect("a log").clone()
}

#[tokio::test]
async fn a_run_to_the_end_is_written_and_a_second_run_of_it_does_nothing_and_gives_the_same_result()
{
    let log: Arc<dyn SagaLog> = Arc::new(MemoryLog::new());
    let first = plan(None);
    let outcome = saga("order-1", Arc::clone(&log), &first)
        .run(1)
        .await
        .expect("runs");
    assert_eq!(outcome.result, Ok("shipped 20".to_string()));
    assert_eq!(seen(&first), ["reserve", "charge", "ship"]);
    let again = plan(None);
    let outcome = saga("order-1", Arc::clone(&log), &again)
        .run(1)
        .await
        .expect("runs");
    assert_eq!(outcome.result, Ok("shipped 20".to_string()));
    assert!(seen(&again).is_empty(), "nothing ran the second time");
    // another run is another run
    let other = plan(None);
    saga("order-2", log, &other).run(5).await.expect("runs");
    assert_eq!(seen(&other).len(), 3);
}

/// A log that stops accepting writes after `n` events: the process died there.
struct DiesAfter {
    inner: MemoryLog,
    left: AtomicU32,
}

impl SagaLog for DiesAfter {
    fn append(&self, run: &str, event: &LogEvent) -> Result<(), String> {
        if self.left.load(Ordering::SeqCst) == 0 {
            return Err("the process died".to_string());
        }
        self.left.fetch_sub(1, Ordering::SeqCst);
        self.inner.append(run, event)
    }
    fn read(&self, run: &str) -> Result<Vec<LogEvent>, String> {
        self.inner.read(run)
    }
}

#[tokio::test]
async fn a_saga_cut_off_at_every_point_is_finished_by_the_next_life_without_redoing_what_is_in_the_log()
 {
    // a failing step and a good run, each cut off after 0, 1, 2, ... events
    for fail_at in [None, Some("ship"), Some("charge")] {
        for dies_after in 0..8u32 {
            let memory = Arc::new(MemoryLog::new());
            let dying: Arc<dyn SagaLog> = Arc::new(DiesAfter {
                inner: MemoryLog::new(),
                left: AtomicU32::new(dies_after),
            });
            // life one: the log dies after some events (the saga then compensates what it can and stops)
            let one = plan(fail_at);
            let _ = saga("r", Arc::clone(&dying), &one).run(1).await;
            // what life one managed to write is what life two finds
            let written = dying.read("r").expect("read");
            for e in &written {
                memory.append("r", e).expect("copied");
            }
            let before: Vec<String> = written
                .iter()
                .filter_map(|e| match e {
                    LogEvent::Done { step, .. } => Some(step.clone()),
                    _ => None,
                })
                .collect();
            // life two, with a log that works
            let two = plan(fail_at);
            let log: Arc<dyn SagaLog> = memory;
            let outcome = saga("r", Arc::clone(&log), &two)
                .run(1)
                .await
                .expect("resumes");
            let ran = seen(&two);
            // a step in the log was not run again; one that was not, was
            for step in ["reserve", "charge", "ship"] {
                let did_before = before.iter().any(|s| s == step);
                let did_now = ran.iter().any(|s| s == step);
                if did_before {
                    assert!(
                        !did_now,
                        "{step} was done before the crash (fail {fail_at:?}, died after {dies_after}) and ran again: {ran:?}"
                    );
                }
            }
            match fail_at {
                None => assert_eq!(
                    outcome.result,
                    Ok("shipped 20".to_string()),
                    "died after {dies_after}"
                ),
                Some(step) => {
                    let failure = outcome.failure().expect("it fails");
                    assert_eq!(failure.step, step);
                    assert!(
                        outcome.fully_compensated(),
                        "died after {dies_after}: {outcome:?}"
                    );
                }
            }
            // and a third life finds it all done: nothing runs, nothing is undone twice
            let three = plan(fail_at);
            let _ = saga("r", log, &three).run(1).await.expect("resumes");
            assert!(
                seen(&three).is_empty(),
                "a finished run runs nothing: {:?}",
                seen(&three)
            );
        }
    }
}

#[tokio::test]
async fn a_step_that_failed_is_not_tried_again_and_the_undoing_goes_on_where_it_stopped() {
    let log: Arc<dyn SagaLog> = Arc::new(MemoryLog::new());
    let first = plan(Some("ship"));
    let outcome = saga("o", Arc::clone(&log), &first)
        .run(1)
        .await
        .expect("runs");
    assert_eq!(outcome.failure().expect("fails").step, "ship");
    assert_eq!(outcome.compensated, ["charge", "reserve"]);
    assert_eq!(
        seen(&first),
        ["reserve", "charge", "ship", "undo charge", "undo reserve"]
    );
    // a new life, where "ship" would work: it is not tried, because it failed
    let second = plan(None);
    let outcome = saga("o", Arc::clone(&log), &second)
        .run(1)
        .await
        .expect("resumes");
    let failure = outcome.failure().expect("still failed");
    assert_eq!(failure.step, "ship");
    assert_eq!(
        failure.error,
        DurableError::Recorded("no stock".to_string())
    );
    assert!(
        seen(&second).is_empty(),
        "no step and no compensation ran again: {:?}",
        seen(&second)
    );
    assert!(outcome.compensated.len() == 2);
}

#[tokio::test]
async fn a_compensation_that_was_written_is_not_run_again_and_the_ones_not_written_are() {
    let log = Arc::new(MemoryLog::new());
    // the history of a run that failed at ship and had undone charge but not yet reserve
    for e in [
        LogEvent::Done {
            step: "reserve".into(),
            output: 2u32.to_bytes(),
        },
        LogEvent::Done {
            step: "charge".into(),
            output: 20u32.to_bytes(),
        },
        LogEvent::Failed {
            step: "ship".into(),
            message: "no stock".into(),
        },
        LogEvent::Compensated {
            step: "charge".into(),
        },
    ] {
        log.append("o", &e).expect("written");
    }
    let p = plan(None);
    let outcome = saga("o", log, &p).run(1).await.expect("resumes");
    assert_eq!(
        seen(&p),
        ["undo reserve"],
        "only the compensation that was left"
    );
    assert_eq!(outcome.failure().expect("failed").step, "ship");
}

#[tokio::test]
async fn a_log_of_another_saga_is_refused_and_nothing_runs() {
    let log = Arc::new(MemoryLog::new());
    log.append(
        "o",
        &LogEvent::Done {
            step: "pack".into(),
            output: vec![],
        },
    )
    .expect("written");
    let p = plan(None);
    let err = saga("o", log, &p).run(1).await.expect_err("a mismatch");
    assert!(
        matches!(&err, ResumeError::Mismatch { saga, log } if saga == &["reserve", "charge", "ship"] && log == &["pack"])
    );
    assert!(err.to_string().contains("pack"));
    assert!(seen(&p).is_empty());
    // the right steps in the wrong order, and more steps than the saga has
    let log = Arc::new(MemoryLog::new());
    for step in ["charge", "reserve"] {
        log.append(
            "o",
            &LogEvent::Done {
                step: step.into(),
                output: 1u32.to_bytes(),
            },
        )
        .expect("written");
    }
    assert!(saga("o", log, &plan(None)).run(1).await.is_err());
    let log = Arc::new(MemoryLog::new());
    for step in ["reserve", "charge", "ship", "extra"] {
        log.append(
            "o",
            &LogEvent::Done {
                step: step.into(),
                output: vec![],
            },
        )
        .expect("written");
    }
    assert!(saga("o", log, &plan(None)).run(1).await.is_err());
}

#[tokio::test]
async fn an_output_that_does_not_decode_is_corrupt_and_fails_the_saga_instead_of_guessing() {
    let log = Arc::new(MemoryLog::new());
    log.append(
        "o",
        &LogEvent::Done {
            step: "reserve".into(),
            output: vec![1, 2, 3],
        },
    )
    .expect("written");
    let p = plan(None);
    let outcome = saga("o", log, &p).run(1).await.expect("runs");
    assert_eq!(
        outcome.failure().expect("fails").error,
        DurableError::Corrupt
    );
    assert!(seen(&p).is_empty(), "nothing was run on a guess");
}

#[tokio::test]
async fn an_unconfirmed_done_write_stops_without_claiming_the_action_was_undone() {
    struct Full;
    impl SagaLog for Full {
        fn append(&self, _: &str, _: &LogEvent) -> Result<(), String> {
            Err("disk full".to_string())
        }
        fn read(&self, _: &str) -> Result<Vec<LogEvent>, String> {
            Ok(Vec::new())
        }
    }
    let p = plan(None);
    let outcome = saga("o", Arc::new(Full), &p).run(1).await.expect("runs");
    let failure = outcome.failure().expect("fails");
    assert_eq!(
        (failure.step, &failure.error),
        ("reserve", &DurableError::Log("disk full".into()))
    );
    assert_eq!(failure.error.to_string(), "the saga log failed: disk full");
    assert_eq!(seen(&p), ["reserve"]);
    assert_eq!(outcome.completed, ["reserve"]);
    assert!(outcome.compensated.is_empty());
    assert!(!outcome.fully_compensated());
    // a log that cannot be read is an error at the start
    struct Unreadable;
    impl SagaLog for Unreadable {
        fn append(&self, _: &str, _: &LogEvent) -> Result<(), String> {
            Ok(())
        }
        fn read(&self, _: &str) -> Result<Vec<LogEvent>, String> {
            Err("no such device".to_string())
        }
    }
    let r = DurableSaga::<u32, u32, String>::start(
        "o",
        Arc::new(Unreadable),
        "a",
        |n| async move { Ok(n) },
        |_| async { Ok(()) },
    );
    assert_eq!(
        r.expect_err("unreadable"),
        ResumeError::Log("no such device".into())
    );
}

#[tokio::test]
async fn replay_rejects_failed_step_drift_and_invalid_event_sequences_before_running_any_effect() {
    let done = || LogEvent::Done {
        step: "reserve".into(),
        output: 2u32.to_bytes(),
    };
    let failed = |step: &str| LogEvent::Failed {
        step: step.into(),
        message: "declined".into(),
    };
    let undone = |step: &str| LogEvent::Compensated { step: step.into() };
    for history in [
        vec![done(), failed("old_charge"), undone("reserve")],
        vec![done(), failed("ship")],
        vec![done(), undone("reserve")],
        vec![done(), failed("charge"), undone("ship")],
        vec![
            done(),
            failed("charge"),
            undone("reserve"),
            undone("reserve"),
        ],
        vec![failed("reserve"), done()],
        vec![done(), failed("charge"), failed("charge")],
    ] {
        let log = Arc::new(MemoryLog::new());
        for event in &history {
            log.append("o", event).expect("written");
        }
        let p = plan(None);
        assert!(
            matches!(
                saga("o", log, &p).run(1).await,
                Err(ResumeError::Mismatch { .. })
            ),
            "{history:?}"
        );
        assert!(seen(&p).is_empty());
    }
}

#[tokio::test]
async fn replay_accepts_compensations_recorded_out_of_order_after_a_retry() {
    let log = Arc::new(MemoryLog::new());
    for event in [
        LogEvent::Done {
            step: "reserve".into(),
            output: 2u32.to_bytes(),
        },
        LogEvent::Done {
            step: "charge".into(),
            output: 20u32.to_bytes(),
        },
        LogEvent::Failed {
            step: "ship".into(),
            message: "no stock".into(),
        },
        // Charge failed to compensate on the first attempt and was recorded on a later retry.
        LogEvent::Compensated {
            step: "reserve".into(),
        },
        LogEvent::Compensated {
            step: "charge".into(),
        },
    ] {
        log.append("o", &event).expect("written");
    }
    let p = plan(None);
    let outcome = saga("o", log, &p).run(1).await.expect("valid history");
    assert!(outcome.fully_compensated());
    assert!(seen(&p).is_empty());
}

#[tokio::test]
async fn duplicate_step_names_are_rejected_even_for_a_new_run() {
    let saga = DurableSaga::start(
        "o",
        Arc::new(MemoryLog::new()),
        "same",
        |_: u32| async { panic!("must not run") },
        |_: u32| async { Ok(()) },
    )
    .expect("read log")
    .then(
        "same",
        |n| async move { Ok::<_, String>(n) },
        |_| async { Ok(()) },
    );
    assert!(matches!(
        saga.run(1).await,
        Err(ResumeError::Mismatch { .. })
    ));
}

#[tokio::test]
async fn an_uncertain_forward_write_does_not_undo_predecessors_and_resume_uses_the_log() {
    struct Interrupted {
        inner: MemoryLog,
        keep_record: bool,
        lose_confirmation: std::sync::atomic::AtomicBool,
    }

    impl SagaLog for Interrupted {
        fn read(&self, run: &str) -> Result<Vec<LogEvent>, String> {
            self.inner.read(run)
        }

        fn append(&self, run: &str, event: &LogEvent) -> Result<(), String> {
            if matches!(event, LogEvent::Done { step, .. } | LogEvent::Failed { step, .. } if step == "charge")
                && self.lose_confirmation.swap(false, Ordering::Relaxed)
            {
                if self.keep_record {
                    self.inner.append(run, event)?;
                }
                return Err("write outcome unknown".into());
            }
            self.inner.append(run, event)
        }
    }

    for keep_record in [false, true] {
        for fail_at in [None, Some("charge")] {
            let log: Arc<dyn SagaLog> = Arc::new(Interrupted {
                inner: MemoryLog::new(),
                keep_record,
                lose_confirmation: true.into(),
            });
            let first = plan(fail_at);
            let outcome = saga("o", log.clone(), &first).run(1).await.expect("runs");
            assert!(matches!(
                outcome.failure().expect("log error").error,
                DurableError::Log(_)
            ));
            assert_eq!(seen(&first), ["reserve", "charge"]);
            assert!(outcome.compensated.is_empty());
            assert!(!outcome.fully_compensated());

            let next = plan(fail_at);
            let resumed = saga("o", log, &next).run(1).await.expect("resumes");
            assert_eq!(resumed.is_success(), fail_at.is_none());
            let terminal = if fail_at.is_none() {
                "ship"
            } else {
                "undo reserve"
            };
            let calls = seen(&next);
            if keep_record {
                assert_eq!(calls, [terminal]);
            } else {
                assert_eq!(calls, ["charge", terminal]);
            }
        }
    }
}

#[test]
fn what_persists_reads_back_the_same_and_refuses_what_is_not_its_own() {
    assert_eq!(<()>::from_bytes(&().to_bytes()), Some(()));
    assert_eq!(<()>::from_bytes(&[1]), None);
    assert_eq!(
        String::from_bytes(&"héllo".to_string().to_bytes()),
        Some("héllo".to_string())
    );
    assert_eq!(String::from_bytes(&[0xFF, 0xFE]), None);
    assert_eq!(Vec::<u8>::from_bytes(&[1, 2]), Some(vec![1, 2]));
    assert_eq!(
        (
            bool::from_bytes(&[0]),
            bool::from_bytes(&[1]),
            bool::from_bytes(&[2])
        ),
        (Some(false), Some(true), None)
    );
    assert_eq!(u64::from_bytes(&u64::MAX.to_bytes()), Some(u64::MAX));
    assert_eq!(i32::from_bytes(&(-5i32).to_bytes()), Some(-5));
    assert_eq!(u32::from_bytes(&[1, 2, 3]), None, "the wrong length");
    for n in [0u8, 255] {
        assert_eq!(u8::from_bytes(&n.to_bytes()), Some(n));
    }
    assert_eq!(
        (
            u16::from_bytes(&7u16.to_bytes()),
            i64::from_bytes(&(-9i64).to_bytes())
        ),
        (Some(7), Some(-9))
    );
}

struct TempFile(std::path::PathBuf);

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn temp(name: &str) -> TempFile {
    let path = std::env::temp_dir().join(format!("church-saga-{}-{name}.log", std::process::id()));
    let _ = std::fs::remove_file(&path);
    TempFile(path)
}

#[tokio::test]
async fn a_file_log_keeps_several_runs_across_a_reopening_and_a_saga_resumes_from_it() {
    let file = temp("resume");
    {
        let log: Arc<dyn SagaLog> = Arc::new(FileSagaLog::open(&file.0, true).expect("opened"));
        let p = plan(None);
        saga("a", Arc::clone(&log), &p).run(1).await.expect("runs");
        let p = plan(Some("charge"));
        saga("b", log, &p).run(1).await.expect("runs");
    }
    // a new life: the file is read back
    let log: Arc<dyn SagaLog> = Arc::new(FileSagaLog::open(&file.0, false).expect("opened"));
    let p = plan(None);
    let outcome = saga("a", Arc::clone(&log), &p)
        .run(9)
        .await
        .expect("resumes");
    assert_eq!(
        outcome.result,
        Ok("shipped 20".to_string()),
        "the input of the new life is not used"
    );
    assert!(seen(&p).is_empty());
    let p = plan(None);
    let outcome = saga("b", log, &p).run(1).await.expect("resumes");
    assert_eq!(outcome.failure().expect("failed").step, "charge");
    assert!(seen(&p).is_empty());
}

#[test]
fn a_file_log_ignores_a_torn_end_and_stops_at_damage_and_refuses_what_cannot_be_written() {
    let file = temp("damage");
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    log.append(
        "r",
        &LogEvent::Done {
            step: "a".into(),
            output: vec![1],
        },
    )
    .expect("written");
    log.append("r", &LogEvent::Compensated { step: "a".into() })
        .expect("written");
    log.append(
        "r",
        &LogEvent::Failed {
            step: "b".into(),
            message: "why".into(),
        },
    )
    .expect("written");
    drop(log);
    let whole = std::fs::read(&file.0).expect("read");
    assert!(
        !FileSagaLog::open(&file.0, false)
            .expect("clean reopen")
            .has_unreadable_tail()
    );
    // a torn end
    let mut torn = whole.clone();
    torn.extend_from_slice(&[40, 0, 0, 0, 1, 2]);
    std::fs::write(&file.0, &torn).expect("written");
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    assert!(log.has_unreadable_tail());
    assert_eq!(std::fs::read(&file.0).expect("repaired log"), whole);
    assert_eq!(log.read("r").expect("read").len(), 3);
    assert!(log.read("someone else").expect("read").is_empty());
    drop(log);
    // damage in the middle: reading stops there
    let mut damaged = whole.clone();
    let middle = whole.len() / 2;
    damaged[middle] ^= 0xFF;
    std::fs::write(&file.0, &damaged).expect("written");
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    assert!(log.read("r").expect("read").len() < 3);
    // a name that does not fit the record
    let long = "x".repeat(70_000);
    assert!(
        log.append(&long, &LogEvent::Compensated { step: "a".into() })
            .is_err()
    );
    assert!(
        log.append("r", &LogEvent::Compensated { step: long })
            .is_err()
    );
}

#[tokio::test]
async fn the_plan_of_a_durable_saga_is_the_plan_of_its_steps() {
    let p = plan(None);
    let s = saga("o", Arc::new(MemoryLog::new()), &p).describe("tell the owner");
    let names: Vec<_> = s.plan().iter().map(|p| p.name).collect();
    assert_eq!(names, ["reserve", "charge", "ship"]);
    assert_eq!(s.plan()[2].description, "tell the owner");
    assert!(format!("{s:?}").contains("DurableSaga"));
    assert!(seen(&p).is_empty());
}

#[test]
fn the_bytes_of_a_value_are_what_the_log_format_says_not_just_something_that_reads_back() {
    assert_eq!(().to_bytes(), Vec::<u8>::new());
    assert_eq!(vec![1u8, 2, 3].to_bytes(), [1, 2, 3]);
    assert_eq!(true.to_bytes(), [1]);
    assert_eq!(false.to_bytes(), [0]);
    assert_eq!("ab".to_string().to_bytes(), b"ab");
    assert_eq!(0x0102_0304u32.to_bytes(), [4, 3, 2, 1], "little endian");
    assert_eq!(Vec::<u8>::from_bytes(&vec![9u8].to_bytes()), Some(vec![9]));
}

#[test]
fn compaction_reclaims_space_without_forgetting_any_run_and_appends_after_reopen() {
    let file = temp("compaction");
    let log = FileSagaLog::open(&file.0, true).expect("open");
    let done = LogEvent::Done {
        step: "reserve".into(),
        output: vec![7; 64 * 1024],
    };
    let failed = LogEvent::Failed {
        step: "charge".into(),
        message: "refused".into(),
    };
    log.append("finished", &done).expect("finished run");
    log.append("failed", &done).expect("other run");
    log.append("failed", &failed).expect("failed step");
    let before = std::fs::metadata(&file.0).expect("size").len();
    assert!(log.compact().expect("compact") > before / 2);
    assert_eq!(
        log.read("finished").expect("finished"),
        std::slice::from_ref(&done)
    );
    assert_eq!(log.compact().expect("already compacted"), 0);
    drop(log);
    let log = FileSagaLog::open(&file.0, true).expect("reopen compacted log");
    assert_eq!(
        log.read("failed").expect("failure history"),
        [done.clone(), failed]
    );
    log.append("new", &done).expect("append after compaction");
    assert_eq!(log.read("new").expect("new event"), [done]);
}

#[test]
fn recovery_status_lists_pending_compensations_without_running_any_effects() {
    use church_saga::RecoveryStatus;
    let log = Arc::new(MemoryLog::new());
    let p = plan(None);
    assert_eq!(
        saga("run", log.clone(), &p).recovery_status().expect("new"),
        RecoveryStatus::NotRecorded
    );
    log.append(
        "run",
        &LogEvent::Done {
            step: "reserve".into(),
            output: 2u32.to_bytes(),
        },
    )
    .expect("recorded");
    assert_eq!(
        saga("run", log.clone(), &p)
            .recovery_status()
            .expect("forward"),
        RecoveryStatus::Forward { next: "charge" }
    );
    log.append(
        "run",
        &LogEvent::Failed {
            step: "charge".into(),
            message: "declined".into(),
        },
    )
    .expect("recorded");
    assert_eq!(
        saga("run", log, &p).recovery_status().expect("rollback"),
        RecoveryStatus::Failed {
            step: "charge",
            pending: vec!["reserve"]
        }
    );
    assert!(seen(&p).is_empty());
}

#[test]
fn compaction_refuses_a_damaged_record_without_replacing_the_log() {
    let file = temp("compaction-damage");
    let log = FileSagaLog::open(&file.0, true).expect("open");
    let event = LogEvent::Done {
        step: "reserve".into(),
        output: vec![7; 8192],
    };
    log.append("finished", &event).expect("first record");
    log.append("other", &event).expect("second record");
    let mut on_disk = std::fs::read(&file.0).expect("read fixture");
    *on_disk.last_mut().expect("checksum") ^= 1;
    std::fs::write(&file.0, &on_disk).expect("simulate bit rot after opening");
    assert!(log.compact().is_err());
    assert_eq!(std::fs::read(&file.0).expect("original retained"), on_disk);
    assert_eq!(
        log.read("finished").expect("intact earlier record"),
        [event]
    );
}

/// The checksum is part of the file format: a log written by an earlier version must still be read.
#[test]
fn a_log_written_by_an_earlier_version_is_still_read() {
    // one `Done { step: "a", output: [1] }` for run "r", as the format has always been written: length, kind, run, step, output, FNV-1a
    let body: Vec<u8> = [&[1u8][..], &[1, 0], b"r", &[1, 0], b"a", &[1]].concat();
    let sum = body.iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
    });
    let mut record = u32::try_from(body.len())
        .expect("small")
        .to_le_bytes()
        .to_vec();
    record.extend_from_slice(&body);
    record.extend_from_slice(&sum.to_le_bytes());
    let file = temp("format");
    std::fs::write(&file.0, &record).expect("written");
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    assert_eq!(
        log.read("r").expect("read"),
        [LogEvent::Done {
            step: "a".into(),
            output: vec![1]
        }]
    );
    let added = LogEvent::Done {
        step: "c".into(),
        output: vec![3],
    };
    log.append("other", &added).expect("another run");
    log.append("r", &added).expect("appended to legacy log");
    assert_eq!(log.read("r").unwrap().len(), 2);
    drop(log);
    let mixed = std::fs::read(&file.0).unwrap();
    assert_eq!(mixed[record.len() + 4], 0x81, "new records mark CRC32C");
    let reopened = FileSagaLog::open(&file.0, false).expect("mixed checksums are supported");
    assert_eq!(
        reopened.read("other").unwrap(),
        std::slice::from_ref(&added)
    );
    assert_eq!(reopened.read("r").unwrap().last(), Some(&added));
    drop(reopened);
    // and the sum is the FNV-1a the format names: of "a", it is a known constant
    let fnv_a = b"a".iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
    });
    assert_eq!(fnv_a, 0xE40C_292C);
    // a record with the checksum of another record is not read
    let mut wrong = record.clone();
    let n = wrong.len();
    wrong[n - 1] ^= 1;
    std::fs::write(&file.0, &wrong).expect("written");
    assert!(
        FileSagaLog::open(&file.0, false)
            .expect("opened")
            .read("r")
            .expect("read")
            .is_empty()
    );
    // and the checksum is sensitive to the order and the bytes: other bytes, another sum
    let other: Vec<u8> = [&[1u8][..], &[1, 0], b"r", &[1, 0], b"b", &[1]].concat();
    let other_sum = other.iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
    });
    assert_ne!(sum, other_sum);
}

fn damaged_files(file: &TempFile) -> Vec<std::path::PathBuf> {
    let name = file
        .0
        .file_name()
        .expect("a name")
        .to_string_lossy()
        .into_owned();
    std::fs::read_dir(file.0.parent().expect("a directory"))
        .expect("a directory")
        .map(|e| e.expect("an entry").path())
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with(&format!("{name}.damaged-")))
        })
        .collect()
}

#[test]
fn opening_a_file_log_cuts_a_torn_end_so_that_what_is_written_next_is_read_back() {
    let file = temp("tear-cut");
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    log.append(
        "r",
        &LogEvent::Done {
            step: "a".into(),
            output: vec![1],
        },
    )
    .expect("written");
    drop(log);
    let whole = std::fs::read(&file.0).expect("read");
    let mut torn = whole.clone();
    torn.extend_from_slice(&[40, 0, 0, 0, 1, 2]);
    std::fs::write(&file.0, &torn).expect("written");

    let log = FileSagaLog::open(&file.0, false).expect("opened");
    assert_eq!(
        std::fs::read(&file.0).expect("read"),
        whole,
        "cut back to the last whole record"
    );
    assert!(
        damaged_files(&file).is_empty(),
        "a crash's torn end is not damage: nothing to keep"
    );
    // behind the cut, a new record is readable; behind the torn bytes it would not have been
    log.append("r", &LogEvent::Compensated { step: "a".into() })
        .expect("written");
    drop(log);
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    assert_eq!(log.read("r").expect("read").len(), 2);
}

#[test]
fn opening_a_file_log_with_damage_in_the_middle_keeps_the_cut_bytes_aside() {
    let file = temp("damage-aside");
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    for step in ["a", "b", "c"] {
        log.append(
            "r",
            &LogEvent::Done {
                step: step.into(),
                output: vec![1],
            },
        )
        .expect("written");
    }
    drop(log);
    let mut bytes = std::fs::read(&file.0).expect("read");
    let one = bytes.len() / 3;
    bytes[one + 6] ^= 0xFF; // inside the second record
    std::fs::write(&file.0, &bytes).expect("written");

    let log = FileSagaLog::open(&file.0, false).expect("opened");
    assert_eq!(
        log.read("r").expect("read").len(),
        1,
        "reading stops at the damage"
    );
    assert_eq!(
        std::fs::metadata(&file.0).expect("meta").len() as usize,
        one
    );
    let kept = damaged_files(&file);
    assert_eq!(kept.len(), 1);
    assert_eq!(
        std::fs::read(&kept[0]).expect("read"),
        bytes[one..],
        "what was cut is kept, byte for byte"
    );
    for k in kept {
        let _ = std::fs::remove_file(k);
    }
}

#[test]
fn opening_a_missing_file_and_a_whole_one_cuts_nothing() {
    let file = temp("whole");
    let log = FileSagaLog::open(&file.0, false).expect("a new file");
    log.append("r", &LogEvent::Compensated { step: "a".into() })
        .expect("written");
    drop(log);
    let before = std::fs::read(&file.0).expect("read");
    drop(FileSagaLog::open(&file.0, false).expect("opened"));
    assert_eq!(std::fs::read(&file.0).expect("read"), before);
    assert!(damaged_files(&file).is_empty());
}

#[test]
fn a_torn_end_a_few_records_long_is_a_crashs_and_a_length_run_wild_in_the_middle_is_damage() {
    let file = temp("heuristic");
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    for i in 0..40u8 {
        log.append(
            "r",
            &LogEvent::Done {
                step: format!("s{i}"),
                output: vec![i; 100],
            },
        )
        .expect("written");
    }
    drop(log);
    let whole = std::fs::read(&file.0).expect("read");

    // a record of 400 bytes of which 300 were written: far longer than the others' average, still one record's worth: a crash
    let mut torn = whole.clone();
    torn.extend_from_slice(&400u32.to_le_bytes());
    torn.extend_from_slice(&[1; 296]);
    std::fs::write(&file.0, &torn).expect("written");
    drop(FileSagaLog::open(&file.0, false).expect("opened"));
    assert!(
        damaged_files(&file).is_empty(),
        "a tear of one record's size is not damage"
    );
    assert_eq!(std::fs::read(&file.0).expect("read"), whole);

    // the length of the 5th record becomes huge: it "runs past the end" as a torn one does, but 35 records follow it: damage, and they are kept
    let mut wild = whole;
    let mut at = 0;
    for _ in 0..5 {
        at += 8 + u32::from_le_bytes(wild[at..at + 4].try_into().expect("four")) as usize;
    }
    wild[at..at + 4].copy_from_slice(&0x00FF_FFFFu32.to_le_bytes());
    std::fs::write(&file.0, &wild).expect("written");
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    assert_eq!(log.read("r").expect("read").len(), 5);
    let kept = damaged_files(&file);
    assert_eq!(
        kept.len(),
        1,
        "the records behind the damage are kept aside"
    );
    assert_eq!(std::fs::read(&kept[0]).expect("read"), wild[at..]);
    for k in kept {
        let _ = std::fs::remove_file(k);
    }
}

#[tokio::test]
async fn a_durable_rollback_told_to_stop_ends_at_the_failed_compensation_and_the_next_run_goes_on_from_it()
 {
    let log: Arc<dyn SagaLog> = Arc::new(MemoryLog::new());
    let calls: Calls = Arc::default();
    let stuck = Arc::new(AtomicU32::new(1));
    let build = || {
        let (undo_a, undo_b, stuck) = (Arc::clone(&calls), Arc::clone(&calls), Arc::clone(&stuck));
        DurableSaga::start(
            "stop",
            Arc::clone(&log),
            "a",
            |n: u32| async move { Ok::<_, String>(n + 1) },
            move |_: u32| {
                let calls = Arc::clone(&undo_a);
                async move {
                    note(&calls, "undo a");
                    Ok(())
                }
            },
        )
        .expect("a readable log")
        .then(
            "b",
            |n| async move { Ok(n * 2) },
            move |_: u32| {
                let (calls, stuck) = (Arc::clone(&undo_b), Arc::clone(&stuck));
                async move {
                    note(&calls, "undo b");
                    // fails the first time it is asked, and never again
                    if stuck.swap(0, Ordering::SeqCst) == 1 {
                        Err("stuck".to_string())
                    } else {
                        Ok(())
                    }
                }
            },
        )
        .then(
            "c",
            |_| async move { Err::<u32, _>("no".to_string()) },
            |_: u32| async { Ok(()) },
        )
        .on_compensation_failure(OnCompensationFailure::Stop)
    };
    let first = build().run(1).await.expect("runs");
    assert_eq!(first.failure().expect("failed").step, "c");
    assert_eq!(first.compensation_failures.len(), 1);
    assert!(first.compensated.is_empty());
    assert_eq!(
        *calls.lock().expect("a log"),
        ["undo b"],
        "a was left alone after b's compensation failed"
    );
    // the next life: b was not written as undone, so it is tried again, and then a
    let second = build().run(1).await.expect("resumes");
    assert!(second.compensation_failures.is_empty());
    assert_eq!(second.compensated, ["b", "a"]);
    assert_eq!(
        *calls.lock().expect("a log"),
        ["undo b", "undo b", "undo a"]
    );
}

#[tokio::test]
async fn a_file_log_lists_the_runs_it_holds_and_each_says_where_it_stands() {
    let file = temp("runs");
    let opened = Arc::new(FileSagaLog::open(&file.0, false).expect("opened"));
    assert!(opened.recorded_runs().expect("listed").is_empty());
    let log: Arc<dyn SagaLog> = opened.clone();
    let p = plan(None);
    saga("done", Arc::clone(&log), &p)
        .run(1)
        .await
        .expect("runs");
    let p = plan(Some("ship"));
    saga("failed", Arc::clone(&log), &p)
        .run(1)
        .await
        .expect("runs");
    assert_eq!(opened.recorded_runs().expect("listed"), ["done", "failed"]);
    drop((log, opened));
    // a new life reads the same list from the file, and each run can be asked where it stands without running anything
    let opened = Arc::new(FileSagaLog::open(&file.0, false).expect("opened"));
    assert_eq!(opened.recorded_runs().expect("listed"), ["done", "failed"]);
    let log: Arc<dyn SagaLog> = opened;
    let p = plan(None);
    assert!(matches!(
        saga("done", Arc::clone(&log), &p).recovery_status(),
        Ok(RecoveryStatus::Completed)
    ));
    // the failed run was undone to the end: it failed at `ship`, and nothing is left to undo
    assert!(matches!(
        saga("failed", Arc::clone(&log), &p).recovery_status(),
        Ok(RecoveryStatus::Failed { step: "ship", pending }) if pending.is_empty()
    ));
    assert!(matches!(
        saga("never", log, &p).recovery_status(),
        Ok(RecoveryStatus::NotRecorded)
    ));
    assert!(seen(&p).is_empty(), "asking runs nothing");
}

#[tokio::test]
async fn a_failure_recorded_after_the_last_step_fits_no_plan() {
    // every step is done, and then the log says one more failed: there is no step left for it to be
    let log: Arc<dyn SagaLog> = Arc::new(MemoryLog::new());
    let p = plan(None);
    saga("r", Arc::clone(&log), &p).run(1).await.expect("runs");
    log.append(
        "r",
        &LogEvent::Failed {
            step: "ghost".into(),
            message: "what".into(),
        },
    )
    .expect("written");
    let p = plan(None);
    let refused = saga("r", log, &p).run(1).await;
    assert!(matches!(refused, Err(ResumeError::Mismatch { .. })));
    assert!(seen(&p).is_empty(), "nothing ran");
}

/// A record as the file holds it: length, body, checksum.
fn framed(body: &[u8], sum: u32) -> Vec<u8> {
    let mut record = u32::try_from(body.len())
        .expect("small")
        .to_le_bytes()
        .to_vec();
    record.extend_from_slice(body);
    record.extend_from_slice(&sum.to_le_bytes());
    record
}

#[test]
fn compaction_packs_a_large_output_and_a_packed_record_without_the_new_checksum_is_damage() {
    let file = temp("packed");
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    // two mebibytes of zeros: far over what an inflated record was once feared to be, far under the limit there is
    let big = LogEvent::Done {
        step: "a".into(),
        output: vec![0; 2 << 20],
    };
    log.append("r", &big).expect("written");
    let reclaimed = log.compact().expect("compacted");
    assert!(reclaimed > 2_000_000, "only {reclaimed} bytes came back");
    assert_eq!(log.read("r").expect("read"), std::slice::from_ref(&big));
    drop(log);
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    assert_eq!(log.read("r").expect("read"), [big]);
    drop(log);

    // a packed record under the old checksum is one no version ever wrote: it is damage, not an event
    let fields: Vec<u8> = [&[1u8, 0][..], b"r", &[1, 0], b"a", &[1]].concat();
    let mut body = vec![0x41];
    body.extend(miniz_oxide::deflate::compress_to_vec(&fields, 6));
    let fnv = body.iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
    });
    std::fs::write(&file.0, framed(&body, fnv)).expect("written");
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    assert!(log.read("r").expect("read").is_empty());
}

#[test]
fn a_record_that_changed_places_under_an_open_log_is_refused_by_reading_and_compacting() {
    let file = temp("swapped");
    let log = FileSagaLog::open(&file.0, false).expect("opened");
    let event = LogEvent::Done {
        step: "a".into(),
        output: vec![1],
    };
    log.append("aa", &event).expect("written");
    log.append("bb", &event).expect("written");
    // someone else rewrites the file while it is open: the two records, whole and of one length, change places
    let bytes = std::fs::read(&file.0).expect("read");
    let (first, second) = bytes.split_at(bytes.len() / 2);
    std::fs::write(&file.0, [second, first].concat()).expect("written");
    let refused = log.read("aa").expect_err("the record of another run");
    assert!(refused.contains("different run"), "{refused}");
    assert!(log.compact().is_err());
    assert_eq!(
        std::fs::read(&file.0).expect("read").len(),
        bytes.len(),
        "a refused compaction leaves the file alone"
    );
}

#[tokio::test]
async fn compacting_can_forget_the_runs_that_are_over_and_keeps_the_ones_that_are_not() {
    let file = temp("retained");
    let opened = Arc::new(FileSagaLog::open(&file.0, false).expect("opened"));
    let log: Arc<dyn SagaLog> = opened.clone();
    let p = plan(None);
    saga("done", Arc::clone(&log), &p)
        .run(1)
        .await
        .expect("runs");
    let p = plan(Some("ship"));
    saga("undone", Arc::clone(&log), &p)
        .run(1)
        .await
        .expect("runs");
    // a run that was interrupted after its first step
    let first = log.read("done").expect("read").remove(0);
    log.append("open", &first).expect("written");
    let size = std::fs::metadata(&file.0).expect("there").len();

    // over: completed, or failed with nothing left to undo. Asked of the saga itself, which runs nothing to answer.
    let p = plan(None);
    let over = |run: &str| {
        saga(run, Arc::clone(&log), &p)
            .recovery_status()
            .expect("readable")
            .is_over()
    };
    assert_eq!(
        ["done", "undone", "open", "never"].map(over),
        [true, true, false, false]
    );
    // the names are chosen first (asking reads the log), then forgotten in one step; a name the log does not hold is passed over
    let finished: Vec<String> = opened
        .recorded_runs()
        .expect("listed")
        .into_iter()
        .filter(|run| over(run))
        .collect();
    assert_eq!(finished, ["done", "undone"]);
    let reclaimed = opened
        .compact_forgetting(finished.iter().map(String::as_str).chain(["never"]))
        .expect("compacted");
    assert_eq!(opened.recorded_runs().expect("listed"), ["open"]);
    assert_eq!(
        std::fs::metadata(&file.0).expect("there").len(),
        size - reclaimed
    );
    assert!(reclaimed > 0);
    assert_eq!(
        log.read("open").expect("read"),
        std::slice::from_ref(&first)
    );
    assert!(log.read("done").expect("read").is_empty());
    assert!(seen(&p).is_empty(), "asking ran nothing");
    drop((log, opened));

    // the file itself forgot them: a new life sees the same, and a forgotten run starts from its first step
    let opened = Arc::new(FileSagaLog::open(&file.0, false).expect("opened"));
    assert_eq!(opened.recorded_runs().expect("listed"), ["open"]);
    let log: Arc<dyn SagaLog> = opened.clone();
    let p = plan(None);
    saga("done", Arc::clone(&log), &p)
        .run(1)
        .await
        .expect("runs");
    assert_eq!(seen(&p), ["reserve", "charge", "ship"]);
    // and the interrupted one goes on where it was
    let p = plan(None);
    saga("open", log, &p).run(1).await.expect("runs");
    assert_eq!(seen(&p), ["charge", "ship"]);
    // a plain compaction forgets nothing
    opened.compact().expect("compacted");
    assert_eq!(opened.recorded_runs().expect("listed"), ["done", "open"]);

    // the log in memory forgets the same way
    let memory = MemoryLog::new();
    for run in ["a", "b", "c"] {
        memory.append(run, &first).expect("written");
    }
    assert_eq!(memory.forget(["b", "never"]), 1);
    assert_eq!(memory.recorded_runs(), ["a", "c"]);
    assert!(memory.read("b").expect("read").is_empty());
}
