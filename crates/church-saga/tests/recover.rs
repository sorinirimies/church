//! Operator recovery: `describe_runs` reports each recorded run and what must be reconciled, and runs no step.

#![cfg(feature = "std")]

use church_saga::{
    DurableSaga, FileSagaLog, LogEvent, RecoveryStatus, ResumeError, RunReport, SagaLog,
    describe_runs,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// Every action and compensation of the plan below counts here: describing runs must leave it at zero.
static RAN: AtomicUsize = AtomicUsize::new(0);

fn ran() {
    RAN.fetch_add(1, Ordering::SeqCst);
}

#[derive(Clone, Copy)]
struct Shape {
    /// The charge never returns: the run is cut off while it runs.
    hang_charge: bool,
    /// Shipping fails, so the run is undone.
    fail_ship: bool,
}

fn plan(
    run: &str,
    log: Arc<dyn SagaLog>,
    shape: Shape,
) -> Result<DurableSaga<'static, u32, String, String>, ResumeError> {
    DurableSaga::start(
        run,
        log,
        "reserve stock",
        |quantity: u32| async move {
            ran();
            Ok::<_, String>(format!("reservation-{quantity}"))
        },
        |_: String| async move {
            ran();
            Ok(())
        },
    )
    .map(|saga| {
        saga.then(
            "charge card",
            move |reservation: String| async move {
                ran();
                if shape.hang_charge {
                    std::future::pending::<()>().await;
                }
                Ok::<_, String>(format!("charge-for-{reservation}"))
            },
            |_: String| async move {
                ran();
                Ok(())
            },
        )
        .then(
            "ship",
            move |charge: String| async move {
                ran();
                if shape.fail_ship {
                    Err("the carrier is on strike".to_string())
                } else {
                    Ok(format!("tracking-of-{charge}"))
                }
            },
            |_: String| async move {
                ran();
                Ok(())
            },
        )
    })
}

struct TempFile(PathBuf);

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn temp(name: &str) -> TempFile {
    let path = std::env::temp_dir().join(format!(
        "church-saga-recover-{}-{name}.log",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    TempFile(path)
}

fn done(step: &str, output: &str) -> LogEvent {
    LogEvent::Done {
        step: step.into(),
        output: output.as_bytes().to_vec(),
    }
}

/// A log with one run of each kind: finished, undone, cut off while charging, failed with compensations still owed, and a log that does not fit the plan.
async fn mixed_log(path: &Path) -> Arc<FileSagaLog> {
    let log = Arc::new(FileSagaLog::open(path, false).expect("opened"));
    let shared: Arc<dyn SagaLog> = log.clone();
    let clean = Shape {
        hang_charge: false,
        fail_ship: false,
    };
    plan("done", shared.clone(), clean)
        .expect("planned")
        .run(1)
        .await
        .expect("runs");
    let undone = Shape {
        fail_ship: true,
        ..clean
    };
    let outcome = plan("undone", shared.clone(), undone)
        .expect("planned")
        .run(1)
        .await
        .expect("runs");
    assert!(!outcome.is_success());
    let hung = Shape {
        hang_charge: true,
        ..clean
    };
    let cut = tokio::time::timeout(
        Duration::from_millis(200),
        plan("crashed", shared.clone(), hung)
            .expect("planned")
            .run(1),
    )
    .await;
    assert!(
        cut.is_err(),
        "the run was still charging when it was cut off"
    );
    // a failure that was written, with both earlier steps done and nothing undone yet
    shared
        .append("failed", &done("reserve stock", "reservation-1"))
        .expect("written");
    shared
        .append("failed", &done("charge card", "charge-for-reservation-1"))
        .expect("written");
    shared
        .append(
            "failed",
            &LogEvent::Failed {
                step: "ship".into(),
                message: "the carrier is on strike".into(),
            },
        )
        .expect("written");
    // a log that holds a step the plan does not have
    shared.append("stray", &done("ghost", "")).expect("written");
    log
}

fn by_name<'a>(reports: &'a [RunReport], run: &str) -> &'a RunReport {
    reports
        .iter()
        .find(|r| r.run == run)
        .unwrap_or_else(|| panic!("run {run} is reported"))
}

#[tokio::test]
async fn describe_runs_says_what_to_reconcile_and_runs_no_step() {
    let file = temp("mixed");
    let log = mixed_log(&file.0).await;
    RAN.store(0, Ordering::SeqCst);
    let reports = describe_runs(&log, |run, shared| {
        plan(
            run,
            shared,
            Shape {
                hang_charge: false,
                fail_ship: false,
            },
        )
    })
    .expect("listed");
    assert_eq!(
        RAN.load(Ordering::SeqCst),
        0,
        "describing runs executes nothing"
    );
    let names: Vec<_> = reports.iter().map(|r| r.run.as_str()).collect();
    assert_eq!(names, ["crashed", "done", "failed", "stray", "undone"]);

    let crashed = by_name(&reports, "crashed");
    assert!(matches!(
        crashed.status,
        Ok(RecoveryStatus::Forward {
            next: "charge card"
        })
    ));
    assert_eq!(crashed.completed, ["reserve stock"]);
    assert!(crashed.needs_reconciliation());
    assert!(
        crashed
            .to_string()
            .contains("reconcile first: step \"charge card\" may have run"),
        "{crashed}"
    );

    let failed = by_name(&reports, "failed");
    assert!(matches!(
        &failed.status,
        Ok(RecoveryStatus::Failed { step: "ship", pending }) if pending == &["charge card", "reserve stock"]
    ));
    assert_eq!(failed.completed, ["reserve stock", "charge card"]);
    assert!(failed.needs_reconciliation());
    assert!(
        failed
            .to_string()
            .contains("undo in this order: charge card, reserve stock"),
        "{failed}"
    );

    let finished = by_name(&reports, "done");
    assert!(matches!(finished.status, Ok(RecoveryStatus::Completed)));
    assert_eq!(finished.completed, ["reserve stock", "charge card", "ship"]);
    assert!(!finished.needs_reconciliation());
    assert_eq!(
        finished.to_string(),
        "run done: completed; done: reserve stock, charge card, ship"
    );

    let undone = by_name(&reports, "undone");
    assert!(matches!(
        &undone.status,
        Ok(RecoveryStatus::Failed { step: "ship", pending }) if pending.is_empty()
    ));
    assert!(!undone.needs_reconciliation());
    assert!(
        undone.to_string().contains("failed at \"ship\" and undone"),
        "{undone}"
    );

    let stray = by_name(&reports, "stray");
    assert!(matches!(stray.status, Err(ResumeError::Mismatch { .. })));
    assert!(stray.completed.is_empty());
    assert!(stray.needs_reconciliation());
    assert!(stray.to_string().contains("cannot be inspected"), "{stray}");
}

#[test]
fn read_only_description_preserves_torn_and_damaged_logs() {
    let file = temp("read-only");
    assert!(FileSagaLog::open_read_only(&file.0).is_err());
    assert!(!file.0.exists(), "inspection does not create missing logs");
    let writable = FileSagaLog::open(&file.0, false).expect("created");
    writable
        .append("only", &done("reserve stock", "reservation-1"))
        .expect("written");
    drop(writable);
    let whole = std::fs::read(&file.0).expect("read");
    let shape = Shape {
        hang_charge: false,
        fail_ship: false,
    };
    for tail in [&[40, 0, 0, 0, 1, 2][..], &[0, 0, 0, 0, 0, 0, 0, 0][..]] {
        let mut bytes = whole.clone();
        bytes.extend_from_slice(tail);
        std::fs::write(&file.0, &bytes).expect("append broken tail");
        let log = Arc::new(FileSagaLog::open_read_only(&file.0).expect("inspect"));
        assert!(log.has_unreadable_tail());
        let reports = describe_runs(&log, |run, shared| plan(run, shared, shape)).expect("listed");
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].completed, ["reserve stock"]);
        assert!(matches!(
            reports[0].status,
            Ok(RecoveryStatus::Forward {
                next: "charge card"
            })
        ));
        assert!(log.append("only", &done("charge card", "charge")).is_err());
        assert_eq!(
            log.compact().expect_err("read-only").kind(),
            std::io::ErrorKind::PermissionDenied
        );
        assert_eq!(std::fs::read(&file.0).expect("unchanged"), bytes);
        let name = file.0.file_name().expect("name").to_string_lossy();
        assert!(
            !std::fs::read_dir(file.0.parent().expect("parent"))
                .expect("directory")
                .any(|entry| entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .starts_with(&format!("{name}.damaged-")))
        );
    }
    std::fs::write(&file.0, &whole).expect("restore");
    assert!(
        !FileSagaLog::open_read_only(&file.0)
            .expect("whole")
            .has_unreadable_tail()
    );
}

#[test]
fn a_log_with_only_finished_runs_needs_nothing_and_an_empty_log_lists_nothing() {
    let file = temp("finished");
    let log = Arc::new(FileSagaLog::open(&file.0, false).expect("opened"));
    let shape = Shape {
        hang_charge: false,
        fail_ship: false,
    };
    let none = describe_runs(&log, |run, shared| plan(run, shared, shape)).expect("listed");
    assert!(none.is_empty());
    // written as they would be by a finished run; nothing here runs a step (the other test counts them)
    let shared: Arc<dyn SagaLog> = log.clone();
    shared
        .append("only", &done("reserve stock", "reservation-1"))
        .expect("written");
    shared
        .append("only", &done("charge card", "charge-for-reservation-1"))
        .expect("written");
    shared
        .append(
            "only",
            &done("ship", "tracking-of-charge-for-reservation-1"),
        )
        .expect("written");
    let reports = describe_runs(&log, |run, shared| plan(run, shared, shape)).expect("listed");
    assert_eq!(reports.len(), 1);
    assert!(reports.iter().all(|r| !r.needs_reconciliation()));
    assert!(matches!(reports[0].status, Ok(RecoveryStatus::Completed)));
}
