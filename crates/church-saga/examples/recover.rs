//! Operator recovery for the checkout saga's runs: lists the runs a log file holds, the steps each has done, and what must be reconciled before it goes on.
//! No step or compensation runs.
//!
//! `cargo run -p church-saga --example recover -- <log-file>`
//!
//! Exit status: 0 when every run is completed or undone, 1 when a run needs reconciliation, 2 for a usage error or a log that cannot be read.
//! Opening a log may cut a torn end and move damaged bytes aside (see `FileSagaLog::open`): copy the file first if it matters.
//!
//! The plan below is the checkout's. A run is described against the plan that wrote it, so for your own saga copy this file and give it your steps.

use church_saga::{DurableSaga, FileSagaLog, ResumeError, SagaLog, describe_runs};
use std::process::ExitCode;
use std::sync::Arc;

/// The checkout's plan: the same steps and names as `examples/checkout.rs`. Nothing here is run; the actions only give the steps their types.
fn checkout(
    run: &str,
    log: Arc<dyn SagaLog>,
) -> Result<DurableSaga<'static, u32, String, String>, ResumeError> {
    DurableSaga::start(
        run,
        log,
        "reserve stock",
        |quantity: u32| async move { Ok::<_, String>(format!("reservation-{quantity}")) },
        |_: String| async move { Ok(()) },
    )
    .map(|saga| {
        saga.then(
            "charge card",
            |reservation: String| async move { Ok(format!("charge-for-{reservation}")) },
            |_: String| async move { Ok(()) },
        )
        .then(
            "ship",
            |charge: String| async move { Ok(format!("tracking-of-{charge}")) },
            |_: String| async move { Ok(()) },
        )
    })
}

fn main() -> ExitCode {
    let Some(path) = std::env::args_os().nth(1) else {
        eprintln!("usage: recover <log-file>");
        return ExitCode::from(2);
    };
    // `open` creates a missing file: an operator's typo must not leave an empty log behind
    if !std::path::Path::new(&path).is_file() {
        eprintln!("no log file at {}", path.to_string_lossy());
        return ExitCode::from(2);
    }
    let log = match FileSagaLog::open(&path, false) {
        Ok(log) => Arc::new(log),
        Err(e) => {
            eprintln!("cannot open {}: {e}", path.to_string_lossy());
            return ExitCode::from(2);
        }
    };
    let reports = match describe_runs(&log, checkout) {
        Ok(reports) => reports,
        Err(e) => {
            eprintln!("cannot list the runs: {e}");
            return ExitCode::from(2);
        }
    };
    if reports.is_empty() {
        println!("no runs recorded");
        return ExitCode::SUCCESS;
    }
    let mut needing = 0usize;
    for report in &reports {
        println!("{report}");
        if report.needs_reconciliation() {
            needing += 1;
        }
    }
    if needing == 0 {
        println!("nothing to reconcile");
        ExitCode::SUCCESS
    } else {
        println!("{needing} run(s) need reconciliation before they are resumed");
        ExitCode::FAILURE
    }
}
