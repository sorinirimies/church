//! Operator recovery: what the recorded runs of a [`FileSagaLog`] say, and what an operator must reconcile before one goes on. No step or compensation runs.
//!
//! [`describe_runs`] takes the saga of each run (built with the same plan that wrote it, as [`DurableSaga::start`] does); it only asks each for its status.

use crate::FileSagaLog;
use crate::durable::{DurableSaga, Persist, RecoveryStatus, ResumeError, SagaLog};
use std::fmt;
use std::sync::Arc;

/// What an operator must know about one recorded run.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RunReport {
    /// The run's name.
    pub run: String,
    /// The steps whose outcome is recorded, in order: their effects were made (see [`DurableSaga::recorded_steps`]). Empty when the run does not fit its plan.
    pub completed: Vec<&'static str>,
    /// Where the run stands, or why its log does not fit the plan.
    pub status: Result<RecoveryStatus, ResumeError>,
}

impl RunReport {
    /// Whether an operator must reconcile something before this run goes on: it is unfinished (its next step may have run without an outcome being recorded,
    /// or compensations are still pending), or its log does not fit the plan. A run that completed, or failed and was undone, does not.
    #[must_use]
    pub fn needs_reconciliation(&self) -> bool {
        match &self.status {
            Ok(status) => !status.is_over(),
            Err(_) => true,
        }
    }
}

fn names(steps: &[&str]) -> String {
    if steps.is_empty() {
        "none".to_string()
    } else {
        steps.join(", ")
    }
}

impl fmt::Display for RunReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let run = &self.run;
        let done = names(&self.completed);
        match &self.status {
            Ok(RecoveryStatus::NotRecorded) => write!(f, "run {run}: no recorded steps"),
            Ok(RecoveryStatus::Completed) => write!(f, "run {run}: completed; done: {done}"),
            Ok(RecoveryStatus::Forward { next }) => write!(
                f,
                "run {run}: unfinished; done: {done}; reconcile first: step \"{next}\" may have run without its outcome being recorded"
            ),
            Ok(RecoveryStatus::Failed { step, pending }) if pending.is_empty() => write!(
                f,
                "run {run}: failed at \"{step}\" and undone; done: {done}"
            ),
            Ok(RecoveryStatus::Failed { step, pending }) => write!(
                f,
                "run {run}: failed at \"{step}\"; done: {done}; reconcile first: compensations still pending, undo in this order: {}",
                names(pending)
            ),
            Err(e) => write!(
                f,
                "run {run}: cannot be inspected: {e}; reconcile the log and the plan first"
            ),
        }
    }
}

/// Describe every run `log` holds, in name order. `saga` builds the saga of a run name with the plan that wrote it, reading the same log; the status is
/// asked of that saga and no step is executed. A run whose saga cannot be built is reported with its error.
///
/// Use [`FileSagaLog::open_read_only`] to inspect without repair, and check [`FileSagaLog::has_unreadable_tail`] for records the report cannot see.
/// [`FileSagaLog::open`] instead repairs a torn or damaged tail before this function is called.
///
/// # Errors
///
/// The list of runs could not be read (an unconfirmed write: reopen the log first).
pub fn describe_runs<In, Out, E>(
    log: &Arc<FileSagaLog>,
    saga: impl Fn(&str, Arc<dyn SagaLog>) -> Result<DurableSaga<'static, In, Out, E>, ResumeError>,
) -> Result<Vec<RunReport>, String>
where
    In: Send + 'static,
    Out: Send + Clone + Persist + 'static,
    E: Send + fmt::Display + 'static,
{
    let shared: Arc<dyn SagaLog> = log.clone();
    let mut reports = Vec::new();
    for run in log.recorded_runs()? {
        let report = match saga(&run, Arc::clone(&shared)) {
            Ok(saga) => RunReport {
                completed: saga.recorded_steps().unwrap_or_default(),
                status: saga.recovery_status(),
                run,
            },
            Err(e) => RunReport {
                run,
                completed: Vec::new(),
                status: Err(e),
            },
        };
        reports.push(report);
    }
    Ok(reports)
}
