# church-saga

```sh
cargo add church-saga
```

Sagas for async Rust: a typed chain of steps, each with a **compensation** that undoes it. If a step fails, the compensations of the steps that already succeeded run,
newest first. Compensation can fail, and irreversible effects cannot be undone.

```rust
use church_saga::Saga;

# async fn demo() {
let outcome = Saga::start("reserve stock", |qty: u32| async move { reserve(qty).await }, |id| async move { release(id).await })
    .then("charge card", |id| async move { charge(id).await }, |charge| async move { refund(charge).await })
    .then_irreversible("ship", |charge| async move { ship(charge).await })
    .run(3)
    .await;
// if shipping fails: the charge is refunded, then the stock released
# }
# async fn reserve(_: u32) -> Result<u64, String> { Ok(1) } async fn release(_: u64) -> Result<(), String> { Ok(()) }
# async fn charge(_: u64) -> Result<u64, String> { Ok(1) } async fn refund(_: u64) -> Result<(), String> { Ok(()) } async fn ship(_: u64) -> Result<(), String> { Ok(()) }
```

`cargo run -p church-saga --example checkout` runs it both ways.

**Look before you run:** `saga.plan()` lists the steps (their names, a description you gave with `describe`, and whether each can be undone) without running anything, so a person can confirm it first.

**Survive a crash:** `DurableSaga` writes each step's output to a `SagaLog` (`MemoryLog`, or `FileSagaLog` in a file with a checksum per record). A run cut off by a crash is resumed by the next life: steps in the log are read back and not run again, a failure that was written is undone from where it stopped, and a log that does not fit the saga is refused. Give each step a unique name, and run only one executor per run name. Make actions and compensations idempotent by the run's name: a step that was running when the process died runs again.

**Uncertain write:** if the log cannot confirm a forward step's outcome, the saga returns `DurableError::Log` without rolling back. A completed action can still be applied and is listed in `Outcome::completed`. Reopen the file log, reconcile effects if needed, and rebuild the same run to resume. Do not assume an error means the record was never written.

`FileSagaLog` indexes record offsets by run when opened; a read no longer scans other runs. New records use CRC32C, and legacy FNV-1a records still read. Back up before updating writers: an older writer can treat new records as damage and truncate them. `FileSagaLog::compact()` atomically rewrites the log and compresses records that shrink. It does not discard completed runs or change their results: their records still keep the same run IDs from executing again. To keep the log from growing for ever, `compact_forgetting(runs)` leaves the named runs out of the new file: name only runs that are over (`saga.recovery_status()?.is_over()`), since a forgotten run starts from its first step if its name is used again. Older binaries cannot open compressed logs safely. Back up before compacting and never point older writers at the compacted file.

**Flaky steps, hung steps:** the crate is `no_std` and has no timer, so the waiting is given. `retried(schedule, sleep, || attempt)` (feature `retry`, on with `std`; it needs `church-schedule`, which needs atomics) calls an operation again after each delay of a `church-schedule` `Schedule` (the last error is returned), and `bounded(timer, step)` gives up on a step when the timer you pass finishes first. Wrap an undo that fails now and then in `retried`, and a call that may hang in `bounded`.

**Several at once:** `run_all(sagas)` runs independent sagas at the same time and returns how each ended, in order; one failing does not touch the others. `run_all_guarded(sagas, |index, rollback| ...)` hands off pending compensations for each unfinished saga if the batch is dropped. A running action or compensation still needs reconciliation; completed outcomes are returned only if the batch finishes.

**Typed:** each step receives the output of the one before it, and the saga returns the last step's output, so a mismatch is a compile error. (The Kotlin original passes results
as `Any` and casts.) A compensation receives what its step produced, so the id to release is the one the step returned.

**Honest outcomes:** `Outcome` says which steps completed, which were compensated, and which compensations *failed*; a saga is `fully_compensated()` only when every completed step was compensated and none failed. A completed irreversible step is not listed as compensated. A failed
compensation means something is left undone and a person or a retry must deal with it; `OnCompensationFailure::Stop` ends the rollback at the first one, the default continues.
`StepFailure` and `CompensationFailure` are errors (`Display`, and `Error` with your error as the source), so they go into `anyhow` or a log line as they are.

**Cancellation:** a saga future dropped mid-way leaves its compensations unrun with `run` (there is no async drop in Rust): run it to the end, or in a task you do not cancel. `run_guarded(input, |rollback| ...)` (with `std`) does better: when the future is dropped half way (a timeout, a `select!`), the compensations of the steps that had succeeded are handed to your callback as a `Rollback`, which you run on a task (`|r| { tokio::spawn(r.run()); }`). During rollback, the callback gets compensations not yet started. A step or compensation running when dropped is not handed over; make it safe to cancel and reconcile partial effects.
Compensations are not retried: wrap them with `church-resilience`'s `Retry` if they can fail transiently.

## Dropped halfway

A saga whose future is dropped stops where it is. `run_guarded(input, on_cancel)` hands what was done to `on_cancel` as a `Rollback` instead (`steps()` names them, `run()` compensates): spawn it, or log it. The action or compensation running when dropped is not handed over: nobody knows how far it got.

## Without the standard library

It is `no_std` (with `alloc`) as it is, on any chip: it needs a future executor, not a runtime.

## License

MIT OR Apache-2.0, at your option.

## Recovery and compaction

`FileSagaLog::recorded_runs` lists recorded runs and `DurableSaga::recovery_status` reports the next forward step or the compensations still pending, without executing anything. Reconcile uncertain side effects first, then rebuild the same plan and call `run`.

`describe_runs(&log, saga_for_run)` (std) does this for every run in a log at once: each `RunReport` gives the steps whose outcome is recorded (`DurableSaga::recorded_steps`), the status, and `needs_reconciliation()`. A run that is not over (its next step may have run without an outcome, or compensations are owed) and a log that does not fit its plan both need a person first. Use `FileSagaLog::open_read_only(path)` for inspection without creating or changing files; it refuses appends and compaction. Reads stop at the first incomplete or damaged record: check `has_unreadable_tail()` and reconcile any missing records, even if the visible runs look complete. Do not modify the file externally while it is open. The ordinary `FileSagaLog::open` still repairs a torn tail and moves damaged bytes aside.

`cargo run -p church-saga --example recover -- <log-file>` opens read-only, prints the report and exits 1 when a run or an unreadable tail needs reconciliation, 2 on a usage error or a file that cannot be read. The example has the checkout's plan: copy it and give it your steps, because a run is only described against the plan that wrote it.
