# church-saga

```sh
cargo add church-saga
```

Sagas for async Rust: a typed chain of steps, each with a **compensation** that undoes it. If a step fails, the compensations of the steps that already succeeded run,
newest first, so an operation across services that cannot share a transaction ends either done or undone.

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

**Several at once:** `run_all(sagas)` runs independent sagas at the same time and returns how each ended, in order; one failing does not touch the others.

**Typed:** each step receives the output of the one before it, and the saga returns the last step's output, so a mismatch is a compile error. (The Kotlin original passes results
as `Any` and casts.) A compensation receives what its step produced, so the id to release is the one the step returned.

**Honest outcomes:** `Outcome` says which steps completed, which were compensated, and which compensations *failed*; a saga is `fully_compensated()` only when none did. A failed
compensation means something is left undone and a person or a retry must deal with it; `OnCompensationFailure::Stop` ends the rollback at the first one, the default continues.
`StepFailure` and `CompensationFailure` are errors (`Display`, and `Error` with your error as the source), so they go into `anyhow` or a log line as they are.

**Cancellation:** a saga future dropped mid-way leaves its compensations unrun (there is no async drop in Rust). Run it to the end, or in a task you do not cancel.
Compensations are not retried: wrap them with `church-resilience`'s `Retry` if they can fail transiently.

## Without the standard library

It is `no_std` (with `alloc`) as it is, on any chip: it needs a future executor, not a runtime.

## License

MIT OR Apache-2.0, at your option.
