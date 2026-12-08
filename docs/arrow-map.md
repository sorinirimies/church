# What Arrow has, what the Kotlin kit adds, and what church should be

Read from the source of [Arrow](https://github.com/arrow-kt/arrow) (`arrow-fx-stm`, `arrow-resilience`, `arrow-core`) and of
[arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit) (about 7,700 lines of Kotlin). Nothing below was run: it is a reading of the code.

## How Arrow's STM works

| | Arrow (`arrow-fx-stm`) | `church-stm` |
|---|---|---|
| Variable | an atomic ref holding either the value or the **frame that has it locked** | a mutex-guarded slot: version, value, waiters |
| Consistency of a read | compares the value by **identity** (`===`) when it commits | a per-variable **version** from a global clock (TL2); a read newer than the transaction's start is a conflict |
| Commit | **per variable**: locks only the write set (CAS from the value read), checks the read set, releases with the new values. No global lock, no clock | a **global lock** while the read set is checked and the writes installed |
| Zombies (acting on a state that never existed) | possible mid-transaction; it re-validates when the closure throws or retries | impossible: a conflicting read aborts the attempt at once |
| ABA (A to B to A looks unchanged) | possible: identity says "same" | impossible: the version moved |
| Wait (`retry`) | suspends on a continuation registered on **every variable read** | the same, with a waker |
| `orElse` | a child frame with a parent for lookups; after a retry only its **reads** merge up | a copy of the write set, restored when the first branch retries; reads stay |
| Errors | exceptions, with `catch { }` that revalidates | `Result` and `?`: an `Abort` is not an error, a panic is a real bug |
| Retry that read nothing | throws `BlockedIndefinitely` | panics with a message (added after reading this) |
| Structures | `TVar`, `TMVar`, `TQueue` (two lists), `TSemaphore`, `TArray`, `TMap`, `TSet` (a HAMT **of TVars**: different keys do not conflict) | `Counter`, `Gauge`, `StateMachine`, `Semaphore`, `RateWindow` |

**Where Arrow is ahead:** commits to different variables run in parallel (church serializes every writer), and it has the container types. **Where church is ahead:**
no ABA, no zombies, no exceptions for control flow, and the interleavings of the core are model-checked with loom.

## How the Kotlin kit uses STM

- The helpers (`StmCounter`, `StmGauge`, `StmStateMachine`, `StmSemaphore`, `StmRateWindow`) are extension functions on `STM`, so they combine inside one `atomically`.
  Ported to church-stm with `&mut Tx` in place of the receiver.
- **A pattern is a few transactions around the call, never one around it.** `CircuitBreaker` reads the state and writes the next one in a transaction that **returns the old state**, and
  notifies listeners *after* it (effects outside the transaction: the rule church-stm enforces by documentation).
- `AdaptiveLimiter` admits with `if inFlight < limit { inFlight += 1 } else { retry() }`: a blocked caller sleeps until a release changes the variables, no polling. That is the
  case `retry` is for.
- `Bulkhead`, `RateLimiter`, the sliding-window breaker and `Cache` count with STM variables and wait with the runtime's own semaphore or timeout.
- Time is read inside some transactions (`clock.now()`); church takes it as an argument (`RateWindow::try_acquire(.., now_ms)`), which keeps a transaction a pure function of its reads.
- **`Policy`**: `suspend fun <T> apply(block: suspend () -> T): T`, with `a + b` meaning `a.apply { b.apply(block) }`. Every pattern has `asPolicy()`. Documented order: retry outermost, bulkhead innermost.

## Arrow versus the kit versus Rust

| Idea | In Arrow | In the kit | In Rust today | church |
|---|---|---|---|---|
| STM | yes | helpers on top | `async-stm` (alive, thin), `stm` (2018) | **`church-stm`** (done) |
| Circuit breaker | yes | two more (sliding window, distributed) | `failsafe`, `tower-resilience` (no STM, not composable with each other) | **`church-resilience`** (done: consecutive, sliding window, distributed) |
| Bulkhead, rate limiter, adaptive limiter, time limiter | no | yes | `tower` has some limits; no adaptive limiter | **`church-resilience`** (done) |
| Hedging, failover, retry budget, cache | no | yes | scattered crates | **`church-resilience`** (done) |
| `Policy` composition | no | yes | `tower::Layer` is the same idea | build on `tower`, do not invent another |
| Schedule (retry and repeat as an algebra) | yes | uses it | `backon`, `tokio-retry` (no algebra) | **`church-schedule`** (done) |
| Saga | yes | yes | nothing mainstream | **`church-saga`** (done) |
| Either, Option, Raise, NonEmptyList | yes | | `Result`, `Option`, `?`, `itertools` | **skip**: Rust has them |
| Optics | yes | | weak (`lens-rs`) | a derive-macro project: big; later or never |
| Resource, bracket | yes | | `Drop` (no async drop) | skip |
| Parallel, race | yes | | `tokio::join!`, `select!`, `JoinSet` | skip |
| SuspendApp (graceful exit) | yes | | `tokio::signal` | skip |

## The order I would build in

1. **`church-stm` 0.2.** Per-variable commit (remove the global lock; the write set is already ordered by id, which is the lock order, and loom can check the change), `TMVar`,
   `TQueue`, `TBQueue` (bounded, with `retry` when full), `TArray`, and `TMap`/`TSet` over a persistent map with one `TVar` per key. **Benchmark against `async-stm` and a plain
   `Mutex` first**: if the global lock is not the bottleneck at realistic sizes, leave it.
2. **`church-resilience`.** A `Policy` over `tower::Layer` so it composes with the ecosystem, then `AdaptiveLimiter`, `Bulkhead`, `RateLimiter`, `CircuitBreaker` (consecutive and sliding
   window), `RetryBudget`, in that order: the first three are STM-shaped and the others reuse them.
3. **`church-saga`, `church-schedule`** if there is a user for them.

## What this does not settle

- No benchmark exists, so every statement about speed here is a design argument, not a measurement.
- The Kotlin tests were not read in full; the Rust ports match the function lists and the code shown, and may differ in edge cases.
- Arrow's identity comparison is cheaper than a version check per read; whether that shows up in practice is a measurement to take.

## Feature parity with the Kotlin kit

Every public piece of arrow-resilience-kit has a Rust counterpart except three, on purpose: `DispatcherBulkhead` (bounds a JVM dispatcher), `ResilienceConfig.fromProperties`
(Java-style properties; the TOML reader replaces it, and refuses unknown keys where the Kotlin JSON reader ignored them), and the `Flow` operators (any `Stream` works with
`through_policy` and `retry_stream`). Kotlin's `Chaos` is a wrapper around an operation here (`Chaos::run`), not a `Policy`, because its error type is its own. The
distributed limiter and breaker write the same string formats as the Kotlin ones; that was checked against the Kotlin source, not against a running Kotlin service.
