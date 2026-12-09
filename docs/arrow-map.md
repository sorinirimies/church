# What Arrow has, what the Kotlin kit adds, and what church should be

Read from the source of [Arrow](https://github.com/arrow-kt/arrow) (`arrow-fx-stm`, `arrow-resilience`, `arrow-core`) and of
[arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit) (about 7,700 lines of Kotlin). The Kotlin side was not run: it is a reading of the code. The church
columns describe the code as it is now.

## How Arrow's STM works

| | Arrow (`arrow-fx-stm`) | `church-stm` |
|---|---|---|
| Variable | an atomic ref holding either the value or the **frame that has it locked** | a mutex-guarded slot: version, value, waiters |
| Consistency of a read | compares the value by **identity** (`===`) when it commits | a per-variable **version** from a global clock (TL2); a read newer than the transaction's start is a conflict |
| Commit | **per variable**: locks only the write set (CAS from the value read), checks the read set, releases with the new values. No global lock, no clock | **per variable** too: try-locks the write set in id order (a taken lock means run again, never wait), checks the read set, stamps the writes with a new clock value |
| Zombies (acting on a state that never existed) | possible mid-transaction; it re-validates when the closure throws or retries | impossible: a conflicting read aborts the attempt at once |
| ABA (A to B to A looks unchanged) | possible: identity says "same" | impossible: the version moved |
| Wait (`retry`) | suspends on a continuation registered on **every variable read** | the same, with a waker; the waker is taken back from every variable when the wait ends (woken, finished or dropped) |
| `orElse` | a child frame with a parent for lookups; after a retry only its **reads** merge up | a copy of the write set, restored when the first branch retries; reads stay |
| Errors | exceptions, with `catch { }` that revalidates | `Result` and `?`: an `Abort` is not an error, a panic is a real bug |
| Retry that read nothing | throws `BlockedIndefinitely` | panics with a message (added after reading this) |
| Structures | `TVar`, `TMVar`, `TQueue` (two lists), `TSemaphore`, `TArray`, `TMap`, `TSet` (a HAMT **of TVars**: different keys do not conflict) | `TVar`, `TMVar`, `TQueue` (two persistent lists), `TBQueue`, `TArray`, `TMap` and `TSet` (a `TVar` per key; which keys exist is kept in a fixed number of buckets), and `Counter`, `Gauge`, `StateMachine`, `Semaphore`, `RateWindow` |

**Where Arrow is ahead:** its map is a HAMT, so adding a key copies a path of the tree; church copies the key list of one bucket (a 64th of the keys at first; the table doubles as the map fills), and two
additions to the same bucket conflict. Values are a variable per key in both. **Where church is ahead:** no ABA, no zombies, no exceptions for control flow, and the interleavings of the core
are model-checked with loom.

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
| `Policy` composition | no | yes | `tower::Layer` is the same idea | **`church-resilience`**'s own `Policy` trait (`a.then(b)`), and `PolicyLayer` (feature `tower`) puts a policy into a `tower` stack |
| Schedule (retry and repeat as an algebra) | yes | uses it | `backon`, `tokio-retry` (no algebra) | **`church-schedule`** (done) |
| Saga | yes | yes | nothing mainstream | **`church-saga`** (done) |
| Either, Option, Raise, NonEmptyList | yes | | `Result`, `Option`, `?`, `itertools` | **skip**: Rust has them |
| Optics | yes | | weak (`lens-rs`) | a derive-macro project: big; later or never |
| Resource, bracket | yes | | `Drop` (no async drop) | skip |
| Parallel, race | yes | | `tokio::join!`, `select!`, `JoinSet` | skip |
| SuspendApp (graceful exit) | yes | | `tokio::signal` | skip |

## What was built, and what is left

Built: `church-stm` (per-variable commit, the containers, the helpers), `church-resilience` (every pattern of the kit, on its own `Policy` trait), `church-schedule` and
`church-saga`.

Since then: a `tower::Layer` adapter (`PolicyLayer`), every pattern with settings in the TOML configuration, and a benchmark of the fixed cost of a call through each pattern.

And then: a two-list `TQueue` and a `TMap` with a variable per key, a benchmark of the patterns with many callers, one core shared by both circuit breakers, and a Redis
`SharedStateStore` (the Kotlin store's prefix, values and script) tested against a server.

Left:

1. ~~The bulkhead under contention costs about ten times a semaphore~~ Done: it is a tokio `Semaphore` with atomic counts and costs what the semaphore does. (It no longer joins
   other variables in one transaction; nothing needed it to.)
2. ~~A growing `TMap`~~ Done: the bucket table doubles when a bucket fills and the map is crowded.
   (Since 0.1.1: `TChan`, `TMap::{keys, retain, clear, get_or_insert_with}`, `RateWindow::acquire_or_wait`, and a transaction that keeps losing runs alone, so a long read ends.)
3. ~~The Redis tests in CI~~ Done on GitHub (a job that runs `scripts/test_redis.nu`). ~~A run against a Kotlin service on the same Redis~~ Done by hand: `just interop-kotlin` (not in CI).

## What this does not settle

- The STM has one benchmark (transfers between accounts, against `async-stm` and a `Mutex`, in the root README); the resilience patterns have two, of one call alone and of eight callers on one instance.
- The Kotlin tests were not read in full; the Rust ports match the function lists and the code shown, and may differ in edge cases. Where the Rust side decides an edge on its
  own (a stale half-open trial, callers racing for the last bulkhead slot, a waiting rate limiter's statistics) the crate README says so.
- Arrow's identity comparison is cheaper than a version check per read; whether that shows up in practice is a measurement to take.

## Feature parity with the Kotlin kit

Every public piece of arrow-resilience-kit has a Rust counterpart except three, on purpose: `DispatcherBulkhead` (bounds a JVM dispatcher), `ResilienceConfig.fromProperties`
(Java-style properties; the TOML reader replaces it, and refuses unknown keys where the Kotlin JSON reader ignored them), and the `Flow` operators (any `Stream` works with
`through_policy` and `retry_stream`). Kotlin's `Chaos` is a wrapper around an operation here (`Chaos::run`), not a `Policy`, because its error type is its own. The
distributed limiter and breaker write the same string formats as the Kotlin ones; that was checked against the Kotlin source and, for Redis, by `just interop-kotlin` against the published kit 0.11.7 (a Rust and a Kotlin process sharing one Redis).

## The per-variable lock: measured, left as it is

"Each variable has a short internal lock" is true, and a lock-free read was considered. Measured with 8 threads reading **one** variable (the worst case), per read: a read-only
transaction 1.9 µs; a bare `Mutex<Arc<u64>>` clone 0.76 µs; `arc_swap::ArcSwap::load_full` 0.29 µs; with one thread all of them are 7 ns and a transaction is 57 ns. A read-only
commit takes no lock at all, so the transaction's extra cost is cache-line traffic on the shared `Arc`s (the variable, its value), which a lock-free pointer does not remove: the
ceiling of the idea is about a quarter off one extreme benchmark. It would also add a dependency, and loom cannot model `arc-swap`, so the interleaving tests would no longer cover
the read path. Not done. What does help a hot read-mostly value is not putting it in a transaction (`TVar::read_atomic`) or giving each reader its own copy.

## Message passing between machines: church-actor

STM is in-process. For "many nodes, message passing" the answer is not a distributed STM (that is consensus, a different problem) but `church-actor`: an actor is one task
with a bounded mailbox, and a `Remote` is an actor on another node, reached over a `Transport` (in memory, or MQTT on `stem-mqtt-client`) with acknowledgements, resends on a
schedule and de-duplication. On top of that: questions across nodes, ordered delivery, a journal that carries undelivered messages over a restart, limits on what a peer can
make a node hold, and `Sealed`, which gives every node its own identity and seals frames with keys agreed by X25519 and ML-KEM-768 together. The mailbox was a transactional
queue at first and is a channel now (5 to 18 times faster); the STM is in the node's books, where several things change together. What it does not promise is in the crate
README.
