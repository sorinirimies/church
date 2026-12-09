# Church and Haskell: what maps to what

Most of what is in church was worked out in Haskell first. This page puts the two side by side: what each piece is called there, what it is called
here, and where the Rust version does something different and why.

On Arrow: [Arrow](https://arrow-kt.io) is the Kotlin library through which these ideas reached this project (`church-resilience` began as the Rust
side of [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit)). Arrow's STM is itself a port of Haskell's, so the map below
goes to the source. Arrow's `Schedule` comes from ZIO (Scala), not from Haskell; the closest Haskell relative is the `retry` package, and both are
named where they apply.

The Haskell column was written from the libraries' documentation and the STM papers, not by running Haskell code next to the Rust.

## Software transactional memory: `stm` and `church-stm`

The model is that of *Composable Memory Transactions* (Harris, Marlow, Peyton Jones, Herlihy, 2005): transactions that compose, block with `retry`
and choose with `orElse`.

| Haskell (`stm`, `Control.Concurrent.STM`) | church-stm | Note |
|---|---|---|
| `STM a` | a closure `Fn(&mut Tx) -> Stm<T>` | Rust has no monad to forbid effects: "no I/O inside" is a rule you keep, not one the types keep |
| `atomically :: STM a -> IO a` | `atomically(..).await`, `atomically_blocking(..)` | one for async code, one for threads |
| `TVar a`, `newTVar`, `readTVar`, `writeTVar` | `TVar<T>`, `TVar::new`, `tx.read`, `tx.write` | `T: Clone`: a read hands out a copy |
| `modifyTVar'`, `swapTVar` | `tx.modify`, `tx.swap` | |
| `readTVarIO` | `TVar::read_atomic` | also `write_atomic`, `modify_atomic`, `swap_atomic` |
| `retry` | `Abort::retry()`, returned with `?` | sleeps until a variable that was read changes |
| `check :: Bool -> STM ()` | `check(bool)?` | |
| `orElse` | `tx.or_else(first, second)` | the first branch's writes are dropped when it retries |
| `throwSTM` / an exception aborts | `atomically_try`: `Ok(Err(e))` drops the writes and returns `e` | errors are values here |
| `TMVar` | `TMVar` | |
| `TQueue` | `TQueue` | the same two-list queue |
| `TBQueue` | `TBQueue` | |
| `TChan`, `newBroadcastTChan`, `dupTChan` | `TChan`, `subscribe`, `TReceiver::fork` | the same linked list of variables |
| `TArray` | `TArray` | |
| `TSem` | `Semaphore` | |
| `StmContainers.Map` / `Set` (`stm-containers`) | `TMap`, `TSet` | there: a hash trie of variables; here: a variable per key and a bucket table that doubles |
| `registerDelay` | none | time is injected (`Clock`) or tokio's; pass the time in as a value |
| `unsafeIOToSTM` | none, on purpose | |

Also here, with no direct counterpart: `Counter`, `Gauge`, `StateMachine` and `RateWindow`, small helpers built on `TVar`.

### Where the implementation differs from GHC's

| | GHC | church-stm |
|---|---|---|
| What a read records | the value seen (compared by identity at commit) | the variable's version, against a global clock (the TL2 scheme) |
| An attempt that saw inconsistent state | can run for a while and is stopped when validation catches it | cannot happen: a read newer than the transaction's start aborts it at once |
| Commit | locks the variables it touched, validates, writes | locks only the variables it writes, never waits for a lock, validates reads, writes |
| A transaction that keeps losing | no guarantee: a long read under steady writes can starve | after 24 lost attempts it runs one attempt with no commit beside it, so it ends |
| A waiter that stops waiting | removed by the runtime | takes its waker back from every variable it read (woken, finished or dropped) |
| Checked by | decades of use | loom models of the small cases, a stress suite, a model-based property test, a fuzz target |

The per-variable lock was measured and left: with eight threads reading one variable a read-only transaction costs 1.9 µs, a bare
`Mutex<Arc<u64>>` clone 0.76 µs and a lock-free pointer 0.29 µs; with one thread a transaction is 57 ns. A read-only commit takes no lock, so the
extra cost is cache traffic on the shared pointers, which a lock-free read would not remove. For a hot read-mostly value, use `read_atomic` or give
each reader its own copy.

## Retrying: `retry` and `church-schedule`

| Haskell (`retry`, `Control.Retry`) | church-schedule | Note |
|---|---|---|
| `RetryPolicy` | `Schedule<I>` | a value that says how long to wait, or to stop |
| `constantDelay` | `Schedule::constant` | |
| `exponentialBackoff` | `Schedule::exponential` | the factor is a parameter here |
| `fibonacciBackoff` | `Schedule::fibonacci` | |
| `fullJitterBackoff` | `.jittered(f)` | jitter is a modifier of any schedule, seedable for tests |
| `limitRetries` | `.take(n)` | |
| `capDelay` | `.capped(d)` | |
| `limitRetriesByCumulativeDelay` | `.within(d)` | |
| `<>` (both policies must allow; the longer delay) | `.and(other)` | |
| no direct counterpart | `.or(other)`, `.while_input`, `.until_input` | from ZIO's `Schedule`, where a schedule also sees what it is fed |
| `retrying`, `recovering` | `retry`, `retry_if`, `Retrier` | |
| no direct counterpart | `repeat`, `repeat_until`, `repeat_while`, `retry_stream` | the same schedules, for doing something again on success |

## Actors: Cloud Haskell and `church-actor`

| Haskell (`distributed-process`) | church-actor | Note |
|---|---|---|
| `Process`, `spawnLocal` | `impl Actor`, `spawn` | one task and one bounded mailbox per actor |
| `ProcessId` | `Addr<M>` (local), `Remote` (another node) | typed: an address carries its message type |
| `send`, `expect` | `addr.send(..)`, `Actor::handle` | the mailbox is bounded: a full one makes the sender wait |
| `call` (`distributed-process-client-server`) | `addr.ask(..)`, `Asker::ask` | |
| supervisors (`distributed-process-supervisor`) | `spawn_supervised`, `Supervision` | restart from a factory, up to a limit |
| `Serializable` (`Binary` + `Typeable`) | `Codec<M>` | you choose the encoding: protobuf, JSON, anything |
| `network-transport` | `Transport` | in memory, MQTT, or your own |
| selective receive (`receiveWait` with matches) | none | an actor takes its messages in order |
| `link`, `monitor` | `ActorHandle::join`, `on_undelivered` | no links between actors on different nodes |

Delivery is where the two differ most. Cloud Haskell gives reliable, ordered delivery between two processes while their connection lasts, and says
nothing after it breaks. `church-actor` assumes the transport loses, repeats and reorders: every message is numbered, acknowledged, sent again until
it is, and handed to the actor once; ordered on request; kept in a journal across a restart if asked. It adds what Cloud Haskell leaves to the
network: limits on what a peer can make a node hold, and frames sealed per pair of nodes (`church-seal`).

## Resilience: `church-resilience`

Haskell has no single library for these; the patterns are older than both languages. Where there is a familiar Haskell tool, it is named.

| Pattern | In Haskell you would reach for | church-resilience |
|---|---|---|
| Composition | function composition: a policy is `IO a -> IO a` | `Policy`, `a.then(b)` |
| Time limit | `System.Timeout.timeout` | `TimeLimiter` |
| Bulkhead | `QSem` / `TSem` with `bracket_` | `Bulkhead` |
| Hedged request | `race` from `async` | `Hedge` |
| Retry with a budget | `retry`, and a counter of your own | `Retry`, `RetryBudget` |
| Rate limit | a token bucket in a `TVar` | `RateLimiter`, `DistributedRateLimiter` |
| Circuit breaker | a state machine in a `TVar` | `CircuitBreaker`, `SlidingWindowCircuitBreaker`, `DistributedCircuitBreaker` |
| Adaptive concurrency | no common library | `AdaptiveLimiter` |
| Failover, cache, fault injection | libraries of your choice | `Failover`, `Cache`, `Chaos` |

The circuit breakers and limiters keep their state in `church-stm` variables, which is the Haskell way of writing them: a decision and the change it
causes are one transaction. The bulkhead is the exception: it is a semaphore with atomic counters, because nothing else joins its decision and the
semaphore is about ten times faster when many callers meet.

### The Kotlin kit

`church-resilience` covers [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit), under Rust names:

| Kotlin kit | church |
|---|---|
| `Policy`, `a + b`, `Policy.identity` | `Policy`, `a.then(b)`, `Identity` |
| `Policy.combine(vararg)` | `DynPolicy::combine` |
| `x.asPolicy()` | not needed: each pattern is a `Policy` |
| `retryPolicy`, `retryIfPolicy`, `hedgePolicy` | `Retry`, `Retry::execute_if`, `Hedge` |
| `SlidingWindowRateLimiter` | `SlidingWindowRateLimiter` |
| listeners on the bulkhead, the rate limiter and the time limiter | `policy.observed(..)`, on any policy |
| `ParallelSagaCoordinator` | `church_saga::run_all` |

Left out on purpose: `DispatcherBulkhead` (it bounds a JVM dispatcher), `ResilienceConfig.fromProperties` (the TOML reader replaces it, and refuses
unknown keys), the `Flow` operators (any `Stream` works with `through_policy` and `retry_stream`), and the config builders (Rust has struct update
syntax). `Chaos` wraps an operation here instead of being a policy. This table was made by comparing the public classes of the kit with the Rust
crates; the Kotlin tests were not read in full, so edge cases may differ. The distributed limiter and breaker write the same values as the Kotlin
ones: `just interop-kotlin` runs a Rust and a Kotlin process against one Redis, and each reads the other's state.

## A secure channel: `church-seal`

No Haskell ancestor: its relatives are the Noise protocols and the Signal ratchet. What it shares with the rest of church is the shape: a value with
no input or output, turned by pure-looking steps (`seal`, `open`) that say what to send, so the effects stay with the caller.

## Sagas: `church-saga`

Sagas come from databases (Garcia-Molina and Salem, 1987), not from Haskell. The closest Haskell habit is `bracket` and `ResourceT`: acquire, use,
and release in reverse order whatever happens. A saga is that idea with one difference: the "release" (a compensation) runs only when a later step
fails. In `church-saga` the chain is typed, so each step receives what the one before produced.

## What Rust could not take over

- **Purity in the types.** `STM a` cannot do I/O; a Rust closure can. The rule is documented and the tests run closures many times, but the compiler
  does not enforce it.
- **Laziness and cheap immutable values.** A `TVar` read clones. Large values belong behind an `Arc`, or split over several variables.
- **Type classes.** There is no `Monad` or `Monoid` here; composition is by methods (`then`, `and`, `or`), one per kind of thing.
- **A runtime that knows about transactions.** GHC's scheduler and collector take part in its STM. Here everything is a library on atomics and short
  locks, which is why waiters clean up after themselves and starvation needed its own mechanism.
