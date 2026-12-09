# Church

[![CI](https://github.com/sorinirimies/church/actions/workflows/ci.yml/badge.svg)](https://github.com/sorinirimies/church/actions/workflows/ci.yml)
[![Security](https://github.com/sorinirimies/church/actions/workflows/security.yml/badge.svg)](https://github.com/sorinirimies/church/actions/workflows/security.yml)
[![Fuzz](https://github.com/sorinirimies/church/actions/workflows/fuzz.yml/badge.svg)](https://github.com/sorinirimies/church/actions/workflows/fuzz.yml)
[![crates.io](https://img.shields.io/crates/v/church-stm.svg)](https://crates.io/crates/church-stm)
[![docs.rs](https://img.shields.io/docsrs/church-stm)](https://docs.rs/church-stm)

Functional building blocks for Rust, in the spirit of Alonzo Church's lambda calculus and of Haskell and [Arrow](https://arrow-kt.io): small crates that
compose. A workspace, one crate per idea, only where Rust does not already have a good answer.

| Crate | What it is | State |
|---|---|---|
| [`church-stm`](crates/church-stm) | Software transactional memory: `TVar`, `atomically`, `retry`, `or_else`, for threads and for async code; a counter, gauge, state machine, semaphore and rate window built on it | usable, 0.1 |
| [`church-resilience`](crates/church-resilience) | Bulkhead, adaptive limiter, rate limiter, circuit breaker (consecutive, sliding window, distributed), time limiter, retry with a budget, hedging, failover, cache, chaos, shared state across instances, streams, TOML configuration and a `tower` layer, composable as policies, on STM (the Rust side of [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit)) | usable, 0.1 |
| [`church-schedule`](crates/church-schedule) | Schedules as values (constant, linear, exponential, fibonacci, jitter, caps, `and`/`or`, `take`, `within`) and the retry and repeat runners built on them, plus `retry_stream` | usable, 0.1 |
| [`church-actor`](crates/church-actor) | Actors with a bounded mailbox, `ask` (local and across nodes), supervision, and message passing between nodes: at-least-once delivery with acknowledgements, resends and de-duplication over any transport | usable, 0.1 |
| [`church-saga`](crates/church-saga) | Sagas: a typed chain of steps with compensations, undone newest first when a later step fails | usable, 0.1 |

## Install

```
cargo add church-stm           # software transactional memory; no dependencies
cargo add church-resilience    # pulls in church-stm, church-schedule and tokio
cargo add church-schedule      # schedules, retry and repeat; tokio for the waits
cargo add church-saga          # no dependencies
```

Features, all off by default:

| Crate | Feature | Adds |
|---|---|---|
| `church-resilience` | `config` | every pattern that has settings, by name, from a TOML file (`ResilienceConfig`) |
| `church-resilience` | `tower` | `PolicyLayer`: a policy or a chain of policies as a `tower::Layer` |
| `church-resilience` | `stream` | `through_policy`: a whole stream under a policy |
| `church-resilience` | `redis` | `RedisSharedStateStore`: the distributed limiter and breaker on a Redis server |
| `church-schedule` | `stream` | `retry_stream`: subscribe again when a stream yields an error |

Rust **1.93** or newer for `church-resilience` (it composes generic async policies, which older compilers reject: rust-lang/rust#100013); **1.90** for `church-stm`, `church-schedule` and `church-saga`. `unsafe` is forbidden in every crate.
Licensed MIT OR Apache-2.0.

## `church-stm` in a minute

```rust
use church_stm::{atomically_blocking, check, TVar};

let from = TVar::new(100);
let to = TVar::new(0);
atomically_blocking(|tx| {
    let balance = tx.read(&from)?;
    check(balance >= 30)?;            // wait (without polling) until there is enough
    tx.write(&from, balance - 30);
    tx.modify(&to, |b| b + 30)?;       // both change together, or neither does
    Ok(())
});
```

Async code uses `atomically(...).await`; a waiting transaction does not block the thread. The closure may run more than once and must not do anything that cannot
be undone. More in [`crates/church-stm/examples`](crates/church-stm/examples) and on [docs.rs](https://docs.rs/church-stm).

**How it is checked:** unit and integration tests, a stress suite (conservation of money across many threads, an auditor that must never see a torn commit, exactly-once
delivery from a queue), a property test against a sequential model, a fuzz target, and [loom](https://github.com/tokio-rs/loom) models that explore **every** interleaving of the
small cases (`RUSTFLAGS="--cfg loom" cargo test -p church-stm --release --test loom`), including that a waiting transaction is never left asleep by a commit. Deliberately
breaking the wake-up makes loom report the deadlock.

**What it costs** (4,000 transfers between accounts, release build, one machine; `cargo bench -p church-stm`, medians):

| | 1 thread | 4 threads | 8 threads |
|---|---|---|---|
| 2 accounts (everyone fights): `church-stm` | 0.55 ms | 1.54 ms | 3.99 ms |
| same: [`async-stm`](https://crates.io/crates/async-stm) | 0.50 ms | 2.49 ms | 4.40 ms |
| same: one `Mutex` | 0.07 ms | 0.12 ms | 0.18 ms |
| 256 accounts (rarely collide): `church-stm` | 1.01 ms | 0.81 ms | 0.65 ms |
| same: `async-stm` | 0.91 ms | 0.73 ms | 1.11 ms |
| same: one `Mutex` | 0.07 ms | 0.13 ms | 0.19 ms |

(One run on a machine that was doing other work: read the ratios, not the last digit.) An STM transaction costs **8 to 25 times** what a short critical section under a `Mutex` does, because it keeps logs and validates. It earns that back when you need what a lock cannot give:
several variables changing together without ordering locks, waiting on a condition without polling (`retry`), and composing two operations into one (`or_else`). It is for the control
state of a program (admission, queues, state machines), **not** for a hot inner loop. Commits lock only the variables they write, so transactions on different variables run in parallel;
a commit never waits for a lock (it spins briefly, then runs again), so commits cannot deadlock. A transaction that stops waiting (woken, finished, or dropped by a cancelled
task) takes its waker back from every variable it read, so a variable that never changes does not collect the wakers of everything that ever waited next to it.
And every transaction ends: one that keeps losing to others (a long read under a stream of writes) runs its next attempt alone after 24 lost ones.

## The other crates in a minute

**`church-resilience`**: every pattern is a `Policy`, and policies nest. Outermost first: retry, circuit breaker, rate limiter, bulkhead.

```rust
use church_resilience::{
    Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, Policy, PolicyExt, Rejected, Retry, RetryConfig, system_clock,
};

let policy = Retry::new(RetryConfig::default())
    .then(CircuitBreaker::new(CircuitBreakerConfig::default(), system_clock()))
    .then(Bulkhead::new(BulkheadConfig::default()));

// your error goes in `Rejected::Failed`; the policies' own refusals are `Full`, `RateLimited`, `CircuitOpen` and `TimedOut`
let reply: Result<String, Rejected<std::io::Error>> =
    policy.execute(|| async { fetch().await.map_err(Rejected::Failed) }).await;
```

**`church-schedule`**: a schedule is a value, so the variants of retrying are combinations and not a function each.

```rust
use church_schedule::{Schedule, retry};
use std::time::Duration;

// exponential from 200 ms, capped at 30 s, each wait spread by 10 %, at most 5 retries
let schedule = Schedule::exponential(Duration::from_millis(200), 2.0)
    .capped(Duration::from_secs(30))
    .jittered(0.1)
    .take(5);
let reply = retry(&schedule, || async { fetch().await }).await;
```

**`church-saga`**: each step has a compensation; when a later step fails, the ones that succeeded are undone, newest first.

```rust
use church_saga::Saga;

let outcome = Saga::start("reserve stock", |qty: u32| async move { reserve(qty).await }, |id| async move { release(id).await })
    .then("charge card", |id| async move { charge(id).await }, |charge| async move { refund(charge).await })
    .then_irreversible("ship", |charge| async move { ship(charge).await })
    .run(3)
    .await;
// outcome.result, outcome.completed, outcome.compensated, outcome.compensation_failures
```

Each has an example to run (`cargo run -p church-actor --example two_nodes` too): `cargo run -p church-resilience --example policies`, `-p church-schedule --example backoff`, `-p church-saga --example checkout`
(and `-p church-stm --example basic`). In a `tower` stack (`axum`, `tonic`, `hyper`) the same chain is one layer, with the `tower` feature:

```rust
let service = tower::ServiceBuilder::new()
    .layer(church_resilience::PolicyLayer::new(policy))
    .service(client);
```

Each crate's README has the full list of what it holds: [stm](crates/church-stm), [resilience](crates/church-resilience), [schedule](crates/church-schedule),
[saga](crates/church-saga).

## How it is checked

- **Tests:** unit, integration and doc tests for every crate (the examples in the crate READMEs are doc tests, so they compile and run); the patterns are driven with a hand-moved clock (`ManualClock`) or paused tokio time, so no test sleeps
  to make time pass and the timing assertions are exact.
- **Coverage:** about **96 % of lines** (`cargo llvm-cov`); `just coverage-check` fails below 95 %. The few uncovered lines are branches that cannot be reached
  by construction (a variable of the wrong type under one id).
- **Concurrency:** stress tests, a model-based property test, a fuzz target, and [loom](https://github.com/tokio-rs/loom) models of the STM core that explore every interleaving of
  the small cases; deliberately breaking the wake-up or the read validation makes them fail. Races in the patterns (two callers and the last bulkhead slot, a trial call that
  outlives its half-open round, a cancelled cache load) each have a test that fails on the code before the fix.
- **Gate:** formatting, clippy with `-D warnings` and the `unwrap`/`missing_docs` lints, rustdoc with warnings as errors, unused dependencies, `cargo audit` and `cargo deny`, on GitHub
  and Gitea.
- **Measured, a little:** the STM benchmark is one workload on one machine. The resilience benchmarks give the fixed cost of one uncontended call through each pattern (0.1 to
  0.5 µs, about 1 µs for a chain of four) and the cost with eight tasks on one instance, where the STM shows for the patterns every call writes to; the bulkhead is a plain
  semaphore with atomic counts and costs what `tokio::sync::Semaphore` does ([numbers](crates/church-resilience/README.md)). Right for calls that take milliseconds, wrong for a hot loop.
- **Redis:** the Redis store is tested against a real server: a CI job on GitHub starts one in Docker (`just test-redis` does the same on a developer's machine), and without a
  server those tests skip themselves. It uses the Kotlin kit's key prefix, values and compare-and-set script, and reads values written in the Kotlin format; it was checked against the
  Kotlin kit 0.11.7 by `just interop-kotlin`: a Rust and a Kotlin process take turns on one Redis and each reads the other's rate limiter budget and breaker state (10 checks; needs Docker, a JDK and Gradle, so it is run by hand, not in CI). The Gitea workflows do not run it (their runners are containers without Docker access, unchecked).

Design notes, including how this relates to Arrow's STM and to the Kotlin kit: [`docs/arrow-map.md`](docs/arrow-map.md).

## Development

```sh
just              # list tasks
just check-all    # the quality gate: fmt, clippy, tests, versions, nu tests
just coverage-check   # line coverage, fails below 95 % (cargo-llvm-cov)
just loom         # the STM core under every interleaving
just features     # every feature on its own (cargo-hack)
cargo bench -p church-stm            # transfers against a Mutex and async-stm
cargo bench -p church-resilience     # the cost of a call through each pattern, alone and with eight callers
just test-redis   # the Redis store against a server in Docker
just fuzz-all     # every cargo-fuzz target (nightly)
just audit deny   # supply chain
just update-deps  # cargo update (+ fuzz/) → gate → commit → push
just release 0.2.0       # bump, changelog, tag, push → Release workflow
just release-all 0.2.0   # … to GitHub and Gitea
```

Layout:

```
crates/           one crate per idea (church-stm, ...)
fuzz/             cargo-fuzz targets (nightly), one per parser/decoder
scripts/          all tooling, Nushell only (justfile recipes run in nu too):
                  version, bump, release, remotes, CI helpers, quality gate —
                  each with tests in scripts/tests/
```

CI runs on GitHub **and** Gitea (a nu test keeps the two in sync): quality gate,
tests on macOS and Windows, MSRV, and three nightlies — lockfile
update + gate + push (GitHub 02:00, Gitea 02:30 UTC), `cargo audit` + `cargo deny`
(03:00), fuzzing every target (04:00). Dependabot keeps the GitHub actions current.
Commits follow [Conventional Commits](https://www.conventionalcommits.org);
`CHANGELOG.md` is generated by [git-cliff](https://git-cliff.org) — don't edit it by hand.

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work, as defined in the Apache-2.0 license, shall be dual
licensed as above, without any additional terms or conditions.
