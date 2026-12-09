# Church

[![CI](https://github.com/sorinirimies/church/actions/workflows/ci.yml/badge.svg)](https://github.com/sorinirimies/church/actions/workflows/ci.yml)
[![Security](https://github.com/sorinirimies/church/actions/workflows/security.yml/badge.svg)](https://github.com/sorinirimies/church/actions/workflows/security.yml)
[![Fuzz](https://github.com/sorinirimies/church/actions/workflows/fuzz.yml/badge.svg)](https://github.com/sorinirimies/church/actions/workflows/fuzz.yml)
[![crates.io](https://img.shields.io/crates/v/church-stm.svg)](https://crates.io/crates/church-stm)
[![docs.rs](https://img.shields.io/docsrs/church-stm)](https://docs.rs/church-stm)

Building blocks for concurrent and distributed Rust, in the spirit of Alonzo Church's lambda calculus, of Haskell and of [Arrow](https://arrow-kt.io): small crates that
compose. One crate per idea, only where Rust does not already have a good answer.

| Crate | What it is |
|---|---|
| [`church-stm`](crates/church-stm) | Software transactional memory: shared state without locks in your code. `TVar`, `atomically`, `retry`, `or_else`, queues, a broadcast channel, a map and a set |
| [`church-actor`](crates/church-actor) | Actors, and message passing between nodes: at-least-once and ordered delivery, questions across nodes, a journal for restarts, frames sealed with post-quantum keys |
| [`church-resilience`](crates/church-resilience) | Bulkhead, circuit breakers, rate and adaptive limiters, time limiter, retry, hedging, failover, cache, composable as policies; TOML configuration, a `tower` layer, Redis |
| [`church-schedule`](crates/church-schedule) | Schedules as values (exponential, fibonacci, jitter, caps, `and`/`or`) and the retry and repeat runners on them |
| [`church-saga`](crates/church-saga) | Sagas: a typed chain of steps with compensations, undone newest first when a later step fails |

`church-resilience` is the Rust side of [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit); the two share state through one Redis.

## Install

```sh
cargo add church-stm           # no dependencies
cargo add church-actor         # church-stm, church-schedule, tokio
cargo add church-resilience    # church-stm, church-schedule, tokio
cargo add church-schedule      # tokio, for the waits
cargo add church-saga          # no dependencies
```

Features, all off by default:

| Crate | Feature | Adds |
|---|---|---|
| `church-actor` | `secure` | `Sealed`: per-node identities, frames encrypted with keys from X25519 and ML-KEM-768 together |
| `church-actor` | `mqtt` | `MqttTransport`: nodes talk through an MQTT broker, on [`stem-mqtt-client`](https://crates.io/crates/stem-mqtt-client) |
| `church-actor` | `auth` | `Authenticated`: one shared key, an HMAC tag on every frame |
| `church-resilience` | `config` | every pattern that has settings, by name, from a TOML file |
| `church-resilience` | `tower` | `PolicyLayer`: a policy or a chain of policies as a `tower::Layer` |
| `church-resilience` | `stream` | `through_policy`: a whole stream under a policy |
| `church-resilience` | `redis` | `RedisSharedStateStore`: the distributed limiter and breaker on a Redis server |
| `church-schedule` | `stream` | `retry_stream`: subscribe again when a stream yields an error |

Rust **1.90** or newer for `church-stm`, `church-schedule` and `church-saga`; **1.93** for `church-resilience` and `church-actor`. `unsafe` is forbidden in every crate.

## State without locks: `church-stm`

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

Async code uses `atomically(...).await`. The closure may run more than once and must not do anything that cannot be undone.

What it gives over a lock: several variables changing together with no lock order to get wrong, waiting on a condition without polling (`retry`), two operations composed
into one (`or_else`), no poisoning, and nothing held across an `.await`. What it costs: 8 to 25 times a short `Mutex` section. It is for the control state of a program
(admission, queues, routing tables, state machines), not for a hot inner loop.

**What it costs** (4,000 transfers between accounts, release build, one machine; `cargo bench -p church-stm`, medians):

| | 1 thread | 4 threads | 8 threads |
|---|---|---|---|
| 2 accounts (everyone fights): `church-stm` | 0.55 ms | 1.54 ms | 3.99 ms |
| same: [`async-stm`](https://crates.io/crates/async-stm) | 0.50 ms | 2.49 ms | 4.40 ms |
| same: one `Mutex` | 0.07 ms | 0.12 ms | 0.18 ms |
| 256 accounts (rarely collide): `church-stm` | 1.01 ms | 0.81 ms | 0.65 ms |
| same: `async-stm` | 0.91 ms | 0.73 ms | 1.11 ms |
| same: one `Mutex` | 0.07 ms | 0.13 ms | 0.19 ms |


## Messages between nodes: `church-actor`

```rust
use church_actor::{Actor, Context, Reply, spawn};

enum Msg { Add(u32), Total(Reply<u32>) }

#[derive(Default)]
struct Counter(u32);

impl Actor for Counter {
    type Message = Msg;
    async fn handle(&mut self, m: Msg, _: &Context<Msg>) {
        match m {
            Msg::Add(n) => self.0 += n,
            Msg::Total(reply) => { reply.send(self.0); }
        }
    }
}

let counter = spawn(Counter::default(), 64);
counter.addr().send(Msg::Add(2)).await?;
let total = counter.addr().ask(Msg::Total).await?;
```

The same actor is reachable from another machine: `node.expose("counter", &addr, codec)` there, `node.remote(&peer, "counter", codec)` here. Between nodes a message is
numbered, acknowledged, sent again until it is, and handed to the actor once; optionally in order, and kept in a journal across a restart. With the `secure` feature every
node has its own identity and frames are sealed with keys that need both an X25519 and an ML-KEM-768 secret to recover, with forward secrecy. What is and is not promised is spelled out in
[the crate's README](crates/church-actor).

## Calls that fail: `church-resilience`, `church-schedule`, `church-saga`

Every pattern is a `Policy`, and policies nest, outermost first:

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

In a `tower` stack (`axum`, `tonic`, `hyper`) the same chain is one layer: `ServiceBuilder::new().layer(PolicyLayer::new(policy))`.

A schedule is a value, so the variants of retrying are combinations and not a function each:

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

A saga undoes the steps that succeeded when a later one fails, newest first:

```rust
use church_saga::Saga;

let outcome = Saga::start("reserve stock", |qty: u32| async move { reserve(qty).await }, |id| async move { release(id).await })
    .then("charge card", |id| async move { charge(id).await }, |charge| async move { refund(charge).await })
    .then_irreversible("ship", |charge| async move { ship(charge).await })
    .run(3)
    .await;
```

Each crate has an example to run: `cargo run -p church-stm --example basic`, `-p church-actor --example two_nodes`, `-p church-resilience --example policies`,
`-p church-schedule --example backoff`, `-p church-saga --example checkout`.

## How it is checked

- **Tests:** unit, integration and doc tests for every crate; the examples in the crate READMEs are doc tests. Time is a hand-moved clock or paused tokio time, so no test
  sleeps to make time pass.
- **Coverage:** about **97 % of lines**; `just coverage-check` fails below 95 %.
- **Concurrency:** [loom](https://github.com/tokio-rs/loom) models explore every interleaving of the small cases of the STM core; a stress suite, a model-based property
  test and a fuzz target cover the rest. Every race that was found and fixed has a test that fails on the code before the fix.
- **Networks that misbehave:** the actor tests lose, repeat and split frames; the MQTT transport runs against a real broker (`stem-mqtt-broker`) in the test process; the
  Redis store runs against a real Redis in CI.
- **Safeguards switched off on purpose:** de-duplication, session checks, tag checks, each half of the hybrid key: each makes a test fail.
- **Kotlin:** `just interop-kotlin` runs a Rust and a Kotlin process against one Redis; each reads the other's rate limiter budget and breaker state. By hand, not in CI.
- **Gate:** formatting, clippy with `-D warnings`, rustdoc with warnings as errors, unused dependencies, `cargo audit` and `cargo deny`, on GitHub and Gitea.

## What is not claimed

- **Speed in a hot loop.** A transaction costs 8 to 25 times a short lock. The benchmarks are one machine, one workload each.
- **Reviewed cryptography.** `Sealed` uses the RustCrypto primitives (`ml-kem` is not audited); its composition (hybrid keys, forward secrecy per life of a node) has not
  been looked at by a cryptographer.
- **Exactly-once across restarts.** `church-actor` is at-least-once; handlers should be idempotent.
- **Scale across machines.** 2,000 nodes are tested in one process over an in-memory network, and 100 over real TCP connections to one broker; not thousands of machines.
- **Distributed transactions.** The STM is in-process; between nodes it is message passing.

Design notes, and how this relates to Arrow's STM and the Kotlin kit: [`docs/arrow-map.md`](docs/arrow-map.md).

## Development

```sh
just                  # list tasks
just check-all        # the quality gate: fmt, clippy, tests, docs, versions, nu tests
just coverage-check   # line coverage, fails below 95 % (cargo-llvm-cov)
just loom             # the STM core under every interleaving
just features         # every feature on its own (cargo-hack)
just test-redis       # the Redis store against a server in Docker
just interop-kotlin   # Rust and the Kotlin kit on one Redis (Docker, JDK, Gradle)
just fuzz-all         # every cargo-fuzz target (nightly)
just audit deny       # supply chain
cargo bench -p church-stm          # also -p church-resilience, -p church-actor
just release-all 0.2.0             # bump, changelog, tag, push to every remote → Release workflow
```

```
crates/     one crate per idea
fuzz/       cargo-fuzz targets (nightly)
interop/    the Kotlin half of the interop check
scripts/    all tooling, Nushell only, each script with tests in scripts/tests/
docs/       design notes
```

CI runs on GitHub and Gitea (a nu test keeps the two in sync): the gate, tests on macOS and Windows, MSRV, and nightlies for the lockfile, the supply chain and fuzzing.
Commits follow [Conventional Commits](https://www.conventionalcommits.org); `CHANGELOG.md` is generated by [git-cliff](https://git-cliff.org).

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work, as defined in the Apache-2.0 license, shall be dual
licensed as above, without any additional terms or conditions.
