<p align="center"><img src="assets/church.svg" width="96" height="96" alt=""></p>

<h1 align="center">Church</h1>

<p align="center"><b>Small, composable building blocks for concurrent and distributed Rust.</b><br>
Shared state without locks, actors that talk across machines, and calls that survive failure.</p>

<p align="center">
<a href="https://github.com/sorinirimies/church/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/sorinirimies/church/actions/workflows/ci.yml/badge.svg"></a>
<a href="https://github.com/sorinirimies/church/actions/workflows/security.yml"><img alt="Security" src="https://github.com/sorinirimies/church/actions/workflows/security.yml/badge.svg"></a>
<a href="https://github.com/sorinirimies/church/actions/workflows/fuzz.yml"><img alt="Fuzz" src="https://github.com/sorinirimies/church/actions/workflows/fuzz.yml/badge.svg"></a>
<a href="https://crates.io/crates/church-stm"><img alt="crates.io" src="https://img.shields.io/crates/v/church-stm.svg"></a>
<a href="https://docs.rs/church-stm"><img alt="docs.rs" src="https://img.shields.io/docsrs/church-stm"></a>
<a href="https://crates.io/users/sorinirimies"><img alt="downloads" src="https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fchurch%2Fbadges%2Fdownloads.json"></a>
<img alt="unsafe forbidden" src="https://img.shields.io/badge/unsafe-forbidden-success.svg">
<img alt="license" src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg">
</p>

Named for Alonzo Church, whose lambda calculus is where composing small functions into large ones began. The crates follow that idea, as Haskell
does: values that describe what should happen, combined with a few operators, with the effects at the edge.

## The crates

| Crate | Use it when | In one line |
|---|---|---|
| [`church-stm`](crates/church-stm) | several pieces of shared state must change together | Software transactional memory: `TVar`, `atomically`, `retry`, `or_else`, queues, a broadcast channel, a map and a set |
| [`church-actor`](crates/church-actor) | work is done by independent parts that send each other messages, on one machine or many | Actors with supervision; between nodes, delivery that is acknowledged, resent and de-duplicated, ordered on request, sealed with post-quantum keys |
| [`church-seal`](crates/church-seal) | bytes cross something you do not trust | A secure channel between named peers with no I/O of its own: identities, hybrid post-quantum keys, a key per message, no replays |
| [`church-resilience`](crates/church-resilience) | you call something that can be slow, overloaded or down | Bulkhead, circuit breakers, rate and adaptive limiters, time limiter, retry, hedging, failover and cache, composed as policies |
| [`church-schedule`](crates/church-schedule) | something must be tried again, or repeated | Schedules as values (exponential, fibonacci, jitter, caps, `and`/`or`) and the runners that follow them |
| [`church-saga`](crates/church-saga) | a sequence of steps must be undone when a later one fails | A typed chain of steps with compensations, undone newest first; a dry-run `plan()`; durable sagas that resume after a crash |
| [`church-clock`](crates/church-clock) | code that keeps time must be tested without waiting | The one `Clock` trait of the others: monotonic milliseconds, passed in; a real clock and a hand-moved one |
| [`church-sim`](crates/church-sim) | you want to see how delivery behaves on a bad network | A deterministic simulation of the delivery core: virtual time, loss, repeats, delay, bandwidth, partitions, crashes, from one seed |

Each crate stands alone: take one, or all eight.

### Which one for which problem

| You have this problem | Reach for | And mind |
|---|---|---|
| Two or more variables must change together, or a task must wait until a condition on them holds | `church-stm`: `atomically`, `retry` | 0.14 µs a transaction: for control state, not a hot loop; a transaction may run many times, so no effects in it |
| A transaction that waits must give up after a while; you want to see where STM is the bottleneck | `atomically_timeout`, `Site` (counts attempts, conflicts, waits) | the timer is yours, so there is no runtime to pick |
| State that is owned by one task and talked to by messages | `church-actor`: `spawn`, `ask` | 0.12 µs a message; a crash restarts the actor by a `RestartPolicy`, and a `Group` can restart or stop its members together |
| Messages between machines that must arrive once and in order, over MQTT or UDP | `church-actor`: `Node`, `UdpTransport`, `MqttTransport` | delivery is at-least-once, so make handlers idempotent; 6 µs on an in-memory network |
| A node must know that another is there | `Node::monitor` | a cut network looks the same as a crash |
| The same, and the traffic must be secret and authentic | `church-seal` under it (`Sealed`) | hybrid X25519 + ML-KEM-768 handshake; 49 bytes overhead per data frame; not independently audited |
| A peer is open to strangers | `Settings::exposed()`, `max_hellos_per_window`, `silent_rekey_ms`, `expose_if` | the budget is spent only by genuine hellos; the preset answers nothing it does not know |
| A call may be slow, overloaded or down | `church-resilience`: breaker, bulkhead, limiters, retry, hedge | one call through a policy is 0.1 to 0.5 µs; a chain of four is 1.1 µs |
| Something must be tried again | `church-schedule` | `Schedule` is a value: exponential, jitter (symmetric, full, equal, decorrelated), caps |
| A state machine needs timers but must not read a clock | `Deadlines` and `church-clock` | `now_ms` is monotonic, never the wall clock |
| Several steps across services, undone if one fails | `church-saga`: `Saga` | `plan()` to show it first, `run_guarded` against a cancelled future, `DurableSaga` to survive a crash (steps must be idempotent) |
| A registry that must survive a restart | `DurableMap` | damage is reported, never silent (`recovery()`, `open_strict`) |
| You want to know how it behaves on a bad network | `church-sim` | it simulates the delivery core, not `Node` or a real transport |

## Install

```sh
cargo add church-stm           # no dependencies
cargo add church-actor         # needs tokio
cargo add church-seal          # no runtime, no I/O
cargo add church-resilience    # tokio by default
cargo add church-schedule      # tokio by default, for the waits
cargo add church-saga          # no dependencies
```

**By default every crate is the full standard-library build**, with tokio where it is used. Nothing below changes that unless you ask for it.

<details>
<summary><b>Optional features</b></summary>

| Crate | Feature | Default | Adds |
|---|---|---|---|
| all but `church-saga` and `church-actor` | `std` | on | the standard library; off means `no_std` (below) |
| `church-resilience` | `tokio` | on | tokio's timer, set for you; `Failover::start_health_probing` |
| `church-schedule` | `runners` | on | `retry`, `repeat` and the other tokio runners |
| `church-actor` | `secure` | off | `Sealed`: every frame between two nodes through a [`church-seal`](crates/church-seal) channel |
| `church-actor` | `mqtt` | off | `MqttTransport`: nodes talk through an MQTT broker, over TCP or TLS ([`stem-mqtt-client`](https://crates.io/crates/stem-mqtt-client)) |
| `church-actor` | `auth` | off | `Authenticated`: one shared key, an HMAC tag on every frame |
| `church-resilience` | `config` | off | every pattern that has settings, by name, from a TOML file |
| `church-resilience` | `tower` | off | `PolicyLayer`: a policy, or a chain of them, as a `tower::Layer` |
| `church-resilience` | `stream` | off | `through_policy`: a whole stream under a policy |
| `church-resilience` | `redis` | off | `RedisSharedStateStore`: one rate limit and one breaker for a whole fleet |
| `church-schedule` | `stream` | off | `retry_stream`: subscribe again when a stream yields an error |

</details>

**Rust:** 1.90 or newer for every crate but one: `church-clock`, `church-stm`, `church-schedule`, `church-saga`, `church-seal`, `church-actor` and `church-sim`. `church-resilience` needs 1.93 (a compiler limit in its generic async policies, measured in `docs/roadmap.md`).

### Three ways to build

| You run on | Write | You get |
|---|---|---|
| tokio, with the standard library | nothing: the defaults | everything, as always |
| another executor (smol, async-std, glommio) | `church-resilience = { version = "…", default-features = false, features = ["std"] }` | every policy; call `set_timer` once at start-up with your executor's sleep. Tested on smol |
| a microcontroller (`no_std` + `alloc`) | `default-features = false` on the crate | see the table below |

### Without the standard library

Five crates run on a microcontroller (`no_std` with `alloc`: a global allocator is needed). Each becomes `no_std` only when its default features are
turned off:

| Crate | In `Cargo.toml` | What you get | Chips |
|---|---|---|---|
| `church-seal` | `default-features = false` | everything; give it a random generator (`Channel::with`) and a starting hello number (`numbering_hellos_from`, from a counter you keep) | any, ESP32-C3 included |
| `church-saga` | as it is | everything | any |
| `church-stm` | `default-features = false` | `atomically` as a future for an executor such as Embassy, `atomically_now` for a transaction that never waits, the containers and helpers; not `atomically_blocking` (no threads to park) | with atomic compare-and-swap: ESP32-C6, S3, P4, Cortex-M3 and up |
| `church-schedule` | `default-features = false` | `Schedule`, `Rng`, `Deadlines` and sleep-injected retry and repeat; not the tokio runners | as church-stm |
| `church-resilience` | `default-features = false` | every policy (retry, breakers, limiters, bulkhead, time limiter, hedge, failover, cache); give it a timer with `set_timer` (Embassy's `Timer::after`), and `system_clock()` reads that timer. Not: the TOML config, `tower`, `stream`, Redis, the wall clock | as church-stm |

`church-actor` needs tokio and the standard library: each actor and each message in flight is a task. Its delivery is to become a state machine
first, then it can follow (see the [roadmap](docs/roadmap.md)).

Every no_std crate is built for a RISC-V and an ARM microcontroller in the quality gate (`scripts/ci/no_std.nu`), church-seal and church-saga also
for a chip without atomics, and the no_std builds of church-stm, church-seal and church-resilience run their own tests on the host. They have not
been run on hardware yet.

## Upgrading sealed peers from 0.8

Upgrade both ends together. The key schedule and resumption frames changed; establish fresh sessions instead of restoring older roots. For opt-in resumption, use one protected checkpoint for replay counters and roots. See the [seal README](crates/church-seal/README.md).

## Release compatibility

- **Default features never lose anything.** A minor release may add a feature, or move something behind one that is on by default.
- **`default-features = false` can mean less over time.** church-stm (0.7) and church-resilience (0.8) became `no_std` without their defaults; if you
  had turned the defaults off before, add `features = ["std"]` (and `"tokio"` for church-resilience) to keep what you had.
- **Wire formats** (church-seal, church-actor) may change in a minor release before 1.0, and the changelog says so. Peers on different minor versions
  may not talk.
- **Minimum Rust** may rise in a minor release, never in a patch.

## A taste of each

### `church-stm`: state that changes together

```rust
use church_stm::{atomically_blocking, check, TVar};

let from = TVar::new(100);
let to = TVar::new(0);

atomically_blocking(|tx| {
    let balance = tx.read(&from)?;
    check(balance >= 30)?;             // sleeps until there is enough, no polling
    tx.write(&from, balance - 30);
    tx.modify(&to, |b| b + 30)?;        // both change, or neither does
    Ok(())
});
```

No lock order to get wrong, no poisoning, nothing held across an `.await`, and two operations compose into one with `or_else`. Async code uses
`atomically(...).await`. The closure may run more than once, so it must do nothing that cannot be undone.

### `church-actor`: messages, here and across machines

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

The same actor answers from another machine: `node.expose("counter", &addr, codec)` there, `node.remote(&peer, "counter", codec)` here. Between nodes
every message is numbered, acknowledged, sent again until it is, and handed to the actor once.

### `church-seal`: bytes nobody else can read, forge or replay

```rust
use church_seal::{Channel, Identity};

let mut alice = Channel::new("alice", Identity::generate());
alice.trust("bob", &bob_public);                 // bob's public identity, from your configuration

let out = alice.seal("bob", b"the launch code"); // frames to send, over anything
let got = alice.open("bob", &frame, now_ms);     // a frame that arrived: the message, or a handshake reply to send back
```

No sockets, no runtime, no clock: it turns bytes into bytes, so it works through an MQTT broker, over UDP, or in a file. Keys come from X25519
**and** ML-KEM-768 together, every message has a key of its own, and a message opens once.

### `church-resilience`: calls that fail

```rust
use church_resilience::{
    Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, Policy, PolicyExt, Rejected, Retry, RetryConfig, system_clock,
};

// outermost first: a retry goes back through the breaker; the bulkhead bounds what reaches the service
let policy = Retry::new(RetryConfig::default())
    .then(CircuitBreaker::new(CircuitBreakerConfig::default(), system_clock()))
    .then(Bulkhead::new(BulkheadConfig::default()));

let reply: Result<String, Rejected<std::io::Error>> =
    policy.execute(|| async { fetch().await.map_err(Rejected::Failed) }).await;
```

Your error arrives as `Rejected::Failed`; a policy turning the call away is `Full`, `RateLimited`, `CircuitOpen` or `TimedOut`. A chain can also be
built from a list at run time (`DynPolicy::combine`), watched (`policy.observed(..)`), and in a `tower` stack (`axum`, `tonic`, `hyper`) it is one
layer: `PolicyLayer::new(policy)`.

### `church-schedule`: when to try again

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

### `church-saga`: undo what was done

```rust
use church_saga::Saga;

let outcome = Saga::start("reserve stock", |qty: u32| async move { reserve(qty).await }, |id| async move { release(id).await })
    .then("charge card", |id| async move { charge(id).await }, |charge| async move { refund(charge).await })
    .then_irreversible("ship", |charge| async move { ship(charge).await })
    .run(3)
    .await;
// if shipping fails: the card is refunded, then the stock released
```

Every crate has an example to run:

```sh
cargo run -p church-stm --example basic
cargo run -p church-actor --example two_nodes
cargo run -p church-resilience --example policies
cargo run -p church-schedule --example backoff
cargo run -p church-saga --example checkout
```

## What it costs

Measured on one machine, release builds, medians. Read the ratios, not the last digit.

| | Cost | Next to |
|---|---|---|
| An STM transaction | 0.14 µs | 0.017 µs for a short `Mutex` section: **8 to 25 times** |
| A message into an actor | 0.12 µs | 0.07 µs through a bare tokio `mpsc` |
| A message between two nodes (numbered, acknowledged, de-duplicated) | 6 µs | an in-memory network; a real one costs more |
| Sealing and opening a message of 1 400 bytes | 5.5 µs, 49 bytes on the wire | 1.9 µs for a bare ChaCha20-Poly1305 encryption; a handshake (once per pair of peers) is 0.7 ms and about 9 kB |
| One call through a policy | 0.1 to 0.5 µs | 1.1 µs for a chain of four |
| A bulkhead with eight callers at once | about a tokio `Semaphore` | which is what it is built on |

The STM is for the control state of a program (admission, queues, routing tables, state machines), not for a hot inner loop. Details and the
benchmarks: [stm](crates/church-stm), [actor](crates/church-actor), [resilience](crates/church-resilience).

## How it is checked

| | |
|---|---|
| **Tests** | Unit, integration and doc tests in every crate; the examples in the crate READMEs are doc tests. Time is a hand-moved clock or paused tokio time: no test sleeps to make time pass |
| **Coverage** | About **95.5 % of lines**; the gate fails below 95 % |
| **Interleavings** | [loom](https://github.com/tokio-rs/loom) explores every ordering of the small cases of the STM core; a stress suite, a model-based property test and a fuzz target cover the rest |
| **Together** | `church-integration` (not published) uses the crates as a program would: a checkout saga over actors on three nodes behind retry, time limit and a breaker per service, through a network that loses frames; a sealed fleet through a real MQTT broker while an eavesdropper subscribed to everything reads nothing; `church-seal` over real UDP sockets (a moved peer, forged-source reflection, a restart); eight actors moving money in one `TMap` while an auditor never sees it half moved; a durable saga whose steps are remote asks, cut off at every event and finished by the next life; a circuit breaker and a monitor agreeing on one clock that a node is gone; a hello flood on real UDP that cannot lock a real peer out; the simulation and a real `Node` doing the same thing to the millisecond; a registry and a saga log after a power cut. The gate fails when a published crate is in no integration test |
| **Fuzzing** | four targets, run nightly: STM transaction scripts, `church-seal` fed arbitrary and altered frames, the actor wire decoder, and the resilience TOML configuration |
| **Mutation testing** | `cargo mutants` runs nightly on `church-seal` and `church-stm`, and on every new module before it ships: a mutant that survives is a missing test, or an equivalent change written down with its reason |
| **Specification** | `docs/church-seal-spec.md` and a file of test vectors: a whole seal session, byte for byte, which a test checks, and the formulas of the document recomputed in tests from a real session's keys |
| **Minimum Rust** | Every crate but `church-resilience` is checked on 1.90 in CI (`church-resilience` needs 1.93); Windows runs the whole suite |
| **Bad networks** | The actor tests lose, repeat and split frames. The MQTT transport runs against a real broker, a broker restart included. The Redis store runs against a real Redis in CI |
| **Safeguards switched off** | De-duplication, session checks, tag checks, each half of the hybrid key, the key chain, forgetting the handshake secrets: each, removed on purpose, makes a test fail |
| **Regressions** | Every race or lost message that was found has a test that fails on the code before the fix |
| **Kotlin** | A Rust and a Kotlin process on one Redis read each other's rate limit and breaker state (`just interop-kotlin`, by hand) |
| **Supply chain** | `cargo audit`, `cargo deny`, unused-dependency checks, secret scanning, an SBOM, and `cargo vet` (what is audited and what is only exempted: `ml-kem` is exempted, not reviewed), on GitHub and Gitea. Dependency bumps merge by themselves when every check is green |

## What is not claimed

- **Speed in a hot loop.** A transaction costs many times a lock. The benchmarks are one machine and one workload each.
- **Reviewed cryptography.** `church-seal` is built from the RustCrypto primitives (`ml-kem` is not audited), and its composition has not been read
  by a cryptographer; the protocol is written down in `docs/church-seal-spec.md`, but that has not been reviewed either, and no second implementation has been checked against its test vectors. It does not recover by itself after a peer's memory was copied.
- **Exactly-once across restarts.** Between nodes delivery is at-least-once; handlers should be idempotent.
- **Scale across machines.** 2,000 nodes are tested in one process, and 100 over real TCP connections to one broker. Thousands of machines are not.
- **Distributed transactions.** The STM lives in one process. Between nodes it is message passing: nothing here makes two machines agree.

## Where it came from

Haskell, mostly. `church-stm` is the STM of *Composable Memory Transactions*: `TVar`, `retry`, `orElse`, `TQueue` and `TChan` are the same ideas
under nearly the same names. Schedules follow Haskell's `retry` package and ZIO's `Schedule`; the actors owe a debt to Cloud Haskell and Erlang.
`church-resilience` began as the Rust side of [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit), a Kotlin library on
[Arrow](https://arrow-kt.io), which carried these ideas from Haskell to Kotlin first; the two share rate limits and breaker state through one Redis.

What maps to what, and where Rust does it differently: [`docs/haskell-map.md`](docs/haskell-map.md). What may come next: [`docs/roadmap.md`](docs/roadmap.md).

## Development

```sh
just                  # list tasks
just check-all        # the quality gate: fmt, clippy, tests, docs, versions, script tests
just coverage-check   # isolated line coverage, fails below 95 % (also enforced in Linux CI)
just loom             # the STM core under every interleaving
just features         # every feature on its own
just test-redis       # the Redis store against a server in Docker
just fuzz-all         # every fuzz target (nightly)
just audit deny       # supply chain
just release-all X.Y.Z    # bump, changelog, tag, push everywhere; the Release workflow publishes
```

```
crates/     one crate per idea
fuzz/       cargo-fuzz targets (14: frames, seal input and resumption, saved state, durable files, delivery core, STM model, schedule and deadline arithmetic, config)
interop/    the Kotlin half of the interop check
scripts/    all tooling, Nushell only, each script with tests
docs/       design notes
```

CI runs on GitHub and Gitea, kept in step by a test: the gate, tests on macOS and Windows, both minimum Rust versions, and nightlies for the
lockfile, the supply chain and fuzzing. Commits follow [Conventional Commits](https://www.conventionalcommits.org); the changelog is generated by
[git-cliff](https://git-cliff.org).

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work, as defined in the Apache-2.0 license, shall be dual
licensed as above, without any additional terms or conditions.
