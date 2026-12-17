# church-resilience

```sh
cargo add church-resilience
```

Composable resilience for async Rust, built on software transactional memory ([`church-stm`](../church-stm)): bulkhead, adaptive limiter, rate limiter, circuit breaker,
time limiter, retry with a budget, hedged requests, failover, cache, chaos and shared state. Ported from [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit).

```rust
use church_resilience::{Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, Policy, PolicyExt, Rejected, Retry, RetryConfig, system_clock};

# async fn demo() {
let policy = Retry::new(RetryConfig::default())
    .then(CircuitBreaker::new(CircuitBreakerConfig::default(), system_clock()))
    .then(Bulkhead::new(BulkheadConfig::default()));

let reply: Result<String, Rejected<std::io::Error>> = policy.execute(|| async { fetch().await.map_err(Rejected::Failed) }).await;
# }
# async fn fetch() -> Result<String, std::io::Error> { Ok(String::new()) }
```

`cargo run -p church-resilience --example policies` shows a flaky service behind this chain.

**More ways to compose:**

| | |
|---|---|
| `a.then(b)` | `a` around `b`, checked and inlined at compile time |
| `DynPolicy::combine([a.boxed(), b.boxed()])` | the same chain from a list, when what is in it is decided at run time (a configuration file) |
| `policy.observed(\|outcome, took\| ..)` | a listener on any policy or chain: how each call ended and how long it took |
| `retry.execute_if(\|e\| e.is_transient(), op)` | retry only the errors that waiting can fix |
| `retry.execute_until(\|v\| v.is_ready(), op)` | retry an answer that is not good enough yet (a pending job, an empty page); the last one is returned when retries run out |
| `policy.execute_or_fallback(op, fallback)` | something else when the policy turns the call away |
| `Identity` | the policy that does nothing |

`a.then(b)` runs the operation through `b`, which runs through `a`: the usual order, outermost first, is **retry, circuit breaker, rate limiter, bulkhead**, so a retry goes
back through the breaker (which can refuse it) and the bulkhead bounds concurrency on the real resource. The operation is any closure returning a future; its error type is yours.
A policy's own refusals are [`Rejected`] variants (`Full`, `RateLimited`, `CircuitOpen`, `TimedOut`) next to `Failed(your error)`.

| Pattern | What it does |
|---|---|
| `Bulkhead` | at most N calls at once, M waiting (a waiting call sleeps until a slot frees: an STM `retry`), the rest refused |
| `AdaptiveLimiter` | the concurrency limit grows on success and is cut on failure or slowness (additive increase, multiplicative decrease); a call refused by another policy changes nothing |
| `RateLimiter` | token bucket; `refusing` returns `RateLimited`, `waiting` sleeps for a token |
| `CircuitBreaker` | opens after N failures in a row, lets a few trial calls through after a timeout, closes after enough successes |
| `TimeLimiter` | drops a call that takes too long |
| `Retry` + `RetryBudget` | exponential backoff; a shared budget stops retries from burying a struggling service |
| `SlidingWindowRateLimiter` | at most N calls in **any** stretch of the window (refusing or waiting) |
| `SlidingWindowCircuitBreaker` | opens when the failure *rate* over the last N calls is too high |
| `breaker.slow_calls_fail(limit)` | on either breaker: a call that took `limit` or longer counts as a failure even when it succeeded |
| `Hedge` | a second identical call after a delay; the first success wins (for idempotent reads) |
| `Failover` / `FailoverRegistry` | ordered providers, each behind its own breaker; open ones are skipped, a background probe heals back to the preferred one |
| `Cache` / `LoadingCache` | TTL, LRU/LFU/FIFO eviction, listeners, statistics, and single-flight loading (concurrent misses share a load while the value remains cached) |
| `Chaos` | injects latency and failures (seedable), to test everything above |
| `DistributedRateLimiter`, `DistributedCircuitBreaker` over a `SharedStateStore` | one budget and one breaker for every instance of a service; `RedisSharedStateStore` (feature `redis`) or your own store in four methods |

Breakers also take **state listeners**, and `PolicyExt::execute_or_fallback` runs a fallback when the *policy* (not the operation) refuses.

## Metrics, deadlines and reload

- `policy.metered("name", metrics)` reports each outcome to a `Metrics` implementation (`RecordingMetrics` for tests); `report_bulkhead`, `report_circuit_breaker`, `report_rate_limiter`, `report_time_limiter` and `report_cache` sample the state of a policy.
- `DeadlineLimit` and `Retry::execute_by(deadline, &clock, op)` stop work when a `church_clock::Deadline` has passed, whatever the retries would do.
- `ConfigHandle` loads a TOML file, and `reload` / `reload_if_changed` / `watch` swap in a new configuration: policies that did not change keep their state, and a file that does not parse keeps the old one and counts a failure.

## Runtimes

`with_timer(timer)` overrides the process-wide timer on `TimeLimiter`, `DeadlineLimit`, `Retry`, `Bulkhead`, `RateLimiter`, `SlidingWindowRateLimiter`, `Chaos` and `Observed`. `Hedge::with_timer` returns a `TimedHedge` (so `Hedge` stays `Copy`); `health_probing_with_timer` injects a probe timer. Clones retain their timer. For deadlines, rate limiters and probes, advance the supplied clock and timer consistently. The no_std default system clock still reads the global timer.

Policies need two things from an async runtime: to sleep, and to know how much time has passed. Everything else is runtime-neutral: the bulkhead uses
smol's `async-lock` semaphore; the cache uses a synchronous mutex and `async-lock` for single-flight loads.

- **tokio** (the `tokio` feature, on by default): nothing to do, tokio's timer is used.
- **Another executor** (`default-features = false, features = ["std"]`): implement `Timer` (two methods: `sleep` and `now`) on its timer and call
  `set_timer` once at start-up. `Failover::health_probing` gives the probing loop as a future to run where you like.
- **No standard library** (`default-features = false`): the same, with the chip's timer (Embassy's `Timer::after`), and
  `system_clock()` reads that timer. Listeners must not panic there (nothing catches it). Not available: the TOML configuration, `tower`, `stream`,
  Redis and the wall clock (`epoch_clock`).

## Features

All off by default.

**`config`**: every pattern that has settings, by name, in a TOML file, so an operator tunes them without a rebuild. Every key is optional (the pattern's default), a
misspelt key is an error, durations are `"250ms"`, `"1.5s"`, `"2m"`, `"1h"`.

```toml
[circuit_breakers.payments]
failure_threshold = 3
reset_timeout = "10s"

[sliding_window_circuit_breakers.search]
window_size = 50
failure_rate_threshold = 0.4

[bulkheads.db]
max_concurrent = 8
max_wait = "500ms"

[adaptive_limiters.db]
initial_limit = 10
latency_threshold = "250ms"

[rate_limiters.api]
per_second = 50
burst = 100
wait = true              # sleep for a token instead of refusing

[time_limiters.search]
timeout = "2s"

[retries.payments]
retries = 4
base = "100ms"

[hedges.search]
delay = "80ms"
```

```rust,no_run
# #[cfg(feature = "config")]
# fn demo() -> Result<(), Box<dyn std::error::Error>> {
# use church_resilience::{PolicyExt, ResilienceConfig};
let patterns = ResilienceConfig::from_file("resilience.toml")?.build();
let policy = patterns.retry("payments")?.clone().then(patterns.circuit_breaker("payments")?.clone());
# Ok(())
# }
```

**`tower`**: `PolicyLayer` puts any policy, or a chain of them, into a `tower` stack (`axum`, `tonic`, `hyper`). The service's error `E` becomes `Rejected<E>`; the
service and the request must be `Clone`, because a retry or a hedge calls again.

```rust,no_run
# #[cfg(feature = "tower")]
# {
# use church_resilience::{Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, PolicyExt, PolicyLayer, Retry, RetryConfig, system_clock};
# use tower::{ServiceBuilder, service_fn};
# let retry = Retry::new(RetryConfig::default());
# let breaker = CircuitBreaker::new(CircuitBreakerConfig::default(), system_clock());
# let bulkhead = Bulkhead::new(BulkheadConfig::default());
# let client = service_fn(|request: String| async move { Ok::<_, String>(request) });
let service = ServiceBuilder::new()
    .layer(PolicyLayer::new(retry.then(breaker).then(bulkhead)))
    .service(client);
# }
```

**`redis`**: `RedisSharedStateStore`, a `SharedStateStore` on a Redis server, so `DistributedRateLimiter` and `DistributedCircuitBreaker` share one budget and one
breaker across every instance. The same key prefix (`arrow-resilience:`), values and compare-and-set script as the Kotlin kit, so a Rust and a Kotlin service can share
one Redis. `with_ttl` lets unused keys expire. Tested against a real server with `just test-redis`.

```rust,no_run
# #[cfg(feature = "redis")]
# async fn demo() -> Result<(), Box<dyn std::error::Error>> {
# use church_resilience::{DistributedRateLimiter, RedisSharedStateStore};
# use std::{sync::Arc, time::Duration};
let store = Arc::new(RedisSharedStateStore::connect("redis://127.0.0.1/").await?);
let limiter = DistributedRateLimiter::new(store, "search", 100, Duration::from_secs(1));   // 100 a second for the whole fleet
# Ok(())
# }
```

**`stream`**: `through_policy` runs a whole stream under a policy (a breaker admits the subscription and counts an error as a failure; a bulkhead holds its slot until the
stream ends).

Retry and repeat use [`church-schedule`](../church-schedule) (`Retry::with_schedule`, jitter on by default).

Only the operation's own failures (and timeouts) count against a breaker, a limiter or a retry; a refusal from another policy in the chain does not (a full bulkhead is not the
service failing). Time is a `Clock`, so tests move it by hand (`ManualClock`) instead of sleeping; under tokio's paused time use `tokio_clock()`, which moves with tokio's timers (the system clock does not). A call dropped mid-way gives back its slot, trial or permit.

Edges that are decided, and tested:

- **Bulkhead:** everyone in line counts towards the limit, so with `max_waiting = 0` callers racing for the last slot are refused, never queued.
- **Breakers:** a trial call belongs to the half-open round it was admitted in; one that finishes after the breaker opened and went half open again (or was reset) decides
  nothing and frees no slot. A call through a closed, healthy breaker only reads its state, so such calls do not contend with each other.
- **Rate limiter:** a call that waits for its token is one request in the statistics, and not a refusal.
- **Hedge:** the next attempt starts one `delay` after the previous one started; an attempt failing in between does not push it back (if none is left running it starts at once).
- **Cache:** a load that is dropped hands over to the next caller waiting on the same key and leaves nothing behind when there is none. If a joined value expires or is removed before a follower checks it, the follower joins a replacement flight; if every replacement disappears immediately, followers can each load in turn. TTL zero is clamped to 1 ms; choose a TTL long enough for followers to observe the value. Finding an expired entry is a look
  at the oldest one, not a walk over the cache. An abstract loom model checks the clock/lock ordering and age index (not the production cache or loader):
  `RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=2 cargo test -p church-resilience --release --test loom_cache`.
- **Adaptive limiter:** only what the dependency did moves the limit; a call turned away by a breaker or a bulkhead further in gives its slot back and leaves the limit alone.
- **Distributed breaker and limiter:** a counter of any size in the store (another writer, a corrupt value) saturates instead of overflowing.

**What a policy costs** (one call of an operation that answers at once, one thread, nobody else calling; `cargo bench -p church-resilience`, medians, one machine):

| | per call |
|---|---|
| retry | 0.10 µs |
| rate limiter, circuit breaker, time limiter | 0.2 µs |
| adaptive limiter, sliding-window breaker, bulkhead | 0.4 to 0.5 µs |
| retry + breaker + rate limiter + bulkhead | 1.1 µs |

That is the fixed cost with no contention, next to calls that take milliseconds.

**With many callers on one instance** (8 tasks on 8 threads, 1 000 calls each, the operation only yields; `--bench contention`):

| | per call |
|---|---|
| no policy | 0.12 µs |
| circuit breaker, every call succeeds (calls only read its state) | 0.5 µs |
| `tokio::sync::Semaphore` with 4 slots, for comparison | 0.55 µs |
| circuit breaker, 1 call in 10 fails | 1 µs |
| rate limiter | 2.4 µs |
| sliding-window breaker, 1 call in 10 fails | 3.9 µs |
| bulkhead, 4 slots with callers queueing (a semaphore and atomics) | 0.5 µs |
| breaker + rate limiter + bulkhead | 3.5 µs (the rate limiter and the breaker write) |

Here the STM shows, for the patterns that need it. A pattern that every call writes to (a rate limiter's tokens, a breaker's failure count) makes the callers' transactions conflict and
run again. The bulkhead used to be one of them and cost ten times a semaphore; it is now an `async_lock::Semaphore` with atomic counts, because nothing else joins its decision, and
it costs what the semaphore costs. A healthy breaker is as cheap as that because its calls only read. For calls to a network service this is noise; do not put a pattern around
something that takes a microsecond.

**Where locks are used:** the cache keeps its entries behind a short synchronous mutex (never held across an await), and the `tower` adapter keeps a per-call template behind
an uncontended mutex. The bulkhead uses a semaphore; its admission counts are atomic.
**Where STM is used and where it is not:** the state that must change together (the breaker's state, counters and trial slots) is one
transactional variable, so a decision and its effect are one step and two callers cannot both take the last slot. Hot counters that need no such guarantee would be plain
atomics; see [the benchmark in church-stm](../church-stm/README.md) for what a transaction costs. These patterns guard calls that take milliseconds, where that cost is invisible.

Not ported: `DispatcherBulkhead` (it bounds a JVM thread pool, which Rust has no equivalent of), the Java-style `fromProperties` (use TOML), and Kotlin Flow operators (use `through_policy` and `church_schedule::retry_stream` on any `Stream`).

Sagas are in [`church-saga`](../church-saga).

**Rust version:** 1.90 or newer. A policy is generic over the closure it runs and returns `impl Future + Send`; rustc 1.90 and 1.91 cannot check an `async` block that awaits
such a future in a generic function (rust-lang/rust#100013). So `Then`, `Observed`, `execute_or_fallback`, `through_policy` and `PolicyLayer` box the inner policy's future: each
such call allocates once, and the futures stay `Send`. Tested on 1.90 (default, `--all-features` and `--no-default-features`); `--locked` checks pass there too.

## License

MIT OR Apache-2.0, at your option.
