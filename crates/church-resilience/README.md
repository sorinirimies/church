# church-resilience

```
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

`a.then(b)` runs the operation through `b`, which runs through `a`: the usual order, outermost first, is **retry, circuit breaker, rate limiter, bulkhead**, so a retry goes
back through the breaker (which can refuse it) and the bulkhead bounds concurrency on the real resource. The operation is any closure returning a future; its error type is yours.
A policy's own refusals are [`Rejected`] variants (`Full`, `RateLimited`, `CircuitOpen`, `TimedOut`) next to `Failed(your error)`.

| Pattern | What it does |
|---|---|
| `Bulkhead` | at most N calls at once, M waiting (a waiting call sleeps until a slot frees: an STM `retry`), the rest refused |
| `AdaptiveLimiter` | the concurrency limit grows on success and is cut on failure or slowness (additive increase, multiplicative decrease) |
| `RateLimiter` | token bucket; `refusing` returns `RateLimited`, `waiting` sleeps for a token |
| `CircuitBreaker` | opens after N failures in a row, lets a few trial calls through after a timeout, closes after enough successes |
| `TimeLimiter` | drops a call that takes too long |
| `Retry` + `RetryBudget` | exponential backoff; a shared budget stops retries from burying a struggling service |
| `SlidingWindowCircuitBreaker` | opens when the failure *rate* over the last N calls or the last T seconds is too high |
| `Hedge` | a second identical call after a delay; the first success wins (for idempotent reads) |
| `Failover` / `FailoverRegistry` | ordered providers, each behind its own breaker; open ones are skipped, a background probe heals back to the preferred one |
| `Cache` / `LoadingCache` | TTL, LRU/LFU/FIFO eviction, listeners, statistics, and single-flight loading (concurrent misses of one key run the loader once) |
| `Chaos` | injects latency and failures (seedable), to test everything above |
| `DistributedRateLimiter`, `DistributedCircuitBreaker` over a `SharedStateStore` | one budget and one breaker for every instance of a service; plug in Redis by implementing four methods |

Breakers also take **state listeners**, and `PolicyExt::execute_or_fallback` runs a fallback when the *policy* (not the operation) refuses.

Features (off by default): `stream` (`through_policy`: a whole stream under a policy), `config` (`ResilienceConfig::from_toml`: named breakers, bulkheads and limiters in a TOML file,
unknown keys refused).

Retry and repeat use [`church-schedule`](../church-schedule) (`Retry::with_schedule`, jitter on by default).

Only the operation's own failures (and timeouts) count against a breaker, a limiter or a retry; a refusal from another policy in the chain does not (a full bulkhead is not the
service failing). Time is a `Clock`, so tests move it by hand (`ManualClock`) instead of sleeping. A call dropped mid-way gives back its slot, trial or permit.

**Where STM is used and where it is not:** the state that must change together (the breaker's state, counters and trial slots; a bulkhead's active, waiting and counts) is one
transactional variable, so a decision and its effect are one step and two callers cannot both take the last slot. Hot counters that need no such guarantee would be plain
atomics; see [the benchmark in church-stm](../church-stm/README.md) for what a transaction costs. These patterns guard calls that take milliseconds, where that cost is invisible.

Not ported: `DispatcherBulkhead` (it bounds a JVM thread pool, which Rust has no equivalent of), the Java-style `fromProperties` (use TOML), and Kotlin Flow operators (use `through_policy` and `church_schedule::retry_stream` on any `Stream`).

Sagas are in [`church-saga`](../church-saga).

**Rust version:** 1.93 or newer. A policy is generic over the closure it runs and returns `impl Future + Send`, which older compilers cannot check when policies are composed
(rust-lang/rust#100013); 1.92 and below fail on it, 1.93 to 1.95 were each tested.

## License

MIT OR Apache-2.0, at your option.
