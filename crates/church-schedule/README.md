# church-schedule

```sh
cargo add church-schedule
```

Composable schedules and the retry and repeat runners built on them, for async Rust (tokio). A [`Schedule`] says how long to wait between rounds and when to stop; because
schedules combine, the many named variants of retrying (constant, Fibonacci, capped, jittered, conditional, with a time budget) are one idea, not a function each. Ported from the
retry and repeat functions of [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit), which are in turn wrappers over Arrow's `Schedule`.

```rust
# #[cfg(feature = "runners")]
# {
use church_schedule::{Schedule, retry};
use std::time::Duration;

# async fn demo() {
// exponential from 200 ms, each wait spread by 10 %, capped at 30 s, at most 5 retries
let schedule = Schedule::exponential(Duration::from_millis(200), 2.0)
    .capped(Duration::from_secs(30))
    .jittered(0.1)
    .take(5);

let reply = retry(&schedule, || async { fetch().await }).await;
# }
# async fn fetch() -> Result<String, std::io::Error> { Ok(String::new()) }
# }
```

`cargo run -p church-schedule --example backoff` prints what each schedule says.

| Schedule | Delays |
|---|---|
| `recurs(n)` | `n` rounds with no wait, then stop |
| `constant(d)`, `forever()` | `d`, `d`, ... / no wait, for ever |
| `linear(b)` | `b`, `2b`, `3b`, ... |
| `exponential(b, f)` | `b`, `b*f`, `b*f^2`, ... (a factor that is not a positive number counts as 1) |
| `fibonacci(b)` | `b`, `b`, `2b`, `3b`, `5b`, ... |

| Combinator | |
|---|---|
| `a.and(b)`, `a.or(b)` | both must continue (longer delay) / either may (shorter delay) |
| `take(n)`, `within(budget)` | at most `n` more rounds / at most this much waiting in total |
| `jittered(f)`, `jittered_seeded(f, seed)` | spread each delay by up to `f` either way; the seeded form repeats exactly |
| `full_jittered(..)`, `equal_jittered(..)` (each with `_seeded`) | a delay anywhere from 0 to itself; or half fixed and half random |
| `Schedule::decorrelated(base, cap)` (and `_seeded`) | each delay is random between `base` and three times the last, capped: the AWS "decorrelated jitter" |
| `capped(max)`, `map_delay(f)` | no delay above `max` / change every delay |
| `contramap(f)` | adapt a new input into the input this schedule understands |
| `while_input(p)`, `until_input(p)`, `delay_from_input(f)` | stop or choose the delay from what the last round produced (a server's `Retry-After`) |

| Runner | |
|---|---|
| `retry`, `retry_if`, `retry_or_else` | retry an operation that fails; return the last error, skip non-retryable errors, or fall back |
| `retry_with_sleep`, `retry_if_with_sleep`, `retry_or_else_with_sleep` | executor-neutral retry; caller supplies sleep, also in `no_std` |
| `repeat_with_sleep`, `repeat_while_with_sleep`, `repeat_until_with_sleep`, `repeat_or_else_with_sleep`, `repeat_with_deadline` | executor-neutral repeat; `repeat_with_deadline` checks its deadline future between repeats even with zero-delay sleeps, `repeat_while_with_sleep` collects |
| `Retrier::run_with_sleep`, `retry_with_history_and_clock`, `retry_stream_with_sleep` | caller-supplied timing, with `runners` / `stream` features |
| `retry_with_history` | every attempt with its duration, and the total time |
| `Retrier` | hooks: decide per error and per retry number, override the delay, observe each retry |
| `repeat`, `repeat_and_collect`, `repeat_while`, `repeat_until`, `repeat_or_else`, `repeat_with_timeout` | run again after a success: polling, collecting, giving up |

A schedule is a recipe with no state, so one value serves any number of runs (`start()` makes the state of one run). All arithmetic saturates: a huge factor or a long run cannot overflow
or panic. The random numbers for jitter come from a small built-in generator (no dependency); it is for spreading retries apart, not for anything that needs unpredictability.

`church-resilience`'s `Retry` policy is built on this crate.

## Timers for a state machine: `Deadlines`

`Deadlines<T>` is a set of timers that never reads a clock: it stores *when* things are due and says what is due *now*. You pass `now_ms` in (monotonic milliseconds, see `church-clock`), sleep until `next()` by whatever you have, and take what `pop_due(now_ms)` gives, in the order of the deadlines (ties in the order they were set). A timer can be cancelled or moved by its `TimerId`. `church-actor`'s delivery core runs its resends on it.

```rust
use church_schedule::Deadlines;

let mut timers = Deadlines::new();
let resend = timers.insert(250, "resend 7");
timers.insert(100, "ack overdue");
assert_eq!(timers.next(), Some(100));
assert_eq!(timers.pop_due(100), Some("ack overdue"));
assert_eq!(timers.pop_due(100), None); // nothing else is due yet
timers.cancel(resend);
assert!(timers.is_empty());
```

## Without the standard library

`default-features = false` gives `Schedule`, `Rng`, `Deadlines` and the sleep-injected retry and repeat runners, `no_std` (with `alloc`) and with no dependencies: for a sans-io state machine or a
microcontroller that asks a schedule how long to wait and keeps the time itself. Without a clock, `jittered` seeds from a counter and an address:
pass a seed from a hardware random source with `jittered_seeded` where runs must differ.

## License

MIT OR Apache-2.0, at your option.
