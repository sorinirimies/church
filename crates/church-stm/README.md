# church-stm

```sh
cargo add church-stm
```

Software transactional memory for Rust: `TVar`, `atomically`, `retry` and `or_else`, for plain threads and for async code.

```rust
# #[cfg(feature = "std")]
# {
use church_stm::{atomically_blocking, check, TVar};

let from = TVar::new(100);
let to = TVar::new(0);
atomically_blocking(|tx| {
    let balance = tx.read(&from)?;
    check(balance >= 30)?;        // wait until there is enough: no polling, no lock to order
    tx.write(&from, balance - 30);
    tx.modify(&to, |b| b + 30)?;   // both change together, or neither does
    Ok(())
});
# }
```

A transaction takes effect all at once or not at all, and never sees a state that did not exist. `retry` (and `check`) waits until a variable the transaction read changes;
`or_else` tries one transaction and, if it retries, another. The same transactions run in async code with `atomically(..).await`, without blocking the thread.

Included: `TMVar`, `TQueue`, `TChan` (a broadcast channel: every receiver gets every message), `TBQueue` (bounded, with back-pressure), `TArray`, `TMap` and `TSet` (a variable per key, so transactions on different keys do not conflict), and `Counter`, `Gauge`, `StateMachine`, `Semaphore` and `RateWindow`, small structures whose operations take a `Tx` so they combine with each other and with your own variables in one
transaction. They are ports of the Kotlin helpers in [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit).

**Rules:** the closure may run several times and must have no effects of its own (no printing, no sending): do those after `atomically` returns.
**Cost:** a commit locks only the variables it writes, checks its reads and installs the writes (the scheme of TL2), so reads run in parallel and so do commits to different
variables; a commit never waits for a lock, so commits cannot deadlock. A transaction costs 8 to 25 times a short `Mutex` section: fine for control state, not for a hot loop.
**Starvation protection with `std`:** a long read under a steady stream of writes would lose for ever (each write makes something it read too new: a scan of 10,000 keys
against four writers never finished). After 24 lost attempts a transaction runs its next attempt alone, with no commit beside it; that scan now takes 3 ms. This does not bound a transaction that waits in `retry` or whose closure does not finish. Ordinary
contention never gets there, and the benchmark numbers did not move.
**Message passing:** `TQueue` and `TBQueue` are mailboxes, `TChan` broadcasts. A receive is a transaction step, which a lock-free queue cannot give: take a message
*and* record that it was handled in one step, or wait on two mailboxes at once with `or_else`:

```rust
# #[cfg(feature = "std")]
# {
use church_stm::{TChan, TQueue, TVar, atomically_blocking};

let (orders, urgent) = (TChan::<u32>::new(), TQueue::<u32>::new());
let inbox = orders.subscribe();
let handled = TVar::new(0u32);
atomically_blocking(|tx| { orders.send(tx, 1)?; urgent.push(tx, 99) });

let next = atomically_blocking(|tx| {
    // the urgent queue first, else the next order; asleep until one of them has something
    let message = tx.or_else(|tx| urgent.pop(tx), |tx| inbox.recv(tx))?;
    tx.modify(&handled, |n| n + 1)?;   // taken and counted, or neither
    Ok(message)
});
assert_eq!(next, 99);
# }
```

**Waiting:** a transaction asleep in a `retry` is woken by the commit that changes a variable it read; when it wakes, finishes or is dropped (a cancelled task) it takes its
waker back from every variable it read. **Containers:** `TQueue` is two persistent lists (push and pop are constant time, nothing is copied, pushers do not conflict with poppers while the front has items).
`TMap` has one variable per key: reading or changing a key's value touches that key only. Which keys exist is kept in buckets (64 to start with, and the table doubles when a bucket fills up and the map holds more than two keys per bucket, so adding a key stays
cheap however big the map gets); adding or removing a key copies its bucket's list of keys, not the values. Both are checked against `VecDeque` and `HashMap` by property tests.
**Checked** with stress tests, a model-based property test, a fuzz target, bounded loom interleavings and sampled Shuttle schedules (`just shuttle`). Shuttle instruments the STM synchronization seam, but uses sequentially consistent atomics and a simplified gate; it does not cover weak memory or every production schedule. `unsafe` is forbidden.

## Waiting with a limit, and seeing the cost

`atomically_timeout(timer, f)` (async: any future is the timer) and `atomically_timeout_blocking(limit, f)` give up with `None` when a retry waits too long. A `Site` counts attempts, commits, conflicts, waits and runs alone for the transactions it runs, so you can see whether STM is the bottleneck. `cargo bench -p church-stm --bench uncontended` measures a transaction against a `Mutex` (machine busy, so ranges): reading one variable 27 to 31 ns against 4 ns, adding to one 64 to 76 ns against 4 ns, moving between two 130 to 145 ns against 8 ns. `modify_atomic`, `swap_atomic` and `write_atomic` skip the logs. `cargo bench -p church-stm --bench disjoint` shows what threads that share no variable still pay for: the clock.

## Without the standard library

`default-features = false` makes it `no_std` (with `alloc`), for chips with atomic compare-and-swap (ESP32-C6, S3, P4,
Cortex-M3 and up). `atomically` and `atomically_try` are futures for an executor such as Embassy; the containers, the helpers and the one-variable
shorthands (`write_atomic` and the like) all work. Not available: `atomically_blocking` (there are no threads to park); for a transaction that never waits, `atomically_now` runs it to its end on the
spot, with or without the standard library. Variables are guarded by spin
locks, and a transaction that keeps losing does not run alone: contention can starve it. Do not start a transaction in an interrupt that can preempt code holding an STM spin lock.

## License

MIT OR Apache-2.0, at your option.
