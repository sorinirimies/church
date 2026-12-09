# church-stm

```sh
cargo add church-stm
```

Software transactional memory for Rust: `TVar`, `atomically`, `retry` and `or_else`, for plain threads and for async code.

```rust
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
```

A transaction takes effect all at once or not at all, and never sees a state that did not exist. `retry` (and `check`) waits until a variable the transaction read changes;
`or_else` tries one transaction and, if it retries, another. The same transactions run in async code with `atomically(..).await`, without blocking the thread.

Included: `TMVar`, `TQueue`, `TBQueue` (bounded, with back-pressure), `TArray`, `TMap` and `TSet` (a variable per key, so transactions on different keys do not conflict), and `Counter`, `Gauge`, `StateMachine`, `Semaphore` and `RateWindow`, small structures whose operations take a `Tx` so they combine with each other and with your own variables in one
transaction. They are ports of the Kotlin helpers in [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit).

**Rules:** the closure may run several times and must have no effects of its own (no printing, no sending): do those after `atomically` returns.
**Cost:** a commit locks only the variables it writes, checks its reads and installs the writes (the scheme of TL2), so reads run in parallel and so do commits to different
variables; a commit never waits for a lock, so commits cannot deadlock. A transaction costs 8 to 25 times a short `Mutex` section: fine for control state, not for a hot loop.
**Waiting:** a transaction asleep in a `retry` is woken by the commit that changes a variable it read; when it wakes, finishes or is dropped (a cancelled task) it takes its
waker back from every variable it read. **Containers:** `TQueue` is two persistent lists (push and pop are constant time, nothing is copied, pushers do not conflict with poppers while the front has items).
`TMap` has one variable per key: reading or changing a key's value touches that key only. Which keys exist is kept in buckets (64 by default); adding or removing a
key copies its bucket's list of keys, not the values. Both are checked against `VecDeque` and `HashMap` by property tests.
**Checked** with stress tests, a model-based property test, a fuzz target and loom (exhaustive interleavings). `unsafe` is forbidden.

## License

MIT OR Apache-2.0, at your option.
