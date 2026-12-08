# church-stm

```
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

Included: `TMVar`, `TQueue`, `TBQueue` (bounded, with back-pressure), `TArray`, `TMap` and `TSet` (bucketed, so different keys rarely conflict), and `Counter`, `Gauge`, `StateMachine`, `Semaphore` and `RateWindow`, small structures whose operations take a `Tx` so they combine with each other and with your own variables in one
transaction. They are ports of the Kotlin helpers in [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit).

**Rules:** the closure may run several times and must have no effects of its own (no printing, no sending): do those after `atomically` returns.
**Cost:** validated commits are installed one at a time under a lock (the scheme of TL2); reads run in parallel. Fine for control state, not for a hot loop.
**Checked** with stress tests, a model-based property test, a fuzz target and loom (exhaustive interleavings). `unsafe` is forbidden.

## License

MIT OR Apache-2.0, at your option.
