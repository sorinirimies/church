# church-clock

```sh
cargo add church-clock
```

The one `Clock` of the church crates: **monotonic milliseconds since any fixed start**, passed in by the caller. `no_std`, no dependencies.

```rust
# #[cfg(feature = "std")]
# {
use church_clock::{Clock, ManualClock};

let clock = ManualClock::new();
let started = clock.now_ms();
clock.advance_ms(250); // a test moves time by hand: nothing sleeps
assert_eq!(clock.now_ms() - started, 250);
# }
```

- `church-seal` takes a `now_ms` (and `Channel::open_by` takes a `Clock`), `church-resilience` takes a `Clock`, `church-schedule`'s `Deadlines` takes a `now_ms`.
  They all mean this: never the wall clock, which jumps.
- `SystemClock` is the real one (`Instant`), `ManualClock` is for tests. Both need the default `std` feature; without it the crate provides `Clock` and `Deadline`, for a chip with its own timer.
- Part of [church](https://github.com/sorinirimies/church).

`just kani` checks `Deadline::is_expired` and `earlier` for every pair of `u64` millisecond readings, including equality. It does not check clock concurrency or duration arithmetic; see the [verification roadmap](../../docs/roadmap.md#verification).
