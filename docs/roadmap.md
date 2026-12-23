# Roadmap

Church [0.11.1](https://github.com/sorinirimies/church/releases/tag/v0.11.1) ships eight crates. This page records open work and earlier milestones; shipped behavior is documented in the crate READMEs.

## 1. Small, closes real gaps (the 0.7 list; what is struck through shipped in 0.7 or 0.8, the rest is still open)

| Item | Crate | Why now |
|---|---|---|
| ~~A persistence trait for channel state (hello numbers first), instead of `hellos_seen_from` / `remember_hellos_from` by hand~~ done (`StateStore`, `FileStateStore`, `Channel::export_state` / `import_state`, `Sealed::with_store`) | seal | Noren measured the restart gap: one replay answered and the attacker's address adopted |
| ~~An injectable hello-number source (wall clock by default, a stored counter on devices)~~ done (`Channel::numbering_hellos_from`; with `std` the default is microseconds since 1970) | seal | A device with a clock far behind is locked out: 5 of 5 attempts refused |
| ~~`Identity::derive(label)`: labelled sub-identities from one seed (HKDF)~~ done (`Identity::derive`, HKDF-SHA256, salt `church-seal v2 derive`) | seal | One stored secret, separate keys per protocol |
| ~~A sans-io deadline set: key to deadline, `next_due()`, `take_due(now)`~~ done (`church_schedule::Deadlines`: `insert`, `after`, `cancel`, `reschedule`, `pop_due(now_ms)`, `next`; the delivery core runs on it) | schedule | Every state machine hand-writes it; Noren's `next_wake` is one |
| ~~Decorrelated and full jitter (today only a symmetric spread)~~ done (`full_jittered`, `equal_jittered`, `Schedule::decorrelated`, each with a seeded form) | schedule | Standard backoff variants, small |
| ~~A timeout on a waiting transaction (`atomically` with a deadline)~~ done (`atomically_timeout`, `atomically_timeout_blocking`) | stm | Not present: today it takes a `TVar` set by a timer and `or_else` |
| ~~Abort and retry counters per transaction site~~ done (`Site` and `SiteStats`) | stm | Lets a user see when STM is the bottleneck |
| ~~A rollback guard for a dropped saga (`run_detached`, or spawn the compensations on drop)~~ done (`Saga::run_guarded` and `Rollback`) | saga | The one footgun the README warns about |
| ~~Per-step timeout and a retry schedule for compensations~~ done (`church_saga::retried` and `bounded`: the sleep and the timer are given, so the crate stays `no_std`) | saga | Today: "wrap them yourself" |
| ~~Which crate for which problem, cost tables side by side~~ done (the README has a problem-first table next to the costs table) | README | Half there |

## 2. The larger mechanisms (0.8: all done except the resilience MSRV, which is a compiler limit)

| Item | Crate | Note |
|---|---|---|
| ~~The reliable-delivery core as a sans-io state machine (numbering, acks, resend, dedupe, ordering), `Node` wrapped around it~~ done (`church_actor::delivery::Core`; `Node` runs on it) | actor | The most reusable part; lets Noren carry control messages on its own datagrams |
| ~~`Segmented<T>`: a transport adapter that splits frames to an MTU~~ done, with `UdpTransport` and `Segmented::pacing` | actor | UDP, LoRa, BLE |
| ~~Watching a remote node (monitors): "tell me when X stops answering"~~ done (`Node::monitor`) | actor | The missing half of supervision across machines |
| ~~Timers in actors (`send_after`, `every`, cancellable), on church-schedule~~ done (`Context::send_after`, `send_interval`) | actor | Every actor reinvents it |
| ~~Supervision strategies (one, all, escalate) with a backoff schedule; a poison-message limit and a dead-letter handler~~ done (`RestartPolicy`: backoff, window, healthy period, crash hook; `Group` (one-for-all, escalate), `Guard` with dead letters) | actor | Today: a count and a fixed delay; the crashing message is lost |
| ~~Journal group commit (one flush per batch)~~ done (`FileJournal` shares a flush between overlapping writers) | actor | `sync` is a flush per message today |
| ~~A shared test harness crate: deterministic network (loss, reorder, delay, bandwidth), virtual clock, seeded faults~~ done (`church-sim`: for the delivery core; `Node` and a real transport are still tested with `MemoryNetwork` and church-integration) | new | `MemoryNetwork` and church-integration are most of it |
| ~~Durable sagas: progress in a journal, compensations resumed after a crash~~ done (`DurableSaga`, `SagaLog`, `FileSagaLog`) | saga | The property a saga exists for |
| ~~MSRV 1.90 for church-resilience and church-actor~~ done | resilience, actor | `church-actor`, `church-sim` and `church-resilience` declare 1.90, and CI checks all three on 1.90. The failure was a compiler limit (rust-lang/rust#100013) in five generic call sites: the policy composition (`Then`, `Observed`, `execute_or_fallback`), `through_policy` and `PolicyLayer`, plus a benchmark. Each now boxes the inner policy's future where it is awaited (`boxed_execute`), so no signature changed and the `Policy` trait is as before; the cost is one allocation per such call. The compiler fix had landed in 1.92, not 1.93 as this row and the README said. [Design note](design/resilience-msrv-190.md) |

## Verification

`just kani` runs Kani 0.68.0 separately from the quality gate, with a two-minute limit per harness. Actor checks cover `Frame::decode` on inputs up to 32 bytes, CRC32C against a bit-at-a-time reference up to 8 bytes and single-bit detection for 1–2 bytes, partial 1–3-byte journal headers, and each bit of the first checksum byte in one fixed 17-byte CRC delete record. The delivery window arithmetic is checked for floors, sequences and counts 0–7, not the set, session or protocol. Clock deadline comparison and `earlier` cover all `u64` pairs. Schedule's capped linear delay covers the first two attempts with arbitrary `u32` millisecond bases and caps. Saga checks framing at every cut of a five-byte body and four-byte checksum, one-bit changes to a one-byte CRC input, and each bit of the first checksum byte of a fixed 13-byte record. Seal checks byte-layout parsers on buffers up to 40 bytes and one fixed 2304-byte offer with up to 40 answer bytes. Each file has a deliberate-bug sanity harness.

`just shuttle` samples interleavings through the STM synchronization seam for paired commits, retry/wakeup and fast-path contention. Its sequentially consistent atomics and simplified gate do not cover weak memory or every production schedule. `just verus` proves properties of the extracted production actor receiver-window helper assuming `floor < u64::MAX`; callers and the full protocol are not verified. See [the Verus check](../checks/verus/README.md) for setup and scope. Further crate coverage remains future work.

These are bounded checks, not proofs of protocols, cryptography, all parser inputs, storage, concurrent execution, or behavior beyond the stated bounds. The earlier journal proof over all bits and both formats timed out; the narrower checksum-byte proof excludes other bytes, bodies, lengths and legacy checksums. A saga replay proof over all bits of a fixed record and a two-timer `Deadlines` ordering proof (even with deadlines 0–1) both exceeded two minutes and were dropped. Torn saga framing is checked without replay, event parsing or filesystem operations. Earlier full-delivery and DurableMap replay attempts stalled in collection paths; timer ordering, arbitrary saga bit flips, general journal corruption, delivery invariants and arbitrary-attempt schedule arithmetic remain unchecked. DurableMap's 32-bit offset boundary is instead covered by a host unit test simulating a 32-bit maximum; no actual 32-bit replay was run. STM's atomic global clock is covered by loom for small concurrent cases.

Next steps:

1. Expand bounded parser and arithmetic checks, and investigate solver-friendly seams for delivery and timer state without replacing the real implementation with a toy.
2. Model the church-seal protocol in Tamarin or ProVerif; this does not replace cryptographic review.
3. Model delivery in TLA+ or Stateright, including loss, duplicates, sessions and liveness assumptions.
4. Consider Verus for one small kernel only if a stronger unbounded argument is wanted.

## Design notes for the open items

- [docs/design/stm-lazy-clock.md](design/stm-lazy-clock.md): TL2 GV5/GV6 for church-stm: options, the memory-ordering argument, the loom model, the benchmark gates, and a measured spike.
- [docs/design/seal-pq-hello-auth.md](design/seal-pq-hello-auth.md): post-quantum hello authentication without a pre-shared key: tag keys from the answered offer (no extra bytes), an optional stateless KEM challenge, wire changes, downgrade analysis, vectors.
- [docs/design/resilience-msrv-190.md](design/resilience-msrv-190.md): church-resilience on Rust 1.90: the failing sites, the experiments, an additive fix and a breaking fallback.

## Composition and cancellation follow-up

- `run_guarded` hands off compensations not yet started even when cancelled during rollback; the running action or compensation cannot be recovered and needs reconciliation. Completed irreversible steps are no longer reported as compensated.
- `Schedule::contramap` adapts inputs. Sleep-injected retry and repeat runners include conditional, fallback, polling and deadline variants (`repeat_while_with_sleep` also collects). `Retrier::run_with_sleep`, `retry_with_history_and_clock` and `retry_stream_with_sleep` accept caller timing, though their existing feature flags still include Tokio. Deterministic schedule and policy composition have law tests.
- `TimeLimiter`, `DeadlineLimit`, `Retry`, `Bulkhead`, `RateLimiter`, `SlidingWindowRateLimiter`, `Hedge`, `Chaos` and `Observed` accept per-instance timers; `health_probing_with_timer` injects one into failover probes. Clocks used by deadlines, rate limiters and probes must advance with their timers. `Hedge::with_timer` returns `TimedHedge` to preserve `Hedge: Copy`. The no_std default system clock still uses the global timer.
- `run_all_guarded` hands each unfinished saga's pending compensations to a callback on batch cancellation. `sim_breaker` exercises a reproducible partition and circuit-breaker recovery together; the simulation still drives only the delivery core, not actual actor tasks. No resource or validation crate was added without a demonstrated consumer.
- Verification: `just check-all`, `just loom`, `just features`, Redis and Kotlin interop tests, and both workspace MSRV checks passed. `just coverage-check` passes at 96.67% using a fresh temporary target; stale test binaries in the shared target made earlier reports read 80.49%. The coverage runner isolates and cleans its build target without lowering the 95% threshold.
- The timer changes shipped in 0.10.0 remove `UnwindSafe`/`RefUnwindSafe` from `Bulkhead`, `TimeLimiter` and `Observed`. The 0.9.0 saga fix already stops counting completed irreversible steps as compensated.

## Quality gate follow-up

- Executor-neutral repeat checks its deadline between runs even if sleep finishes immediately. Token-bucket refusal skips wait calculation; waiting saturates millisecond delays that exceed `u64::MAX`.
- The no_std gate lints and runs the executor-neutral runner suite with defaults disabled. Linux CI runs the isolated 95% line coverage check after the main gate.

## 3. Later, each its own piece of work

| Item | Note |
|---|---|
| ~~**A written church-seal specification with test vectors**~~ done (`docs/church-seal-spec.md` and `crates/church-seal/tests/vectors.json`) | The precondition for the data plane, for an audit, and for a Kotlin or Swift peer. Highest value of everything here, but it is writing, not code |
| ~~Session resumption for church-seal (export, import, skip the 9 kB handshake)~~ done (`Settings::resume`, `export_sessions` / `import_sessions`, `Sealed::with_checkpoint_store`; spec section 6A) | Phones and microcontrollers. Needs care: exported state is a key |
| ~~Automatic rekey when sealed frames go unanswered (`Sealed` or `Node`)~~ done (`Settings::silent_rekey_ms`, `Channel::seal_at` / `wants_rekey` / `rekey_at`; `Sealed` does it itself; on in `Settings::exposed()` at 10 s) | seal / actor | An exposed peer (`Settings::exposed()`) does not answer frames under unknown keys, so a peer that holds keys the other side dropped (after a storm of its own rekeys, or a restart of the other side) retries into silence until someone calls `rekey`. Found by `church-integration/tests/hello_flood_udp.rs`, which does the rekey by hand |
| Post-quantum hello authentication without a pre-shared key | A KEM-based tag costs a round trip or a larger hello; design first. Analysed in the spec (section 6A): what a holder of the classical key can and cannot do is tested; the KEM-based tag itself is **not built**: it needs a protocol decision, not code. Options, wire format, downgrade analysis and a plan: [docs/design/seal-pq-hello-auth.md](design/seal-pq-hello-auth.md) (design only) |
| ~~Persisted receiver de-duplication in church-actor~~ done (`DedupeStore`, `FileDedupeStore`, `NodeConfig::dedupe_store`) | Narrows "make handlers idempotent"; cannot remove it (handing over and recording are two steps) |
| ~~Deadline propagation through policies and across nodes~~ done (`church_clock::Deadline`, `DeadlineLimit`, `Retry::execute_by`, `Asker::ask_by`, `Reply::deadline`; additive, not breaking: the budget rides a second route) | Needs a context type threaded through `Policy` and the wire: a breaking change |
| ~~Metrics through a trait; hot reload of the TOML configuration~~ done (`Metrics`, `PolicyExt::metered`, `report_*`; `ConfigHandle` for hot reload) | Small each, low urgency |
| ~~Routers and pools; several transports with failover; codec versioning~~ done (`Pool`, `RemotePool`, `Failover`, `Versioned`) | Built on top, by users first |
| ~~Binary node ids~~ done (`NodeId::from_fingerprint`: 26 characters; the cost is 10 bytes per UDP datagram, none in a frame, so `NodeId` stays a string) | `NodeId` from a fingerprint already works as a string; revisit if it costs |
| ~~A faster STM path (read-only fast path, fewer allocations)~~ done (sorted logs searched in order up to 16 entries, no per-commit lock list: then one visit to a variable for lock and check, a real one-variable commit (also behind `modify_atomic` / `swap_atomic` / `write_atomic`), logs inline in the transaction, and the gate's counter spread over 64 cache lines. Uncontended, before to after: read one 53 to 27-31 ns, add to one 130 to 64-76 ns, read four 165 to 69-84 ns, move between two 207 to 130-145 ns; a `Mutex` is 4 to 8 ns, so the gap is 8 to 20x. With threads that share nothing, `modify_atomic` at 16 threads went from about 18 ms to 7 ms. **Not done:** the global clock is still one counter every write commit bumps (the remaining cost at many threads); a lazier clock (TL2 GV5/GV6) is possible but needs its own correctness argument and loom model. `benches/uncontended.rs`, `benches/disjoint.rs`). A spike measured the lazier clock: see [docs/design/stm-lazy-clock.md](design/stm-lazy-clock.md) (lazy only for blind one-variable commits is about 3x better at 16 threads; for full transactions it is slower) | Noren measured about 50x a `Mutex` uncontended; worth a profile before promising anything |
| Parallel saga steps; a blocking saga | `run_all` covers independent sagas; left for a user on purpose: no design without a case |

## Done since this was written

- `no_std` (with `alloc`) for church-stm, church-schedule, church-saga and church-seal (0.7).
- church-resilience without tokio (`tokio` is a default feature; any executor through `set_timer`), and `no_std` (0.8).
- `DurableSaga` with `SagaLog` / `FileSagaLog`, journal group commit, `church-sim`, `cargo vet` (non-blocking), `#[non_exhaustive]` on `RemoteAskError`, `NodeStats`, `PeerState`, `Event`, `Exit`, `Crash` (0.8).
- `church-clock` (the one `Clock`), `Deadlines` in church-schedule, the sans-io delivery core, monitors, actor timers and restart policies, `expose_if` / `expose_ask_if`, `DurableMap`, `UdpTransport` and `Segmented`, `Saga::plan` (0.8).

## Recovery review follow-up

- Durable replay rejects duplicate step names and incompatible event histories before effects. An uncertain forward log write pauses without rollback and reports completed effects; restore the log and reconcile before resuming.
- The delivery driver cannot drain ACKs from a pending dedupe save. Resends below one millisecond take one tick; the end of the clock cannot requeue a due timer forever. These paths have direct regression tests, including the `Node` driver running concurrently with a paused save.
- `church-seal` 0.10 added atomic checkpoints, identity-bound roots, directional authentication keys, fresh resumption inputs from both peers, and a per-direction message cap. Upgrade peers together and establish fresh sessions. The resumption fuzz harness checks both directions before restart and advances time between retries.
- Seal now supports opt-in traffic-key and root expiry and bounded silence-recovery backoff. Keep formal protocol modeling, independent interoperability vectors, and review of the exact implementation on the [verification track](church-seal-v3.md).

## Durability and hot-path follow-up

- Done: sync journal replacements and saga repairs; surface skipped malformed journal records; bound retained ordered frames by bytes; stop cloning the retained Seal receive map. The delivery-core and Seal open-only benchmarks measure those paths separately from Tokio and sealing.
- Done: opt-in single-sender dedupe persistence with retry on the sender's next frame; cached resend encoding with a patched low-water mark; indexed saga reads and CRC32C for new saga records (legacy FNV-1a records still read). Retry has an admitted-retry hook; static policy composition no longer allocates an `Arc` per call; cache notifications share listener snapshots, and FIFO/TTL has a model fuzz target.
- Done: `IncrementalDedupeStore` syncs only the changed sender and compacts superseded records. The `throughput` benchmark compares incremental and full saves with 128 senders.
- Done: explicit saga log compaction compresses records without forgetting any run or event. It syncs a replacement before installing it; older binaries cannot read compressed records. Resend allocation and copy measurements remain performance work.
- Done: opt-in ACK coalescing for peers explicitly configured as compatible, without a flush delay. Single-variable STM commits drain their existing waiter list without rebuilding it. Multi-variable STM locking and global clock changes still need a memory-ordering argument, model checks, and contention measurements. Profile policy allocation, hedge polling, cache contention and bulkhead counters before changing public semantics or optimizing layout.
- Done: LRU, LFU and FIFO eviction and expiry are checked against a list model, over seeded random operations in `cargo test` and in the `cache_lru_lfu_model` fuzz target.
- Done: cache concurrency. `cache_concurrency` runs seeded std threads against the cache (size bound, owner-checked puts and removals, expiry, clean-up, single-flight loads) under a watchdog. Two races were fixed: `put` and `get` read the clock before taking the lock, so clean-up could miss an expired entry; and a caller could join a load whose value was removed after its put. A gated loom model of the lock ordering (`tests/loom_cache.rs`, `--cfg loom`, not run in CI) checks a toy model, not `Cache`; the pausing-clock tests in `cache_concurrency` guard the real code. `TimeLimiter` already supplies timeout behavior.

## Future features and possible crates

Church has eight released building blocks today. New features and crates are welcome when they solve a distinct problem for a consumer. Start with a concrete integration and tests; extract a crate when it has a useful interface on its own and a clear dependency boundary. These are candidates, not release commitments.

| Candidate | First useful slice | Where it belongs |
|---|---|---|
| **Durable work queue** | Lease work, acknowledge it, and reclaim abandoned leases on restart. Test duplicate delivery and worker loss with Clockwerk. | Prototype over actor journals and schedule deadlines. Consider `church-queue` if non-actor callers also need it. |
| **Shared journal and snapshot primitives** | Reuse record framing, torn-tail recovery, and atomic checkpoint replacement across actor and saga, with backward readers for existing logs. | Consider `church-journal` once both consumers agree on the durability contract. Leave dedupe and saga replay policy with their owners. |
| **Embedded reliable delivery** | Drive the delivery core over a bounded datagram transport without Tokio or sockets; test with a simulator and one real embedded target. | Consider `church-delivery` if an embedded or custom-transport consumer can use it independently. Keep the Tokio `Node` wrapper in actor. |
| **Workflow recovery controls** | `FileSagaLog::recorded_runs` and `DurableSaga::recovery_status` expose recorded state without executing steps. After reconciliation, rebuild the same plan and use `run` to resume. | Done: `church_saga::describe_runs` and `DurableSaga::recorded_steps` report each run's completed steps, pending compensations or the next uncertain step, and `needs_reconciliation()`; the `recover` example exits 1 when a run needs a person. The example has the checkout's plan: copy it for another saga. An unrecorded result still does not prove its side effect did not happen. |
| **Replayable fault scenarios** | `church_sim::Scenario` replays a seed and a bounded in-memory script for loss, partitions, restart, and virtual time. | Done: a versioned text fixture (`Scenario::to_fixture` / `Scenario::from_fixture`). Done: storage faults (a failed write, a torn write, a failed fsync that loses unsynced bytes) against the in-memory `Journal` the scenario owns, through `replay_with_journal`. |
| **Seal transport policy hooks** | `Channel::peer_lifecycle` reports time-aware traffic readiness, root availability, and recovery backoff without mutating the channel. | Callers can compare snapshots at each transition. Never use these diagnostics as authorization. Keep cryptographic claims on the separate [verification track](church-seal-v3.md). |

## Corruption and recovery follow-up

- Done: the backward-reading checksum for actor logs. `FileJournal` and `DurableMap` write new records with a flag on the kind byte and a CRC32C; records without it (FNV-1a) are still read. `FileJournal::open` writes what it keeps in the new format, and an older binary reads a flagged record as damage, so back up before upgrading (crate README). The delivery core's dedupe snapshot is a whole-file checksum and still FNV-1a.
- Done: seal state and session exports write a count of the entries they write, so a count past `u32::MAX` cannot disagree with the entries (test through the count seam).
- Done: `describe_runs` and the `recover` example for operators: lists runs, what is reconciled, and runs no step.

## Released in 0.11

- 0.11.0: saga log compaction, Seal traffic-key and root lifetimes, silence-recovery backoff, `IncrementalDedupeStore`, opt-in ACK batching.
- 0.11.1: `FileSagaLog::recorded_runs`, `DurableSaga::recovery_status`, `church_sim::Scenario`, `Channel::peer_lifecycle`; new `sim_scenario` fuzz target and compaction checks in `durable_files`.

## Not planned

- `no_std` for church-actor: its delivery is a state machine now (`delivery::Core`), but `Node`, actors and timers are tokio; the core could move to a `no_std` crate when someone needs it.
