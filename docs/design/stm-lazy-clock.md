# church-stm: a lazier global clock (TL2 GV5/GV6)

Status: design, with a throw-away spike measured on 2026-12-17 (32 hardware threads, shared and busy: load average 10 to 17, so every number is a range, not a result). No source in the repository was changed. Roadmap item: "the global clock is still one counter every write commit bumps".

## 1. Problem

`crates/church-stm/src/tx.rs` keeps one process-wide `static CLOCK: AtomicU64` (line 17). Every use:

| Where | What | Ordering |
|---|---|---|
| `Tx::begin` (l. 390) | `read_version = CLOCK.load` | SeqCst |
| `Tx::commit` multi-variable path (l. 581) | `CLOCK.fetch_add(1) + 1` after all write locks are held and the reads re-checked, then `install(value, version)` per variable | SeqCst |
| `next_version()` (l. 150), passed as `fn() -> u64` into `Erased::commit_one` (`tvar.rs` l. 113-134) | the same `fetch_add`, drawn while the slot mutex is held; used by `update_one` (`modify_atomic`, `swap_atomic`), `store_one` (`write_atomic`) and the one-variable fast path of `Tx::commit` | SeqCst |

A variable is `Mutex<Slot{version, locked, value, waiters}>`; the version is only read and written under that mutex, so the *slot* needs no atomics. The only shared, frequently written location is `CLOCK`: every write commit does a read-modify-write on one cache line. The gate counters were already striped over 64 lines (tx.rs l. 23-65) for the same reason, so the clock is the remaining shared line.

Measured baseline (HEAD, `cargo bench -p church-stm`, ranges because the host was busy):

| bench (`disjoint`: each thread owns its variable, 20 000 ops each) | 1 t | 4 t | 8 t | 16 t |
|---|---|---|---|---|
| `tx_add` (full transaction: read + write) | 3.3-3.5 ms (this run; 1.66 ms in a quieter run) | 4.7 ms | 8.7-13 ms | 14.0-14.4 ms |
| `modify_atomic` (blind fast path) | 0.65-1.2 ms | 2.1 ms | 3.5-5.1 ms | 6.6-7.3 ms |
| `Mutex` | 0.13-0.19 ms | 0.2-1.8 ms | 0.3 ms | 0.6 ms |

`modify_atomic` goes from 20k ops/thread in about 0.65 ms alone to about 6.6 ms at 16 threads although nothing is shared but the clock: 320 000 clock RMWs in 6.6 ms is about 21 ns each, the cost of one line moving between cores. `uncontended` (one thread): read one 28 ns, add to one 55 ns, modify_atomic 27 ns, write_atomic 23 ns, move between two 126 ns, `Mutex` 3.5-7 ns.

Goal: make the clock stop being the limit for threads that share no variable, without making any transaction slower for the single thread or for contended data, and without weakening opacity (a transaction never acts on a state that never existed).

## 2. Options

TL2's own paper names the variants of drawing a write version `wv`:

| Option | Commit | Reader that finds `version > rv` | Cost / risk |
|---|---|---|---|
| **GV1** (today) | `wv = fetch_add(1) + 1` | abort | One RMW on a shared line per write commit. Correct, simple. |
| **GV4** | CAS `c -> c+1`; if it fails, adopt the value the winner installed | abort | Saves nothing in coherence traffic (a failed CAS still needs the line); only avoids the retry loop. Not worth a new proof. |
| **GV5** | `wv = CLOCK.load() + 1`, no store | abort **and bump** `CLOCK` to `version` | Commits only read the line. But the *clock write* moves to readers, one per commit that is read before anyone else bumps; a reader of a just-committed variable aborts once. |
| **GV6** | GV5, but every N-th commit uses GV1 | as GV5 | Bounds how far the clock lags; does not remove the reader-side abort for the 31/32 commits that did not bump. |
| GV5 + **snapshot extension** (LSA/TinySTM style) | as GV5 | bump, sample the clock, revalidate the reads so far; if unchanged adopt the new read version and go on (no abort) | Removes the extra aborts; costs a revalidation per extension, and a second slot visit. |
| Per-thread or per-stripe clocks, hardware time stamp counter | - | - | Not TL2: a read version is a single number that orders commits. Needs a different protocol (vector time, synchronised TSC); not portable to `no_std`/embedded targets this crate supports. Rejected. |

### What the spike measured

A scratch copy (not committed; sketch in section 5 step 0) implemented the variants with a per-slot version floor (needed, see 4.1) and a bump on the abort path. Same host, same load, ranges are the 95% interval of one criterion run, 16 threads unless said:

| Variant | `modify_atomic` 16 t | `tx_add` 1 t / 16 t | Uncontended | Existing tests |
|---|---|---|---|---|
| HEAD (GV1) | 6.6-7.3 ms | 1.66 / 14.0 ms | baseline | pass |
| GV1 + floor (control) | 6.6 ms | 1.66 / 14.0 ms | baseline | pass |
| GV5 for **every** commit | 2.4 ms (about 3x better) | 2.36 / 17.6 ms (**+42% / +26% worse**) | - | 3 fail: tests that count attempts (`losing.rs:79`, `timeout_and_sites.rs:157,197`) |
| GV6, N = 32 | 3.5 ms | 2.37 / 17.5 ms (no better than GV5) | - | same 3 fail |
| GV5 + extension | 2.3 ms | 1.88 / 16.7 ms (+13% / +19%) | - | 1 fails (`fast_paths.rs:104`, counts attempts) |
| **Lazy only for blind one-variable commits** (`update_one`, `store_one`), full transactions stay GV1, abort on stale | 2.5 ms | 1.66 / 14.4 ms (unchanged) | within noise (modify 27.9 vs 26.8 ns, write 23.2 vs 23.1, add_to_one 59 vs 55) | 1 fails (`losing.rs:79`) |
| same + extension | about 2.5 ms | unchanged | within noise | 1 fails (`fast_paths.rs:104`) |

And a purpose-built reader-versus-writer probe (one thread running 300 000 two-variable read transactions while 1 or 4 threads `modify_atomic` the variable in a loop; `Site` counts attempts):

| Variant | 1 writer: ns per read tx / conflicts | 4 writers |
|---|---|---|
| HEAD | 346-635 ns / 82-126 k | 1 140-1 500 ns / 86-95 k |
| lazy blind commits, **abort on stale** | **8 700 ns** / 925 k (34 k runs-alone) | 4 300 ns / 458 k |
| lazy blind commits + **extension** | 490-780 ns / 0.8-4 k | 1 800-2 500 ns / 2.3 k |

The two things this teaches:

1. **A lazy clock does not remove the shared-line traffic of transactions that read.** A reader of a fresh version must bump the clock before it can proceed, so the RMW only moves from the committer to the reader (and every other thread then re-reads a line that was just written). The disjoint `tx_add` benchmark, where each thread reads what it wrote one commit ago, is therefore *slower* under GV5/GV6 and no faster under extension. The textbook claim does not carry over to this workload.
2. **What a lazy clock does remove is the committer-side RMW of blind writes**, which have no read version to be consistent with. That is where the 2.7-3x at 16 threads comes from. The price is paid by readers of those variables: without extension a hot blind writer starves them (20x slower in the probe, and they fall into the runs-alone path); with extension they recover the read cost of one thread, but four hot writers still leave them about 1.5-2x slower than today.

In-repo consumers use blind fast paths almost not at all (`grep`: one `modify_atomic`, no `write_atomic` or `swap_atomic` in `church-resilience`, `church-actor`, `church-saga`, `church-schedule`, `church-seal`, `church-sim`; about 45 call sites of `atomically_now` / `atomically_blocking`). The gain is real only for an external consumer that runs many threads of disjoint counters or gauges (the Noren measurement in the roadmap is such a case; unverified here).

## 3. Recommendation

1. **Do not adopt GV5 or GV6 for full transactions.** Measured to be slower for the common read-then-write transaction, and it changes the observable number of attempts.
2. **Adopt, behind a Cargo feature that is off by default (`lazy-blind-clock`), the narrow variant:** blind one-variable commits (`update_one`, `store_one`) draw `wv = max(CLOCK.load() + 1, slot.version + 1)` and do not write the clock; every other commit stays `fetch_add`; readers that meet `version > read_version` bump the clock with `fetch_max` (only when it is behind) and **extend** their read version after revalidating their reads instead of aborting.
3. **Merge only if the gates in section 6 pass; otherwise close the roadmap item as "measured: not worth it"** and keep the spike numbers here. The gate on reader latency under hot blind writers (G4) is the one the spike did not clearly pass; that is why the feature is opt-in and why the plan has a stop point after the benchmarks, before any change to defaults.
4. The per-slot version floor (I1) and the `u64::MAX` read version for a transaction that runs alone are only needed once a lazy draw exists; do not land them alone.

Rejected: GV4 (no coherence gain); per-thread clocks (not TL2); GV6 for all commits (measured no better than GV5 for `tx_add`); changing `SeqCst` to weaker orderings in the same change (see 4.3).

## 4. Correctness argument

Notation: a *slot* is a `TVar`'s `Mutex<Slot>`. A commit `W` locks every slot of its write set (`locked = true`, under the slot mutex), then **draws** `wv`, then installs. `T` is a transaction attempt with read version `rv` (the value its `begin` loaded).

### 4.1 Invariants the code must keep

* **I1, per-slot strict monotonicity.** Every install makes `slot.version` strictly larger. With a lazy draw `wv` can equal the slot's current version (two blind writes with no clock movement between them), so `commit_one` and `install` must store `max(wv, slot.version + 1)`. Without it: two `modify_atomic` calls on one variable both read version V, both install V; the second's `seen == V` check passes and **an update is lost**, and `Erased::watch(seen)` (tvar.rs l. 151) cannot see the change, so a **wake-up is lost**. Both are equality tests on versions, which is why exact equality (this crate) is stricter than TL2's `version <= rv` and why I1 is needed.
* **I2, draw after lock.** `wv` is drawn while every slot of the commit is locked, by a load (lazy) or an RMW (eager) of `CLOCK`, and both satisfy: `wv > the clock value that draw observed`. (As today: tvar.rs l. 130 draws with the slot held.)
* **I3, a clock that only reads is allowed to lag, never to lead.** `CLOCK` is only moved up (`fetch_add`, `fetch_max`). It may be below the largest slot version (lazy commits); it is never above a value a committed `wv` could still be drawn below, which is automatic because `wv` is drawn from it.

### 4.2 The lemma TL2 needs

**Lemma (a late writer is newer than every earlier reader).** If `T` read slot `S` (under `S`'s mutex) before `W` locked `S`, then `wv(W) > rv(T)`.

Proof. `T.begin` (the load of `CLOCK`) is sequenced before `T`'s mutex acquire of `S`. `T`'s release of `S` precedes `W`'s acquire of `S` in `S`'s mutex order, so it synchronizes-with it: `T.begin` happens-before `W`'s draw (sequenced after `W`'s acquire). The draw observes a clock value; by read-read coherence it cannot be older than the value `T.begin` read, i.e. `>= rv(T)`; by I2, `wv(W) > ` that value. For an eager draw (an RMW) it reads the latest value, for a lazy draw (a load) coherence suffices. ∎

Consequences, for any commit `W` and attempt `T` that reads both `S1` (installed by `W`) and `S2` (also written by `W`):

* If `T` read `S2` before `W` locked it, then by the lemma `wv(W) > rv(T)`, so reading `S1` (now at version `>= wv(W)`) fails `version <= rv`: abort or extend. No torn pair.
* Otherwise `T` finds `S2` locked (conflict) or already installed (consistent).

The proof uses only mutex release/acquire and coherence on one location. It does **not** use the SeqCst total order, so it holds for the orderings loom actually models: loom treats `SeqCst` as `AcqRel` and says so in its README ("Unsupported features"); the existing gate argument (tx.rs l. 38, a store-buffering pattern) does rely on the total order and is *not* checked exactly by loom. Keep that distinction in the model's comments.

### 4.3 Orderings

Keep `SeqCst` on every clock access in this change (free on x86 for the loads; `ldar` on Arm). The lemma only needs coherence, so weakening to `Relaxed` is possible later, but not together with a new mode and not without an Arm run. x86 TSO hides ordering bugs: the stress runs of the plan include one on `aarch64`.

### 4.4 Extension is sound

`Tx::read` on `snapshot() = (version, value)` with `version > rv`:

1. `bump(version)`: `if CLOCK.load() < version { CLOCK.fetch_max(version) }`.
2. `now = CLOCK.load()` (now `>= version`, because this thread's own `fetch_max` precedes it).
3. **After** step 2, revalidate: for every entry of the read log, `entry.var.version() == Some(entry.version)` (a mutex visit; `None` = locked). Any mismatch: abort.
4. `rv := now`; read the slot again (loop; cap at 8 iterations, then abort so a fast writer cannot hold a reader forever).

Why it is sound: the revalidation happens after the sample (step 2 before 3 is essential), so a later writer `W'` of a slot `S` already read locks `S` after `T`'s visit of `S`; the lemma's argument with `T`'s *sample* in place of `T.begin` gives `wv(W') > now = rv`. A writer that locked `S` before the visit is seen as locked or as a changed version (I1 makes any install visible to equality). Slots read after the extension are covered by the lemma with the new `rv`. The mixed case of the lemma (read `S2` before extension, `S1` after) is covered by the revalidation of `S2` at the extension.

### 4.5 Transactions that run alone

`Alone::claim` shuts the gate and waits for the stripes to empty (tx.rs l. 125-138); then nothing commits, including blind commits (`update_one` and `store_one` call `InFlight::enter` first). With a lazy clock the largest slot version may exceed the clock, so an alone attempt could otherwise lose to clock lag. Fix: `Tx::begin` uses `read_version = u64::MAX` when `runs_alone()` (the flag is set by `claim` before `Tx::begin`, run.rs l. 100-110). Its own commit still draws a normal `wv`; later transactions see it as a fresh version and bump.

### 4.6 What changes that a user can see

* The number of attempts of a transaction can **decrease**: a transaction that has not yet read a variable no longer reruns because that variable was written (blind) after it began; extension handles it. Tests that count attempts need rewording: `tests/fast_paths.rs:104` (`a_write_of_any_kind_moves_the_clock_so_a_transaction_that_began_earlier_runs_again`) must read first, then have the helper write, to keep asserting a rerun; add its twin that writes first and asserts one attempt (the extension).
* With extension disabled (not recommended) attempts can **increase**: `tests/losing.rs:79` and `tests/timeout_and_sites.rs:157,197` assert exact attempt counts and fail in the spike.
* `Site` conflict counters become a little less comparable between builds; document it in `SiteStats`.

## 5. Implementation plan (file-level)

Prerequisite: none; the work is inside `crates/church-stm`. Use a branch; each step is a commit with the stated acceptance.

**Step 0, reproduce the spike (no commit).** In a scratch checkout: `tx.rs`: add `lazy_version()` = `CLOCK.load() + 1`; add a `lazy: bool` parameter to `commit_one` and pass `lazy_version` from `update_one` and `store_one` (not from `Tx::commit`'s one-variable path); `bump()` and the abort-with-bump (then the extension loop of 4.4) in `Tx::read`; `Tx::begin` uses `u64::MAX` when `runs_alone()`. `tvar.rs`: `commit_one`: `s.version = next().max(s.version + 1)`; `install`: `s.version = version.max(s.version + 1)`. Acceptance: reproduces section 2's table within the noise; if `modify_atomic/16t` is not at least 2x better, stop and close the item.

**Step 1, a `clock` module.** New `crates/church-stm/src/clock.rs` owning `CLOCK`, with exactly: `now() -> u64` (begin), `eager_draw() -> u64`, `lazy_draw() -> u64`, `observe(version)` (the bump), and the loom `lazy_static` plumbing now at tx.rs l. 16-21. `tx.rs` stops touching `CLOCK`. `sync.rs`: add `AtomicU64::fetch_max` to the emulated 64-bit type for chips without 64-bit atomics (use `update(|v| v.max(n))`); loom's `AtomicU64` already has `fetch_max` (loom 0.7.3, `src/sync/atomic/int.rs` l. 142). Without `std` (`STRIPES == 1`, single core): `lazy_draw` is `eager_draw`; the feature does nothing there. Acceptance: no behaviour change; `cargo test -p church-stm`, `just loom`, `tests/without_std.rs` pass; `cargo +1.90 check -p church-stm` passes (MSRV).

**Step 2, per-slot floor (always on).** `tvar.rs` `commit_one` and `install` use `max(wv, slot.version + 1)`. Cost: one compare under a lock already held. Acceptance: all tests pass; new unit test (inside `tvar.rs` or `tx.rs`, `#[cfg(test)]`) sets a slot at a high version through the lazy path and checks a following eager commit goes above it.

**Step 3, the feature.** `Cargo.toml`: `lazy-blind-clock = ["std"]` (documented next to `std`). `tx.rs`: `update_one`/`store_one` pass `clock::lazy_draw` when the feature is on; `Tx::read` gets the bump-and-extend loop **only** under the feature (the loop also is correct without it, but then every read pays a branch that never fires; keep it compiled in only with the feature until the numbers say otherwise); `Tx::begin` uses `u64::MAX` for alone under the feature. Update `mutants.toml` only if a new equivalent mutant is proven by hand (the entry at lines 80-81 about `seen.version != version` remains valid: a commit that installed between two reads of one variable drew `wv > rv`, by the lemma).

**Step 4, tests (section 6).** `tests/loom.rs`, `tests/lazy_clock.rs` (new, `#![cfg(feature = "lazy-blind-clock")]`), edits to `tests/fast_paths.rs`.

**Step 5, benchmarks (section 6) and the decision.** Record results in `docs/design/stm-lazy-clock.md` (this file) as a dated addendum with the host and its load. Then either (a) set the roadmap item to "opt-in feature `lazy-blind-clock`, measured: modify_atomic 16 threads X ms to Y ms; readers under hot blind writers Z", document the trade-off in `crates/church-stm/README.md` where `disjoint` is mentioned (line 63), `tx.rs` module docs and `lib.rs` line 35; or (b) delete the branch and mark the item "measured, not worth it".

**Step 6 (optional, only if the feature is promoted).** Weaken clock orderings with an Arm run; consider GV6-style periodic bump for blind commits (every N-th blind write on a thread bumps, bounding reader lag) if G4 fails by a small margin.

## 6. Verification plan

### 6.1 Loom (`tests/loom.rs`; `just loom` runs with `LOOM_MAX_PREEMPTIONS=2`; run the new ones once with 3 before merging)

The file is built with `RUSTFLAGS="--cfg loom"`; add `#[cfg(feature = "lazy-blind-clock")]` tests, and run the whole file with the feature on and off (the existing eight tests must pass in both).

1. `lazy_blind_writes_lose_no_update_and_never_hide_a_change_from_a_waiter`: two threads `modify_atomic(+1)` the same `TVar` (final 2), plus a third thread parked in `atomically` on `check(v == 2)`; loom reports a deadlock if the wake-up is lost. Catches a missing I1.
2. `extension_never_admits_a_torn_pair`: `W1`: transaction writes `a = 1; b = 1` (eager); `W2`: `write_atomic(c, 1)` (lazy); `R`: `atomically_blocking(|tx| { x = read a; z = read c; y = read b; assert_eq!(x, y); ... })`. Catches skipping the revalidation or doing it before the sample.
3. `a_reader_after_a_lazy_write_finishes`: one `modify_atomic` thread, one reader of the same variable and a second variable; the reader terminates in every interleaving and returns either state (progress after the bump; loom flags an unbounded spin through `LOOM_MAX_BRANCHES`).
4. `a_transaction_that_runs_alone_with_a_lazy_writer_beside_it`: with loom's `STARVED_AFTER = 1`, a transaction that runs alone reads two variables while another thread `write_atomic`s one; the alone attempt must not lose and sees one consistent state (the `u64::MAX` rule).
5. Unit test in `tx.rs` under `#[cfg(all(test, loom))]` (so it can read `Inner::peek`): across an eager and a lazy commit to one slot in every interleaving, the slot's version strictly increases (I1).

Mutation checks of the model itself (temporary patches, results recorded in the commit message, not committed): (a) drop the floor: test 1 must fail; (b) revalidate before sampling, or not at all: test 2 must fail; (c) draw `wv` before locking the slots in `Tx::commit`: `a_reader_never_sees_half_of_a_commit` must fail; (d) drop `bump`: test 3 must hang or exhaust branches.

### 6.2 Non-loom

* Whole `cargo test -p church-stm` with the feature on and off; `proptest` model (`tests/model.rs`) and `fuzz/fuzz_targets/stm_model.rs` for ten minutes, with the fuzz crate's `church-stm` dependency built with the feature.
* `tests/stress.rs`: add one with N threads doing blind increments on shared and disjoint variables, plus readers that take `read a + read b` where one writer keeps `a + b` constant by a transaction, plus a blind writer elsewhere; assert the sum every time. Run it on an `aarch64` runner at least once (weak memory), and under ThreadSanitizer (`RUSTFLAGS=-Zsanitizer=thread cargo +nightly test -Zbuild-std ...`, nightly toolchains are installed locally).
* `cargo mutants -p church-stm` (nightly Security workflow): new code in `clock.rs` and `Tx::read` must have its mutants killed or listed in `.cargo/mutants.toml` with the reason.
* Attempt-count tests rewritten as in 4.6.

### 6.3 Benchmarks (host: note `nproc` and `uptime`; use `taskset`, at least 20 samples, A/B runs interleaved; `critcmp` against saved baselines: `cargo bench -p church-stm --bench disjoint -- --save-baseline eager`, then with `--features lazy-blind-clock -- --baseline eager`)

| Gate | Bench | Pass |
|---|---|---|
| G1 | `disjoint` `modify_atomic/{4,8,16}t` | at least 2x better at 16 t (spike: 2.7-3x) |
| G2 | `uncontended` all functions | each within +-5% of eager (spike: within noise) |
| G3 | `disjoint` `tx_add/{1,4,8,16}t` and `mutex` | within +-5% |
| G4 | **new** `benches/lazy_clock_readers.rs`: reader thread of two-variable read transactions against 1, 4, 8 threads `modify_atomic`ing one of the variables (the `lag` probe of this document, in criterion form; also report `SiteStats` conflicts and attempts) | reader ns per transaction within 1.25x of eager at 1 writer and within 1.5x at 4 (spike: about 1.3x and about 1.5-2x: **may fail**) |
| G5 | `contention` (church vs `Mutex` vs `async-stm`, high and low contention) | within +-5% |
| G6 | `perf stat -e cache-misses` and `perf c2c` on `disjoint modify_atomic/16t` | the clock's cache line no longer the top HITM line (confirms the mechanism, not only the time) |

Failing G1, G2 or G3: stop, delete the branch. Failing only G4: ship nothing by default, keep the feature if the README states the penalty and G1 is met, or do step 6's periodic bump and re-measure once.

## 7. Risks

* **Reader-side regression** under hot blind writers (above); mitigated by opt-in feature and gate G4.
* **A subtle memory-ordering mistake** on a path the model cannot fully check: loom regards `SeqCst` as `AcqRel` and does not explore load buffering (loom README); the lemma was written to need neither; the Arm run and TSan are the extra evidence. A second reviewer should read 4.2 and 4.4 against the code before merge.
* **Version floor changes versions seen by `Debug`** (`TVar`'s `Debug` prints the version) and by tests that infer version arithmetic: none found (`tests/semantics.rs:269` only needs different versions per variable).
* **`no_std` without 64-bit atomics** gains `fetch_max` on a mutex-wrapped integer; behaviour same, still single core, and the feature is `std`-only.
* **Maintenance**: two commit modes to reason about. Kept small by putting every clock access in `clock.rs`.
* **The spike was on a loaded host**: all ratios above are to be re-measured in step 5 on a quiet one.
* **Assumption** (unverified): the TL2 paper's GV4/GV5/GV6 naming and the claim that GV5 raises abort rates come from memory of Dice, Shalev, Shavit, "Transactional Locking II", DISC 2006; nothing here depends on the paper, only on the measurements and the proof above.
