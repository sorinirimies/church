# church-resilience on Rust 1.90

Status: implemented in aba1744 (option E3: `boxed_execute` at the five generic call sites, `rust-version` 1.90; guard: `crates/church-resilience/tests/generic_composition.rs`). The text below is the design record as it was written, before that commit: "no source changed" was true only then. Roadmap item: "MSRV 1.90 for church-resilience and church-actor" (`church-actor` and `church-sim` are done).

## 1. Problem

`church-resilience` declares `rust-version = 1.93` (workspace value; `Cargo.toml` of the workspace, line 9). Every other crate is checked on 1.90 in CI (`.github/workflows/ci.yml` line 109). The roadmap says the only way to 1.90 is "another signature for those methods, a breaking change to a trait everything builds on". This document tests that claim.

### 1.1 Reproduction (done 2026-12-17)

```
cargo +1.90 check -p church-resilience --ignore-rust-version                 # default features
cargo +1.90 check -p church-resilience --ignore-rust-version --all-features  # adds stream, tower, config, redis
```

`rustc 1.90.0 (1159e78c4 2025-09-14)`. Default features: 21 errors; `--all-features`: 24 diagnostics in five places. The line numbers in the roadmap (125, 155, 247) are stale; at `f9b1663`:

| # | Site | What it is | Errors |
|---|---|---|---|
| 1 | `src/policy.rs:138` | `PolicyExt::execute_or_fallback`: `async move { match self.execute(op).await { ... fallback(r).await ... } }` | 5: `F`, `Fut`, `T`, `E` "does not live long enough", "lifetime bound not satisfied" |
| 2 | `src/policy.rs:166` | `impl Policy for Then<A, B>`: `async move { let op = &op; self.outer.execute(\|\| self.inner.execute(op)).await }` | 10: the same plus `A`, `B`, `E0308` "one type is more general than the other", `higher-ranked lifetime error`, two "`Send` is not general enough" (`&'0 Then<A,B>`, `&'0 &F`) |
| 3 | `src/policy.rs:268` | `impl Policy for Observed<P, L>`: `async move { ... self.policy.execute(op).await ... }` | 5 |
| 4 | `src/stream.rs:37` | `through_policy`: `tokio::spawn(async move { policy.execute(\|\| ...).await ... })`, `P: Policy + Clone + 'static` | 2: "lifetime bound not satisfied", "`Send` is not general enough" (`&'0 Sender<..>`, `&'0 M`) |
| 5 | `src/tower.rs:104` | `PolicyService::call`: `Box::pin(async move { policy.execute(\|\| ...).await })`, `policy: Arc<P>` | 2: same |

All five are **generic callers**: an `async` block, in a function generic over `P: Policy`, awaits `<P as Policy>::execute(..)`, whose return type is an anonymous `impl Future + Send + 'a` (return-position `impl Trait` in a trait, "RPITIT") with the explicit `'a` bounds. rustc prints "this is a known limitation that will be removed in the future (see issue #100013)". The concrete policies (`Bulkhead`, `CircuitBreaker`, `Retry`, ...) are not generic over another policy and compile. `ErasedPolicy::execute_erased` (`policy.rs` ~l. 294) does `Box::pin(self.execute(op))` and compiles, which is the clue the workaround uses.

### 1.2 Which compilers

`cargo +<v> check -p church-resilience --ignore-rust-version --all-features`:

| toolchain | result |
|---|---|
| 1.90.0 | 24 diagnostics |
| 1.91.1 | 24 diagnostics (rustup installed this toolchain on first use while I measured; it was not installed before) |
| **1.92** | **0 errors; `cargo +1.92 test -p church-resilience --all-features --ignore-rust-version`: 183 tests and doc tests passed, 0 failed** |
| 1.93 | 0 errors |

So the compiler fix landed in 1.92, not 1.93. `crates/church-resilience/README.md` lines 202-203 ("1.92 and below fail on it, 1.93 to 1.95 were each tested") and `README.md` lines 87 and 280 are out of date. `cargo +1.92 check --locked` without `--ignore-rust-version` stops only on the manifest value ("requires rustc 1.93"), not on a dependency.

## 2. Options and what was tried

Scratch trees were made with `git archive HEAD`; each variant was checked with `cargo +1.90 check -p church-resilience --ignore-rust-version --all-features`.

| Variant | Public API | Result on 1.90 |
|---|---|---|
| **E1** move the `async` body of `Then` into a free `async fn then_call<'a, A, B, T, E, F, Fut>(..)` with the same bounds | none | still fails (9 errors at the call): the problem is proving the opaque type, not where the block lives |
| **E2** drop `'a` from `Policy::execute` and from the 17 impls (`fn execute<T, E, F, Fut>(&self, op: F) -> impl Future<..> + Send`, bounds without `'a`; `'a` is implied by the capture rules of edition 2024) | **breaking for downstream implementors** (an impl keeping `<'a>` and `F: 'a` no longer matches the trait: E0195); callers unaffected | the 20 lifetime errors vanish, **one error remains** at `Then` (`E0308`, "expected opaque, found opaque"); a helper `call_inner`, an owned closure, and a boxed inner future did not fix it; **boxing the outer call** `Box::pin(outer.execute(..))` did |
| **E3** keep the trait as it is; add `pub(crate) fn boxed_execute<'a, P: Policy + ?Sized, T, E, F, Fut>(policy: &'a P, op: F) -> BoxFuture<'a, Result<T, Rejected<E>>> { Box::pin(policy.execute(op)) }` and call it at the five sites (`match boxed_execute(self, op).await` at #1; `boxed_execute(&self.outer, \|\| self.inner.execute(op)).await` at #2; `boxed_execute(&self.policy, op).await` at #3; `boxed_execute(&policy, \|\| {..}).await` at #4; `boxed_execute(&*policy, \|\| {..}).await` at #5) | **none** | **compiles, all features**; `cargo +1.90 test -p church-resilience --all-features --ignore-rust-version` passes (all result lines ok); with the crate's `rust-version` set to 1.90, `cargo +1.90 check --locked --all-features` and `--no-default-features` pass **without** `--ignore-rust-version`, so no dependency needs more than 1.90 |
| E3a E3 with the inner call of `Then` boxed too | none | compiles, but costs more (below) |
| E4 `Policy::execute -> BoxFuture<'a, ..>` | breaking | not tried: it works by construction (it is the same box, applied to every policy) |

Cost of E3 (`cargo +1.93 bench -p church-resilience --bench overhead`, same host as the STM numbers, busy, so only the large effects count): `retry + breaker + rate limiter + bulkhead` (three `Then` layers) 534-539 ns at HEAD; 557 ns with only the outer call of `Then` boxed (about +3%); 645 ns when both calls of `Then` were boxed (about +20%). Single patterns (no `Then`) are untouched; `Observed` and `execute_or_fallback` add one allocation per call.

## 3. Is there an additive path? Yes: E3

The roadmap's premise (the signature must change) is wrong for 1.90: the signature can stay, because every failing place is *inside* the crate and can use a boxed future where it awaits a generic policy. Properties of E3:

* Same trait, same public items, same semantics: no semver-visible change by signature. What can differ: the future returned by `Then::execute`, `Observed::execute` and `execute_or_fallback` now contains a `Pin<Box<dyn Future + Send>>`, so it is `Send` (promised) but no longer `Sync` if it was by accident (the trait promises only `Send`), and it allocates once per call at these three places. Declare that in the changelog; add a compile-time test that these futures are `Send` (section 5, step 3).
* Downstream code that **itself** awaits `policy.execute(..)` inside an `async` block over a generic `P: Policy` fails the same way on 1.90 and 1.91, whatever this crate's MSRV is. Offer the helper publicly as an additive method on `PolicyExt` (`execute_boxed`) and mention it in the README.
* The allocation can be avoided on compilers that do not need it with a build script that sets a `cfg` on rustc < 1.92 (E3 on old, direct `async` on new). Not recommended first: two code paths, a `build.rs` in a `no_std` crate, and +3% is small.

## 4. Recommendation

1. Take **E3** (additive, internal). It meets the stated goal (1.90) without a breaking change.
2. Do first, in its own commit and with no code, the part that is already true: set `church-resilience`'s MSRV to what is measured (1.92) and correct the READMEs, so users on 1.92 are not turned away today. It is superseded by step 2 below if E3 is accepted the same day.
3. Rejected: E2 (breaking, and boxing was still needed, so it buys nothing over E3); E4 (breaking, allocation in every policy and call); keeping 1.93 (no longer justified: 1.92 compiles it).
4. **Breaking-change plan, only if E3 is refused** (for example because the allocation or the lost `Sync` is not acceptable): the only variant that needs no workaround is E4. Release as `0.13.0`: change the trait to `fn execute<'a, T, E, F, Fut>(&'a self, op: F) -> BoxFuture<'a, Result<T, Rejected<E>>> where ...` (17 impls: `adaptive_limiter.rs`, `bulkhead.rs`, `circuit_breaker.rs`, `deadline.rs`, `hedge.rs` x2, `policy.rs` x3, `rate_limiter.rs` x2, `retry.rs`, `shared_state.rs` x2, `sliding_window.rs`, `time_limiter.rs`); wrap each body in `Box::pin`; (a trait method cannot keep its name with another return type, so old and new cannot coexist: the release is a clean break); `CHANGELOG.md` breaking entry; migration note for implementors (add `Box::pin`); bump the dependent crates' requirement (`church-actor`, `church-integration`) in the same release; publish order: `church-resilience` then dependents. The CI job `semver` (`cargo-semver-checks` on pull requests, ci.yml) will flag it; run `just check-all`. This plan is on file but not recommended.

## 5. Implementation plan (E3; file-level)

1. **Docs-only correction (optional, can precede)**: `crates/church-resilience/README.md` l. 202-203, `README.md` l. 87 and l. 280, `docs/roadmap.md` MSRV row, `crates/church-stm/Cargo.toml` l. 10 comment ("only church-resilience needs 1.93"): say 1.92 where measured. Acceptance: statements match `cargo +1.92 test` output above.
2. **Code** (`crates/church-resilience`):
   * `src/policy.rs`: add `pub(crate) fn boxed_execute` (bounds as in E3, `BoxFuture` is already defined at the top of the file), with a comment that names rust-lang/rust#100013 and the first compiler that does not need it (1.92). Use it at l. 138, 166 and 268 (shapes in E3).
   * `src/stream.rs` l. 37-40: `let outcome = crate::policy::boxed_execute(&policy, || {..}).await;`. `src/tower.rs` l. 104-118: `crate::policy::boxed_execute(&*policy, || {..}).await`.
   * `Cargo.toml`: `rust-version = "1.90"` (replace `rust-version.workspace = true`), comment "Lower than the workspace: generic async policies are boxed where they are awaited, see docs/design/resilience-msrv-190.md".
3. **Tests** (the existing suite already passes on 1.90 with the change; what is missing is a guard that the *generic* sites stay compilable and `Send`): new `tests/generic_composition.rs`: a function `fn compose<P: Policy + Clone + 'static>(p: P)` that builds `p.clone().then(p.clone())`, `.observed(..)`, `execute_or_fallback`, `through_policy` (cfg `stream`) and `PolicyLayer` (cfg `tower`) and runs each once with a trivial operation; `fn assert_send<T: Send>(_: &T)` on every returned future. Acceptance: `cargo +1.90 test -p church-resilience --all-features --ignore-rust-version --test generic_composition` passes.
4. **CI** (`.github/workflows/ci.yml` l. 108-109): add `church-resilience` to both `cargo +1.90 check --locked` commands (all-features and no-default-features); add `cargo +1.90 test --locked -p church-resilience --all-features --no-run` if the dev-dependencies' own MSRV allows it (verify first with `cargo +1.90 test --locked --no-run`; if a dev-dependency needs more, keep `--lib` plus the new test only). The existing "MSRV (1.93)" job keeps checking the workspace.
5. **Measure**: `cargo bench -p church-resilience --bench overhead` before and after on stable (3 runs each, quiet host). Acceptance: chain-of-four within +5%; otherwise do the `cfg`-by-rustc refinement (step 7).
6. **Docs/changelog**: `CHANGELOG.md` ("church-resilience builds on Rust 1.90; the futures returned by `Then`, `Observed` and `execute_or_fallback` are boxed; `Send` as before"), `README.md` l. 87 and 280, `crates/church-resilience/README.md` l. 202-203, `docs/roadmap.md` MSRV row (struck through, with the measured line numbers replaced by "five generic call sites boxed").
7. **Optional**: `build.rs` that emits `cargo:rustc-cfg=church_boxed_policy` for rustc < 1.92 and keeps the unboxed `async` body otherwise; test on both. `PolicyExt::execute_boxed` as a documented additive helper.

## 6. Verification plan

* `cargo +1.90 check --locked --all-features -p church-resilience` and `--no-default-features` (no `--ignore-rust-version`, after the manifest change).
* `cargo +1.90 test -p church-resilience --all-features --ignore-rust-version` and `--no-default-features` (the smol-based tests).
* The same on 1.92, 1.93, current stable, nightly; `cargo clippy -p church-resilience --all-features` on stable (workspace lints); `just check-all`; `just coverage-check` (the 95% gate: `boxed_execute` is exercised by every `Then` test).
* The CI `semver` job (ci.yml, pull requests) must stay green: it is the proof that no public item changed. Locally, if `cargo-semver-checks` is installed (not verified here), `cargo semver-checks check-release -p church-resilience`.
* Benchmarks as in step 5.
* Dependency MSRV: `cargo +1.90 check --locked` is the proof. The workspace uses resolver 3 with `rust-version = 1.93`, so a future `cargo update` resolves for 1.93; to keep 1.90 honest regenerate with `CARGO_RESOLVER_INCOMPATIBLE_RUST_VERSIONS=fallback` and a lower `rust-version` in the checking job, or leave the `--locked` CI check as the tripwire.

## 7. Risks

* The failing pattern can reappear in new code (any generic async wrapper around `P: Policy`) and the 1.90 CI job will catch it only if the new code is compiled there: the `tests/generic_composition.rs` guard plus the CI addition are the mitigation.
* Allocation per `Then` call and loss of an accidental `Sync` (section 3); both measured or declared, neither visible in the signature.
* Dependencies may raise their MSRV above 1.90 on a future update; the lockfile and `--locked` CI check pin today's.
* `1.91` was installed on this machine as a side effect of the measurement (rustup auto-install); nothing in the repository depends on it.
* The scratch experiments touched copies only; the repository's source was not changed. Numbers from the busy host are indicative, the 1.90 compile and test results are not.

## 8. Bench sample (one short run, busy host)

`cargo bench -p church-resilience --bench overhead -- --warm-up-time 1 --measurement-time 2`, at HEAD (`aba1744`, so `Then` already boxes both calls), on rustc 1.100.1 (stable here, not 1.93). The host was busy: load average 15.6 before the run and 20.3 after it, and criterion reported 3 high outliers in 100 measurements. Middle estimates of the criterion interval:

| Pattern | ns per call |
|---|---|
| no policy | 103.5 |
| bulkhead | 126.6 |
| retry | 242.5 |
| time limiter | 247.0 |
| rate limiter | 211.5 |
| circuit breaker | 265.5 |
| adaptive limiter | 308.0 |
| sliding-window breaker | 361.3 |
| retry + breaker + rate limiter + bulkhead (chain of four) | 636.2 |

This run does not decide the step 5 acceptance (chain of four within +5%). It is one run with a shortened measurement window, on a busy host and a different compiler, so its numbers are not comparable with the 534-645 ns figures in section 2. A decision needs 3 runs before and after the change on a quiet host, with the default measurement time.
