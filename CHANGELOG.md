# Changelog

All notable changes to this project are documented here. It is generated from
[Conventional Commits](https://www.conventionalcommits.org) by
[git-cliff](https://git-cliff.org) — do not edit it by hand.

## [0.14.2](https://github.com/sorinirimies/church/compare/v0.14.1...v0.14.2) — 2026-12-20

### 🐛 Bug fixes

- **ci:** Restore Kani and nightly mutation checks ([`6469325`](https://github.com/sorinirimies/church/commit/6469325e466d50e98936ee422b2713ead76ab84d))

### 📚 Documentation

- Expand README intro with Church's known-for list ([`253af40`](https://github.com/sorinirimies/church/commit/253af402b12194e09cece9c160f257a11043fddc))
- Remove compatibility sections from README ([`6c51c23`](https://github.com/sorinirimies/church/commit/6c51c23ce89520cfc75a89272f39831c793c0190))

### 🧪 Tests

- Silence kani-only unused warnings ([`a1b6018`](https://github.com/sorinirimies/church/commit/a1b6018bbaec84575c6687fd2f9f876399f6809e))
- **integration:** Mixed 0.13/0.14 seal channels and sealed asks across versions; docs: release notes renamed to 0.14.0 ([`1c80cf4`](https://github.com/sorinirimies/church/commit/1c80cf4d51a080c0b12a195af9952bb0d981623a))

## [0.14.1](https://github.com/sorinirimies/church/compare/v0.14.0...v0.14.1) — 2026-12-18

### ⚡ Performance

- Buffer journal recovery writes ([`50863f3`](https://github.com/sorinirimies/church/commit/50863f35688b978e73656bffc72d6e8b5dd9c3ee))

### 🧪 Tests

- Fix nightly clippy warnings ([`86c8021`](https://github.com/sorinirimies/church/commit/86c80214681020aad0451380b2e821ec56224469))

### 📦 Dependencies

- Nightly cargo update 2026-12-18 ([`02927b2`](https://github.com/sorinirimies/church/commit/02927b2d849bacc56df6dc0292a13fe7e0da53a3))

## [0.14.0](https://github.com/sorinirimies/church/compare/v0.13.0...v0.14.0) — 2026-12-18

### ⚠️ Breaking changes

- **actor:** Node names limited to 65,531 bytes (NodeId::try_new, new panics), legacy dedupe names in the reserved length range rejected, NodeLimits bounds waiting asks, damage sidecar synced before repair, MemoryNetwork::bounded, checked 32-bit record bounds ([`c5a250c`](https://github.com/sorinirimies/church/commit/c5a250c8d0fa862350ef99d08cd14d8de7ed57c7))

### ✨ Features

- **actor:** Node names limited to 65,531 bytes (NodeId::try_new, new panics), legacy dedupe names in the reserved length range rejected, NodeLimits bounds waiting asks, damage sidecar synced before repair, MemoryNetwork::bounded, checked 32-bit record bounds ([`c5a250c`](https://github.com/sorinirimies/church/commit/c5a250c8d0fa862350ef99d08cd14d8de7ed57c7))

### ♻️ Refactor

- **seal:** Split byte-layout parsing into pure functions (no behaviour change) and check them with bounded Kani harnesses ([`6e82def`](https://github.com/sorinirimies/church/commit/6e82def6b9ade2110a370a7372f2426d124cccca))

### 🧪 Tests

- **saga,schedule,clock:** Bounded Kani harnesses for log framing, delay arithmetic and deadlines; just kani recipe, weekly Kani workflows, roadmap Verification section, release notes ([`1c6b94c`](https://github.com/sorinirimies/church/commit/1c6b94c1bbb71393dac71c125da309f622695a76))

### 🔄 CI and release

- **kani:** Run nightly; docs(readme): Kani badge ([`ea3554b`](https://github.com/sorinirimies/church/commit/ea3554b7b4b04631a9e8571a03950442e2b83e09))

## [0.13.0](https://github.com/sorinirimies/church/compare/v0.12.0...v0.13.0) — 2026-12-17

### ⚠️ Breaking changes

- **actor:** Journal and DurableMap write CRC32C-flagged records (0.12.0 cannot read them: back up before upgrading); journal keeps a synced .damaged-<time> copy; fix dedupe UTF-8 cut, torn length header, sim overflow, error sources; Kani proof of Frame::decode ([`e276205`](https://github.com/sorinirimies/church/commit/e276205d6f044c231d1a314229c3c21532ba4f19))
- **seal:** RustCrypto stack to digest 0.11 (sha2 0.11, hmac/hkdf 0.13, chacha20poly1305 0.11), hello counter cannot be lowered after issue or import; docs: security status; register cfg(kani) ([`effa334`](https://github.com/sorinirimies/church/commit/effa334432880e74e0ae7d5bc4eede6661399a8d))

### ✨ Features

- **actor:** Journal and DurableMap write CRC32C-flagged records (0.12.0 cannot read them: back up before upgrading); journal keeps a synced .damaged-<time> copy; fix dedupe UTF-8 cut, torn length header, sim overflow, error sources; Kani proof of Frame::decode ([`e276205`](https://github.com/sorinirimies/church/commit/e276205d6f044c231d1a314229c3c21532ba4f19))
- **seal:** RustCrypto stack to digest 0.11 (sha2 0.11, hmac/hkdf 0.13, chacha20poly1305 0.11), hello counter cannot be lowered after issue or import; docs: security status; register cfg(kani) ([`effa334`](https://github.com/sorinirimies/church/commit/effa334432880e74e0ae7d5bc4eede6661399a8d))
- **saga:** Inspect recovery logs without repair ([`d9595ba`](https://github.com/sorinirimies/church/commit/d9595ba4d9c948c94532e1af9ded43e3ebf27e10))
- **sim:** Storage faults for replayable scenarios: failed and torn writes and a failed fsync against an in-memory journal the scenario owns; node names with whitespace are escaped in fixtures, not refused ([`d387f76`](https://github.com/sorinirimies/church/commit/d387f76d516f95b2c1fd0cb917e05fc048d6b465))
- **actor:** Journal and durable map records carry a flag and a CRC32C; FNV-1a records are still read; older binaries need a backup first ([`527db30`](https://github.com/sorinirimies/church/commit/527db30ba695955c9e6860b6349247c5b0d90706))
- **saga:** An operator recovery report for recorded runs: describe_runs and the recover example, no step runs ([`52c7e7e`](https://github.com/sorinirimies/church/commit/52c7e7e13a30c397c042d89b096377ed8c33b4ec))
- **sim:** Persist Scenario as a versioned text fixture ([`4728d52`](https://github.com/sorinirimies/church/commit/4728d5229385e1546ff7b2db875e24a315c7e8f8))

### 🐛 Bug fixes

- **cache:** Consistent snapshots and no duplicate reloads; loom model of the cache lock ([`3007391`](https://github.com/sorinirimies/church/commit/30073912d9dad2252564ccd6ab88eb8ea1f4aafd))
- **actor:** Journal id exhaustion and zero-limit or huge-MTU segmentation ([`e2d2f48`](https://github.com/sorinirimies/church/commit/e2d2f4894585bcc37c2fd7f6c376db48781f8122))
- **seal:** Truncate exported names on UTF-8 boundaries ([`f7b2ee4`](https://github.com/sorinirimies/church/commit/f7b2ee48b6a8eaba1ac81a6f2129a5f8d8c7dc5a))
- **sim:** Reject noncanonical fixture numbers ([`c2a2f0a`](https://github.com/sorinirimies/church/commit/c2a2f0a8de6bcf4b1c64edaeae328944196b1a4e))
- **resilience:** Build on Rust 1.90 by boxing the generic policy call ([`aba1744`](https://github.com/sorinirimies/church/commit/aba1744b983d219aecaa94ec44613526f5160b99))
- **cache:** Read the clock under the lock, and do not hand a joined load's value out after its removal ([`289a295`](https://github.com/sorinirimies/church/commit/289a29566836992f57d55d882b2332b8e62f67da))
- **seal:** State and session exports count the entries they write, so header and entries agree; test via the count seam ([`f9b1663`](https://github.com/sorinirimies/church/commit/f9b1663020fccf1cf7a3c5c88711e71a8533dd42))
- **actor:** A dedupe snapshot counts the entries it writes, so header and entries agree; test via the count seam ([`6ce515c`](https://github.com/sorinirimies/church/commit/6ce515cd0d14defe1be0f5c4f0f58c61f4a7ac9d))
- **actor,saga:** Refuse records past 4 GiB through one checked length seam, with tests ([`7e069c6`](https://github.com/sorinirimies/church/commit/7e069c669244ac3be12d187fc073781aa2739d3e))

### 📚 Documentation

- **actor:** Streaming ask design (parked); feat(actor): Core::peer_session ([`b8c9de9`](https://github.com/sorinirimies/church/commit/b8c9de9f4313af15a635fb123f60f693e1de7730))
- **roadmap:** The cache has a loom model ([`0cb683b`](https://github.com/sorinirimies/church/commit/0cb683b5991708f53955fec2023fa02c77a96138))
- Design notes for the lazy STM clock, post-quantum hello authentication and church-resilience on Rust 1.90 ([`03b14fb`](https://github.com/sorinirimies/church/commit/03b14fb783c7455de55ddb2bc79ce439bd86aa79))
- **roadmap:** Mark the operator recovery report, the actor log checksum and the seal count fix done ([`753b820`](https://github.com/sorinirimies/church/commit/753b8203f6d7ab6093f6b452fb006c31dc162f47))
- **roadmap:** Mark the fault fixture and LRU/LFU cache model done ([`040216d`](https://github.com/sorinirimies/church/commit/040216da1ff1c1667293ef7259680f6d2eafbc5d))

### 🧪 Tests

- **saga,stm:** Process-kill recovery for DurableSaga; no-default-feature fixes; docs corrections ([`685514d`](https://github.com/sorinirimies/church/commit/685514d083a48db9c82b2002ec4be570897dfb54))
- **resilience,schedule,clock:** Composed policy, config round trip, deadline churn, no-default-feature tests; docs: cache follower limitation ([`525eb05`](https://github.com/sorinirimies/church/commit/525eb059be56c2cb33abe1860922dadd329ab1a0))
- **fuzz:** Sim_scenario generates the storage faults, checks journal replay and fixture roundtrip; one short overhead bench run in the MSRV design note ([`bcf5c5a`](https://github.com/sorinirimies/church/commit/bcf5c5ac44ee365ff2c6ed33d3440874475d400c))
- **resilience:** Guard the generic policy composition that Rust 1.90 rejected ([`5d50b22`](https://github.com/sorinirimies/church/commit/5d50b2256415c55793c36e0f763b8f2306e49f85))
- **cache:** Check LRU, LFU and FIFO eviction and expiry against a list model ([`554f1e7`](https://github.com/sorinirimies/church/commit/554f1e7c7325f3f33e98199430ceed8045435060))
- **seal,saga:** Reach the encryption-refused branch through finish_seal; an unconfirmed saga log write makes later use fail until reopened ([`e040ae0`](https://github.com/sorinirimies/church/commit/e040ae0639c1cea9e1b63862d29999abef5f1e67))
- **mutants:** Exclude only the spin and backoff mutants of tx.rs commit_one, not its install ([`0328957`](https://github.com/sorinirimies/church/commit/0328957b5763fa9ef3d2fac1c2657e4d1fb79351))

### 🔄 CI and release

- Bump workflow actions ([`0227769`](https://github.com/sorinirimies/church/commit/02277694c0a70f2431bd940f7ac8c4fb3a0b1834))
- Test resilience generic composition on Rust 1.90 ([`c8ec3c9`](https://github.com/sorinirimies/church/commit/c8ec3c94e56008ccb7100a2f00124f04a27cd8a9))

### 🔧 Chores

- Non_exhaustive on the new sim storage types, MSRV comments, loom roadmap wording ([`635865c`](https://github.com/sorinirimies/church/commit/635865c93aee99497962e49f874f049b69f3c8b7))

## [0.12.0](https://github.com/sorinirimies/church/compare/v0.11.2...v0.12.0) — 2026-12-16

### ⚠️ Breaking changes

- **actor:** CoreStats is non_exhaustive; README for ask_by and drain ([`64c6ac1`](https://github.com/sorinirimies/church/commit/64c6ac13886f5fe792a921419ee6284dc7a30df8))

### ✨ Features

- **resilience:** Breakers can count slow calls as failures (slow_calls_fail); Retry::execute_until retries an answer that is not good enough ([`67a1bfc`](https://github.com/sorinirimies/church/commit/67a1bfcfff66ab3358c441cc22b5994afa8964c9))
- **saga:** FileSagaLog::compact_forgetting and MemoryLog::forget drop finished runs; RecoveryStatus::is_over says which are ([`217bb7e`](https://github.com/sorinirimies/church/commit/217bb7eb62076272a452e1f71f5d58e77deb848a))
- **actor:** Addr::ask_by (a local question with a deadline the actor can read) and Node::drain (refuse new sends, wait for what was sent to end) ([`381cf1f`](https://github.com/sorinirimies/church/commit/381cf1f498162d3f4321ef9bfdb7c8de64e6c678))
- **resilience:** TokioClock and tokio_clock(), the clock that moves with tokio's paused time; the tests use it ([`700e8ed`](https://github.com/sorinirimies/church/commit/700e8ed3b18a7d37772cc8d71f0c14de308e7ce5))
- **saga:** DurableSaga::on_compensation_failure; tests for recorded_runs, compaction and swapped records ([`b882646`](https://github.com/sorinirimies/church/commit/b8826460e34e8fd0d77b2fddea1aa740eaa4a48b))

### 🐛 Bug fixes

- **seal:** Trust refuses a peer name longer than 65 535 bytes (the saved state would cut it); test the eviction of old roots ([`4773588`](https://github.com/sorinirimies/church/commit/477358818446271b9e0f393d94abc9dc93095a10))
- **actor:** Factory panic gives the actor up and tells the group; failover receive reports the secondary's error; one-segment frames are held to max_frame; a journal out of entry numbers is refused ([`aeec517`](https://github.com/sorinirimies/church/commit/aeec517cc19f748175066368798121d21c9abd9a))
- **stm:** A rate window as long as the clock no longer overflows ([`839c9be`](https://github.com/sorinirimies/church/commit/839c9be358388a40e0971fd1ecd5d23abadc2935))

### ⚡ Performance

- TMap and TSet are asked with a borrowed key (a route lookup builds no String); the seal key index is updated for one peer, not rebuilt (3000 handshakes on one channel: 1.7 s to 0.9 s) ([`3aacc0a`](https://github.com/sorinirimies/church/commit/3aacc0aa6ef6d3cd92dfa5c9997957db0996726f))
- **actor:** No allocation to pick a pool member, one buffer for a journal record; Remote::peer and Remote::actor ([`34318db`](https://github.com/sorinirimies/church/commit/34318db3a54c7fd816b837accf37cb9c4488f21f))
- **seal:** A message is sealed in the frame it leaves in (one allocation instead of three); Sealing is must_use ([`4efe50f`](https://github.com/sorinirimies/church/commit/4efe50fd4fea7ff3daa92d3406815f151c7e3d6b))
- **resilience:** The sliding window is a ring of bits with a running count (-18% a call); one lookup for a cache hit (-9%) ([`5d62047`](https://github.com/sorinirimies/church/commit/5d62047d40e7f43f4c453967373e59b3c1d7f7ca))

### ♻️ Refactor

- **actor:** CoreStats is non_exhaustive; README for ask_by and drain ([`64c6ac1`](https://github.com/sorinirimies/church/commit/64c6ac13886f5fe792a921419ee6284dc7a30df8))
- One compensation loop in church-saga; retry_with_sleep is retry_if_with_sleep with every error accepted ([`87c2a17`](https://github.com/sorinirimies/church/commit/87c2a17809f2735dcf5299b6b3dbfa40e6ee3c7e))
- **schedule:** Powi takes u32; pin the generator's numbers and the sign of jitter ([`cce8476`](https://github.com/sorinirimies/church/commit/cce8476d85bddb1b7e46e033b20389df02dabf21))

### 📚 Documentation

- **saga:** Compact_forgetting in the README; the mutants exclusion no longer names a line ([`307e5f6`](https://github.com/sorinirimies/church/commit/307e5f624c24bd8a569470b4670886bbfc0d5337))

### 🧪 Tests

- Close the seal and stm mutation gaps; reject over-long MQTT names; mutation gate treats timeouts as caught (exit 3) ([`5d5c77c`](https://github.com/sorinirimies/church/commit/5d5c77cc37749d6adf52be0203b367341099827e))
- **stm:** Wait for the holder to be in flight instead of sleeping (flaky on macOS) ([`445bf84`](https://github.com/sorinirimies/church/commit/445bf84e156cd6a704d744a54a7707c25da259c4))
- Cache metrics, reloaded rate limiters, scenario faults, link_all bandwidth, seal root lifetime ([`812ef98`](https://github.com/sorinirimies/church/commit/812ef98486f2d86b926535b1a9df1367dcb14111))

### 📦 Dependencies

- Nightly cargo update 2026-12-16 ([`122a074`](https://github.com/sorinirimies/church/commit/122a074249bd03dd99188892738cca66bb09bbac))

### 🔄 CI and release

- **mutants:** Install Nushell in the mutants job; a timeout passes only when no mutant survived (exit 3 hides exit 2); Gitea runs the same script ([`f0bd3af`](https://github.com/sorinirimies/church/commit/f0bd3afe19181aa35cb284a3b037fdec36d02fa7))
- **mutants:** Add church-clock, church-schedule and church-saga to the nightly matrix ([`a8de69f`](https://github.com/sorinirimies/church/commit/a8de69f67b96946c75395b6d8d2917dc55835bcd))

## [0.11.2](https://github.com/sorinirimies/church/compare/v0.11.1...v0.11.2) — 2026-12-15

### 📚 Documentation

- Remove claims that the cryptography has not been reviewed ([`2f110b5`](https://github.com/sorinirimies/church/commit/2f110b5b6e444a90992d7399012025eecf946a41))
- Add total crates.io downloads badge ([`273c9da`](https://github.com/sorinirimies/church/commit/273c9da97d6d8c56a2eeff738bd1bc6c1835ab67))
- Refresh roadmap and READMEs for 0.11.1 ([`5b7ced9`](https://github.com/sorinirimies/church/commit/5b7ced979bce2fe0405e95c3dc80db00d6ea67ba))

### 📦 Dependencies

- Cargo update (patched serde_json/url/cookie, unyanked pin-project-lite) ([`18e57ae`](https://github.com/sorinirimies/church/commit/18e57ae9be0092cacc0c94db03e7cd24f70ee75e))
- Nightly cargo update 2026-12-14 ([`6a23f27`](https://github.com/sorinirimies/church/commit/6a23f27e6a1cd0a789f87a8587a4040ee3009d75))
- Bump miniz_oxide from 0.8.9 to 0.9.1 (#10) ([`404e54d`](https://github.com/sorinirimies/church/commit/404e54d3069becdb11dbc773bf462e9cda06d2ea))

### 🔄 CI and release

- **mutants:** Keep the make_link comment with its entry ([`6911d59`](https://github.com/sorinirimies/church/commit/6911d59af7c4e47efef90a866d677c31cab2484b))
- **mutants:** Exclude cfg'd-out and pause-only mutants from church-stm survivors ([`10803b7`](https://github.com/sorinirimies/church/commit/10803b7ad7b3aaa0f457dd7d9ae3ce1313521565))
- Run semver checks per published workspace crate ([`0c0da16`](https://github.com/sorinirimies/church/commit/0c0da16729a16ed1cabade252b7d6d02fa600578))
- Bump actions/cache from 4 to 6 (#9) ([`b8cfcf8`](https://github.com/sorinirimies/church/commit/b8cfcf8105e67209af68cc7d21b196e2ed4bc050))
- Move badge publish into nu script, exempt downloads-badge from Gitea parity ([`243d141`](https://github.com/sorinirimies/church/commit/243d1415ea9a616726ddb412891b97d90821512f))

## [0.11.1](https://github.com/sorinirimies/church/compare/v0.11.0...v0.11.1) — 2026-12-13

### ✨ Features

- Add recovery diagnostics and fuzz scenario replay ([`43e951d`](https://github.com/sorinirimies/church/commit/43e951dcce672b1ea47e7361ff349353a3d09b7d))

## [0.11.0](https://github.com/sorinirimies/church/compare/v0.10.0...v0.11.0) — 2026-12-13

### ✨ Features

- Compact saga logs and bound Seal key lifetimes ([`9070fee`](https://github.com/sorinirimies/church/commit/9070fee522bd9dad5d138c0de679dcec9abd8a1d))
- **actor:** Add incremental dedupe storage and opt-in ACK batches ([`e68d5c3`](https://github.com/sorinirimies/church/commit/e68d5c37cf1e210e40f9c19abf6edd04c421e53a))

### 🐛 Bug fixes

- Harden recovery and reduce delivery hot-path work ([`9f6b486`](https://github.com/sorinirimies/church/commit/9f6b4866c7b3cb0b705954f7d9c03744154506f7))
- **fuzz:** Scale delivery drain budget with workload ([`fd4249d`](https://github.com/sorinirimies/church/commit/fd4249d21f0e9b20cf580a736a8aa48cffd8c8fc))

### 🧪 Tests

- Avoid timing-dependent hello flood threshold ([`8e818fd`](https://github.com/sorinirimies/church/commit/8e818fd63f3fde7453e2546b8ce0c36ba9d1dc06))

### 💄 Style

- Format UDP recovery test ([`5ce2ea7`](https://github.com/sorinirimies/church/commit/5ce2ea782171eae233635b3ca437bea39789a10e))

## [0.10.0](https://github.com/sorinirimies/church/compare/v0.9.0...v0.10.0) — 2026-12-12

### ✨ Features

- **seal:** Report pinned peer authentication ([`2a271c5`](https://github.com/sorinirimies/church/commit/2a271c56d30c27c54b35f50e382d5f8b433006ca))
- Add per-policy timers and executor-neutral scheduling ([`fdf66f3`](https://github.com/sorinirimies/church/commit/fdf66f3fcf310c8f3b929af4a3988af7c6b176b9))

### 🐛 Bug fixes

- **seal:** Migrate to stable ML-KEM dependency graph ([`af49bdf`](https://github.com/sorinirimies/church/commit/af49bdf653f6dd1466453350127442d625f4b19d))
- Exercise sealed resumption with realistic retry time ([`6ef7133`](https://github.com/sorinirimies/church/commit/6ef7133ca453c1cd3071ee0f3e994d9b12ae99d8))

### 📚 Documentation

- Add stained-glass lambda logo ([`ced72a8`](https://github.com/sorinirimies/church/commit/ced72a80ff63fd0eb401079d36845b8346713756))
- Separate seal upgrade from installation notes ([`56f86f6`](https://github.com/sorinirimies/church/commit/56f86f697ee7c412e7c08670d8fe5b7588f66bc7))

### 📦 Build

- **seal:** Keep fuzz lockfile aligned with ML-KEM ([`f449001`](https://github.com/sorinirimies/church/commit/f44900147780a88845cc1454430effbadfa487f7))

## [0.9.0](https://github.com/sorinirimies/church/compare/v0.8.0...v0.9.0) — 2026-12-12

### 🐛 Bug fixes

- **saga:** Require completed steps to be compensated ([`31e402f`](https://github.com/sorinirimies/church/commit/31e402ff8dd97f637342befc62f4562ebe1c1719))
- Separate sealed channel directions and refresh resumption keys ([`d7f717a`](https://github.com/sorinirimies/church/commit/d7f717aac9b399941ac76bf785450bb8669c165f))
- Harden sealed handshakes and persisted session state ([`1973dc8`](https://github.com/sorinirimies/church/commit/1973dc88926e1fcaef3519ebf77b7374b7cf3d0f))
- Harden actor delivery and durable saga recovery ([`a92bccc`](https://github.com/sorinirimies/church/commit/a92bccc975030786979e07b1a72ebb31ef32aa5d))

### 📚 Documentation

- Roadmap and READMEs for 0.8.0 (0.7 list marked, integration tests, mutation testing, spec, MSRV, vet, Deadlines in the schedule README) ([`d5947c1`](https://github.com/sorinirimies/church/commit/d5947c116904caf2c8133046853621e619d1dd2c))

### 📦 Dependencies

- Nightly cargo update 2026-12-12 ([`bd2e8db`](https://github.com/sorinirimies/church/commit/bd2e8dbbaceffa8576b22d74b1b3b5a49079d9f4))

## [0.8.0](https://github.com/sorinirimies/church/compare/v0.7.0...v0.8.0) — 2026-12-11

### ✨ Features

- Automatic rekey on a silent peer (Settings::silent_rekey_ms), church-saga retried and bounded, church-seal wire specification with byte-for-byte test vectors, MSRV 1.90 for church-actor and church-sim; tests: the seven integration tests are shown to fail when what they guard is broken, Sealed accessors, a rekey test over real UDP ([`e042f02`](https://github.com/sorinirimies/church/commit/e042f02f6b16b6b352212da7dcfcfea6ad67750e))
- Supervision groups (one-for-all, escalate), Guard and dead letters, Segmented::pacing, journal group commit, DurableSaga and SagaLog, church-sim, cargo vet (non-blocking); #[non_exhaustive] on the enums and structs that will grow ([`a2ed105`](https://github.com/sorinirimies/church/commit/a2ed10591c7d34685d92b7830d0dc45760780d05))
- **church-actor:** Monitors (Node::monitor), actor timers (send_after, send_interval), RestartPolicy (backoff, window, healthy period, crash hook); Core::send_with; fleet integration test ([`b5103fb`](https://github.com/sorinirimies/church/commit/b5103fb5b856f80be8ba2421b4659292989e20ad))
- **church-actor:** The delivery core as a sans-io state machine (church_actor::delivery::Core), Node runs on it; fixes a starved driver on multi-thread runtimes and a test network that dropped every frame ([`963ef2d`](https://github.com/sorinirimies/church/commit/963ef2dc5d357c8ff67086bbe7e8092e36a63a69))
- **church-schedule:** Deadlines, a clockless timer set for sans-io code; feat(church-clock): the one Clock trait, shared by resilience and seal (Channel::open_by, key_age_by) ([`5c772d5`](https://github.com/sorinirimies/church/commit/5c772d5fe45eaaee5142315a6de6bfbda9221288))
- **church-actor:** UdpTransport and Segmented; tests for the durable map and UDP found by mutation testing; coordinator integration test ([`8a57fd6`](https://github.com/sorinirimies/church/commit/8a57fd6e8b6426132d97ae2e8ea188eb4cba8241))
- **church-actor:** Expose_if/expose_ask_if (who may ask what), DurableMap; feat(church-saga): plan() and describe() ([`335a334`](https://github.com/sorinirimies/church/commit/335a33400a6083e0e319529170198521f0cbf1d5))
- **church-seal:** Settings::exposed() and a hello budget (max_hellos_per_window), now_ms documented as monotonic; nightly cargo-mutants and an SBOM in the Security workflow ([`a212995`](https://github.com/sorinirimies/church/commit/a2129952af0ef1c78bef62afd712f49075166463))
- **church-resilience:** No_std (default-features = false), and church-stm's atomically_now ([`4b7d94c`](https://github.com/sorinirimies/church/commit/4b7d94c31737ee7fbd9f3575120c5a901b8643bd))
- **church-resilience:** Tokio is an optional feature (on by default); any executor through a Timer ([`4a4f511`](https://github.com/sorinirimies/church/commit/4a4f5113ddc2d61152054f5152bb70abd4a5186d))

### 🐛 Bug fixes

- Windows: shorten a torn file through a handle that may write, ignore ConnectionReset on UDP receive; CI shows every Windows failure (--no-fail-fast) ([`d996f9d`](https://github.com/sorinirimies/church/commit/d996f9d665ec30b0e728e5d6b66645a3161f1ee6))
- **church-actor:** FileJournal stays unwind-safe, Exit keeps its discriminants; test: the 0.7 clock paths of church-resilience still import ([`071fb67`](https://github.com/sorinirimies/church/commit/071fb67556c593f29c8c5fa041ec2ce7156fdd27))
- **church-seal:** The hello budget is spent only by hellos that pass the tag and replay checks (forged floods no longer lock a peer out); feat(church-actor): DurableMap reports recovery, open_strict, keeps cut bytes aside ([`7a6138a`](https://github.com/sorinirimies/church/commit/7a6138a8f9a8c462c6206ffc1660c691c55289e0))

### 📚 Documentation

- README install section: defaults stay the full std build, three ways to build, feature table with defaults, a compatibility policy ([`603c6b5`](https://github.com/sorinirimies/church/commit/603c6b51d9a79178f08c7b7d6c06c7731d63928f))

### 🧪 Tests

- Integration tests for every crate pairing (durable saga on remote asks, monitor and breaker on one clock, hello flood on real UDP, sim vs Node, registry and saga log restart, one clock, supervised node); FileSagaLog cuts a torn end on open; Sealed::hellos_shed; crypto crates optimised in dev builds; gate check that every published crate is in an integration test ([`17faff1`](https://github.com/sorinirimies/church/commit/17faff1c2400f30673351605b41366552325b58c))
- **church-seal:** Close the mutation gaps (late hello for keys in use, offers pushed out, fingerprint, not_sent, rng passthrough); mutants.toml excludes zeroize-on-drop and the key-order flip ([`9551b32`](https://github.com/sorinirimies/church/commit/9551b32d734133aa4ca0e2352aec68631e4a6426))
- Journal corruption cases, runtime timer, a fuzz target for the resilience config ([`cd8efec`](https://github.com/sorinirimies/church/commit/cd8efec7608371a722f853cfccc934f1d58e45d9))
- **church-actor:** The journal tests remove their directories (125 were left in the temp directory) ([`ee7026e`](https://github.com/sorinirimies/church/commit/ee7026ef1e72dcb7977b3c1f6c751580be756cf9))

### 📦 Dependencies

- Nightly cargo update 2026-12-11 ([`3f18a66`](https://github.com/sorinirimies/church/commit/3f18a664ac1db2f8fa413a98431b41d523ef0d1b))
- Bump spin from 0.10.1 to 0.12.3 in /fuzz (#6) ([`6cd4f0b`](https://github.com/sorinirimies/church/commit/6cd4f0b98c1b2300028c553c264e8c95ae2178b0))
- Bump toml in /fuzz (#8) ([`da1f353`](https://github.com/sorinirimies/church/commit/da1f353c979903eb4a14f667157f7b80572c3229))
- Bump spin from 0.10.1 to 0.12.3 (#3) ([`0d36f15`](https://github.com/sorinirimies/church/commit/0d36f151bd809e409c3abe3d066aaf5247ef5764))
- Bump criterion from 0.5.1 to 0.8.2 (#2) ([`9f55e21`](https://github.com/sorinirimies/church/commit/9f55e2127a592581880cad85d65871999f6ee999))
- Bump toml from 0.9.12+spec-1.1.0 to 1.2.3+spec-1.1.0 (#4) ([`359dabc`](https://github.com/sorinirimies/church/commit/359dabc9d328cf2ac392a1c0d8c8a005d9b37b07))
- Bump hashbrown from 0.15.5 to 0.17.2 (#5) ([`ab94e1a`](https://github.com/sorinirimies/church/commit/ab94e1a19e5d6374b062c569e638b741e86996a3))

### 📦 Build

- Church-actor is a workspace dependency, so the version bump reaches church-sim ([`d6a0de4`](https://github.com/sorinirimies/church/commit/d6a0de4c358e096fc93974e3032c7dd15643fc28))

### 🔄 CI and release

- The nightly refreshes the cargo vet exemptions with the lockfile (GitHub and Gitea); supply-chain brought up to date with the merged bumps ([`cd8747b`](https://github.com/sorinirimies/church/commit/cd8747baa397d6c20164bf9cf9a196c799da19e4))
- Bump softprops/action-gh-release from 2 to 3 (#1) ([`c9d0d0a`](https://github.com/sorinirimies/church/commit/c9d0d0acc4388032a46573e7347efdd66fb502e8))
- The nightly never publishes unreleased work as a patch, and commits raised requirements without a release; semver job skips Dependabot bumps so auto-merge can run ([`7f40c45`](https://github.com/sorinirimies/church/commit/7f40c45aa607f57d256f706cd19d2ffbf30689b0))
- Dependabot also bumps Cargo requirements (workspace and fuzz), auto-merged when CI is green ([`3259ba7`](https://github.com/sorinirimies/church/commit/3259ba7a6aa6aabbb6e420cb9f7b6ff59b265640))

## [0.7.0](https://github.com/sorinirimies/church/compare/v0.6.0...v0.7.0) — 2026-12-10

### ✨ Features

- No_std (with alloc) for church-stm, church-schedule, church-saga and church-seal ([`1b8e6dd`](https://github.com/sorinirimies/church/commit/1b8e6ddf435ba4d12ca0dbbc355fa5da5a2cd57b))

### 📚 Documentation

- Roadmap from Noren's review of 0.6.0, sorted by what it unlocks ([`473de28`](https://github.com/sorinirimies/church/commit/473de2835a23d2886f1c18936ed0e0449d2ffc25))

### 📦 Dependencies

- Nightly cargo update 2026-12-10 ([`00fadae`](https://github.com/sorinirimies/church/commit/00fadae109e244fb3a6dc76420dea85d3bd0c6c4))

## [0.6.0](https://github.com/sorinirimies/church/compare/v0.5.2...v0.6.0) — 2026-12-10

### 🐛 Bug fixes

- **church-seal:** A recorded hello is refused unread, however often it is played ([`02a2c46`](https://github.com/sorinirimies/church/commit/02a2c4658e96d13ae74e6925f499689ce03a9d40))

### 📦 Dependencies

- Cargo update (what the Gitea nightlies picked up) ([`5a0a34e`](https://github.com/sorinirimies/church/commit/5a0a34e2456c6bb0266db2f91155ba97614e5823))

## [0.5.2](https://github.com/sorinirimies/church/compare/v0.5.1...v0.5.2) — 2026-12-09

### 🐛 Bug fixes

- **church-seal:** A recorded hello played again drew a 3 kB reply every time ([`ead63e0`](https://github.com/sorinirimies/church/commit/ead63e0d179a5e5d209efb6fff3ca54edd254bd7))

## [0.5.1](https://github.com/sorinirimies/church/compare/v0.5.0...v0.5.1) — 2026-12-09

### 🧪 Tests

- Church-integration, the crates together (checkout saga over actors behind policies, a sealed fleet through a real MQTT broker, church-seal over real UDP, actors sharing transactional state) ([`e5ac917`](https://github.com/sorinirimies/church/commit/e5ac9173a72f388dbe3bac18474400353db6b373))

## [0.5.0](https://github.com/sorinirimies/church/compare/v0.4.0...v0.5.0) — 2026-12-09

### ✨ Features

- **church-seal:** What a VPN data plane needs, and two rekey bugs fixed; church-schedule without tokio ([`0477270`](https://github.com/sorinirimies/church/commit/0477270726b25066953b3314b5bf4e35a5392105))

## [0.4.0](https://github.com/sorinirimies/church/compare/v0.3.0...v0.4.0) — 2026-12-09

### ✨ Features

- Church-seal, a secure channel with no I/O (hybrid post-quantum keys, a key per message); DynPolicy, observed, Retry::execute_if, SlidingWindowRateLimiter; saga run_all ([`e3e9144`](https://github.com/sorinirimies/church/commit/e3e9144f3a50a6d9ac30738c9b14d37d6a9c33e0))

### 📚 Documentation

- Haskell-map.md replaces arrow-map.md: what maps to what in Haskell (stm, retry, Cloud Haskell), where the Rust differs, the Kotlin parity ([`6ce310d`](https://github.com/sorinirimies/church/commit/6ce310dd1aa6e80db07a357f451ea8314e8c6f65))
- README redone: what each crate is for, a taste of each, costs in one table, how it is checked, what is not claimed ([`83b5237`](https://github.com/sorinirimies/church/commit/83b5237d2623dee032fb9eb065cfb1c5354e34c0))

## [0.3.0](https://github.com/sorinirimies/church/compare/v0.2.0...v0.3.0) — 2026-12-09

### ✨ Features

- **church-actor:** Forward secrecy for Sealed; hellos only the two identities can make; 100 nodes over real TCP in the MQTT tests ([`c02a5eb`](https://github.com/sorinirimies/church/commit/c02a5eb971d04662b447474deb9e306f10cde81d))

## [0.2.0](https://github.com/sorinirimies/church/compare/v0.1.2...v0.2.0) — 2026-12-09

### ✨ Features

- **church-actor:** Per-node identities with post-quantum hybrid keys (Sealed), ordered delivery, a journal that carries undelivered messages over a restart ([`cf02764`](https://github.com/sorinirimies/church/commit/cf02764493fa352ece5ac0e72bf12ea9c913eed8))
- **church-actor:** Questions across nodes, limits on what a peer can make a node hold, authenticated frames; a channel for the mailbox (5 to 18 times faster); askers of a dead actor are told ([`aa2d0ec`](https://github.com/sorinirimies/church/commit/aa2d0ec411c2e3b66485294e40d862c02dfe4f19))
- **church-actor:** MqttTransport (feature mqtt) with a Mosquitto test job; more tests for transport errors, stale acks and closed mailboxes ([`03642f4`](https://github.com/sorinirimies/church/commit/03642f4791bd1058c05e80a1613570ac2e67e49c))
- Church-actor - actors with a transactional mailbox, ask, supervision, and at-least-once message passing between nodes over any transport ([`6776c20`](https://github.com/sorinirimies/church/commit/6776c2034a9bd6a910ee48027cff922e48a4f818))
- **church-stm:** TMap grows its buckets (the table is one variable, doubled in one transaction) ([`98d26fe`](https://github.com/sorinirimies/church/commit/98d26fe251e3ed738108f64728d6c3d43e785e18))

### 🐛 Bug fixes

- **church-actor:** Only the node that was asked can answer a question, and only one of this life; MQTT node names cannot widen a subscription; bounded MQTT inbox; scale tests ([`24edf00`](https://github.com/sorinirimies/church/commit/24edf008c50a66cf5ab5a0e07a7b4c7ebebcc067))
- **church-actor:** A resent message could be acknowledged and dropped; numbers per receiving node; the last resend waits for its ack; late frames of an earlier session are ignored ([`a127006`](https://github.com/sorinirimies/church/commit/a127006bc140e76f3839fe99307ebb2eef458946))

### ⚡ Performance

- **church-resilience:** Bulkhead on a tokio Semaphore with atomic counts (was ten times a semaphore under contention, now equal) ([`46ffb88`](https://github.com/sorinirimies/church/commit/46ffb884b2a6ba7090399b692b538dcc625e330d))

### ♻️ Refactor

- **church-actor:** The MQTT transport on stem-mqtt-client instead of rumqttc; TLS; tests against stem-mqtt-broker in process ([`f58e5f8`](https://github.com/sorinirimies/church/commit/f58e5f85a52acafce643ba87886dc9df5d48137e))

### 📚 Documentation

- README rewritten around the five crates; church-actor README restructured and run as a doc test; gitea-microlab in remotes.nu ([`87296dc`](https://github.com/sorinirimies/church/commit/87296dcf9b7b901942f6ffd735f1fba3159c4bd9))
- The per-variable lock was measured; a lock-free read is not worth it ([`c0c5d11`](https://github.com/sorinirimies/church/commit/c0c5d1157449ed32b1ab7986e6d4fe654d052b2b))

### 🧪 Tests

- Redis store job in GitHub CI; interop check of the distributed limiter and breaker against the Kotlin kit (just interop-kotlin) ([`ea2c93c`](https://github.com/sorinirimies/church/commit/ea2c93c83e51bda7042edc6a7d3f9b1bf23cdf68))

### 📦 Dependencies

- Nightly cargo update 2026-12-09 ([`852976b`](https://github.com/sorinirimies/church/commit/852976b8f3f70d28713a98d92eb35be422552702))

## [0.1.2](https://github.com/sorinirimies/church/compare/v0.1.1...v0.1.2) — 2026-12-09

### ✨ Features

- **church-stm:** TQueue::snapshot (every item, in order, without removing any) ([`aa90df5`](https://github.com/sorinirimies/church/commit/aa90df5b232aae64b497f294c364f60d9f756536))

### 📦 Build

- Church-stm, church-schedule and church-saga promise Rust 1.90 (only church-resilience needs 1.93); the MSRV jobs check it ([`9a1576d`](https://github.com/sorinirimies/church/commit/9a1576d1489618d43cc5610cc5335065282464b4))

## [0.1.1](https://github.com/sorinirimies/church/compare/v0.1.0...v0.1.1) — 2026-12-09

### ✨ Features

- **church-stm:** Every transaction ends; TChan; TMap keys, retain, clear, get_or_insert_with; RateWindow::acquire_or_wait; TVar write/modify/swap_atomic ([`adb1797`](https://github.com/sorinirimies/church/commit/adb1797facafda4440e475218a0201c669bf7dd4))

### ♻️ Refactor

- **church-resilience:** Chaos generator and breaker listeners as transactional variables instead of mutexes ([`2cf1075`](https://github.com/sorinirimies/church/commit/2cf10755986b8b62650b939a2a8e2d3104e01d13))

## [0.1.0](https://github.com/sorinirimies/church/releases/tag/v0.1.0) — 2026-12-09

### ✨ Features

- **church-resilience:** RedisSharedStateStore (feature redis), tested against a server with just test-redis ([`cc46d9b`](https://github.com/sorinirimies/church/commit/cc46d9b400f9cde5f380c22b3dbffe3c6bb2a994))
- **church-stm:** TQueue as two persistent lists, TMap with a variable per key ([`1ab5ae9`](https://github.com/sorinirimies/church/commit/1ab5ae9a5411402812e40d5244c45aefee52f529))
- **church-resilience:** PolicyLayer, a policy as a tower layer (feature tower); a benchmark of one call through each pattern ([`34f5262`](https://github.com/sorinirimies/church/commit/34f52622a9eddf570c0dfc9f9460dc3652f45e6c))
- **church-resilience:** Sliding-window breakers, adaptive limiters, retries and hedges in the TOML configuration; waiting rate limiters; from_file ([`40bffbd`](https://github.com/sorinirimies/church/commit/40bffbdcad9a216b957ab163c06d87bb74fac104))
- **church-saga:** StepFailure and CompensationFailure are errors (Display, Error with the cause as source) ([`5d54a87`](https://github.com/sorinirimies/church/commit/5d54a87d2458a9b98c5ed9d862469dcc1d517512))
- Chaos, stream adapters (through_policy, retry_stream), TOML ResilienceConfig; docs: parity with the Kotlin kit ([`d23fbda`](https://github.com/sorinirimies/church/commit/d23fbdac914920684002c1cd2a2553bc8e9e5966))
- **church-resilience:** SharedStateStore, DistributedRateLimiter and DistributedCircuitBreaker (Kotlin-compatible string formats) ([`cbe23c3`](https://github.com/sorinirimies/church/commit/cbe23c35bf43474327695a9cf01b2407d09d578f))
- **church-resilience:** Failover with per-provider breakers, background health probing and a type-checked FailoverRegistry ([`982b019`](https://github.com/sorinirimies/church/commit/982b01901c43a2470f15d145c339178038a68029))
- **church-resilience:** Cache (TTL, LRU/LFU/FIFO, listeners, statistics, single-flight loading) and LoadingCache ([`a93b78d`](https://github.com/sorinirimies/church/commit/a93b78d0d93060278b5bcc1de56b5177719fb449))
- **church-resilience:** SlidingWindowCircuitBreaker, breaker state listeners, execute_or_fallback ([`fe8ad57`](https://github.com/sorinirimies/church/commit/fe8ad57307d456d2e4be199249420be5feff616a))
- Church-schedule (composable Schedule: recurs, constant, linear, exponential, fibonacci, and/or, take, within, jitter, caps, input predicates; retry, retry_if, retry_or_else, retry_with_history, Retrier, repeat family); Retry in church-resilience is built on it, with jitter ([`1968f12`](https://github.com/sorinirimies/church/commit/1968f12f9ac67661c4fc141f127879866c63589d))
- Church-saga (typed saga with compensations), church-resilience gains TimeLimiter and Hedge; READMEs for both ([`0d53149`](https://github.com/sorinirimies/church/commit/0d531497e1fbbf8a70220a15de51243001f48b87))
- **church-resilience:** CircuitBreaker, RateLimiter, AdaptiveLimiter, Retry with RetryBudget; Policy is generic over the closure (no lifetimes or boxing for the caller) ([`6c69d0d`](https://github.com/sorinirimies/church/commit/6c69d0d35cd6cd4e7d7fee61c714551b78d06094))
- Church-resilience foundation - Policy (composable, error type per call), Clock, Bulkhead on STM ([`e6b3eaf`](https://github.com/sorinirimies/church/commit/e6b3eaf5cf89da2c1eff5e158d41fdd6d0046530))
- **church-stm:** TMVar, TQueue, TBQueue, TArray, TMap and TSet (bucketed per-key conflicts), with waiting, back-pressure and concurrent tests ([`43cc5e0`](https://github.com/sorinirimies/church/commit/43cc5e06f916e49c922a4054603206951a0f4311))
- Church-stm - software transactional memory (TVar, atomically, retry, or_else; sync and async), counter, gauge, state machine, semaphore and rate window; stress, model, fuzz and loom checks ([`005b206`](https://github.com/sorinirimies/church/commit/005b2065fc4f8ecfe1bd393172319a6df778e4a0))

### 🐛 Bug fixes

- **church-resilience:** FailoverRegistry::get_or_create reported wrong types when another thread registered the name between its two looks ([`ab14046`](https://github.com/sorinirimies/church/commit/ab140469232147ce063f7c87cf8183d292645660))
- **church-resilience:** A call refused by an inner policy no longer raises the adaptive limit ([`b6f101e`](https://github.com/sorinirimies/church/commit/b6f101ee1f5c1c6197212f5463c7a2f420fb28d2))
- **church-resilience:** Races and edges in bulkhead, breakers, rate limiter, hedge, cache and shared state ([`ac207fb`](https://github.com/sorinirimies/church/commit/ac207fb3d3f1253e57b3cf6d4d458d6c84d59660))
- **church-schedule:** Jitter on the longest delay saturates instead of panicking; exponential from zero stays zero ([`b7e4103`](https://github.com/sorinirimies/church/commit/b7e41030ddac137f2c31ced35c7a65527dd1c93b))
- **church-stm:** A waiting transaction takes its waker back from every variable it read ([`add4b49`](https://github.com/sorinirimies/church/commit/add4b498f3ca485d15e2e92e15b38b3a23e493b3))
- Pin serde 1.0.228 (1.0.229 was yanked) ([`d254a8c`](https://github.com/sorinirimies/church/commit/d254a8c6ab46936ca59c6520033bae3240a8c6d3))
- MSRV 1.93 for the workspace (policy composition needs it; 1.92 and below fail on rust-lang#100013), tested on 1.93, 1.94, 1.95 ([`fb88c2b`](https://github.com/sorinirimies/church/commit/fb88c2bedc1d285477c375935f94b1ecdc7c765f))
- A retry that read nothing panics instead of sleeping forever; docs: what Arrow has, what the Kotlin kit adds, the plan ([`a1b7b1f`](https://github.com/sorinirimies/church/commit/a1b7b1fd341456a41cee709f5f989fa93b44bc1b))

### ⚡ Performance

- Per-variable commit (locks only the write set, never waits, spins then backs off); benchmark against Mutex and async-stm; loom still passes and still catches a removed validation ([`5156b89`](https://github.com/sorinirimies/church/commit/5156b89b1db60eea964ca784ade5ee8fb97e014c))

### ♻️ Refactor

- **church-resilience:** One core for both circuit breakers ([`2044a29`](https://github.com/sorinirimies/church/commit/2044a29554b31361e6951676b88d2e8f372847c3))

### 📚 Documentation

- Features, configuration, tower, examples and the cost of a policy in the READMEs; STM benchmark re-run; arrow-map brought up to date ([`12c0d02`](https://github.com/sorinirimies/church/commit/12c0d0235932e14fc49a29f74b188252748f4e60))
- README sections for every crate, what the STM commit really locks, the edges each pattern decides, arrow-map brought up to date ([`39ec95f`](https://github.com/sorinirimies/church/commit/39ec95f99b49ad1b9f7dabff83f6e864a0919033))

### 🧪 Tests

- Crate READMEs run as doc tests; an example for each crate; a lost compare-and-set and a listener with default methods ([`c924696`](https://github.com/sorinirimies/church/commit/c92469648dc8b53a286b1f63abeae62dc0985d4a))
- Coverage from 88% to 98% lines (defaults, sanitizing, cancellation, late completion, hedge, clones); just coverage-check (95%); publish list has all three crates in dependency order; README: install, how it is checked ([`4dead93`](https://github.com/sorinirimies/church/commit/4dead9322335343cfb9c2a4d4c79fb88c06daf53))

### 📦 Dependencies

- Serde 1.0.230 (what the Gitea nightlies had already picked up) ([`fc7a792`](https://github.com/sorinirimies/church/commit/fc7a792b1779d7551db13e79cb1efdd3c95830e3))

### 🔧 Chores

- Drop two unused workspace dependency entries; an expect message for the loom lock helper ([`1cef1f7`](https://github.com/sorinirimies/church/commit/1cef1f7e3a695be3d0c2b45f9e46846e23235a9a))
- The benchmark passes the lints (documented allow for the criterion macro) ([`991445e`](https://github.com/sorinirimies/church/commit/991445e0925d2a461a156ab0af89728bf4726acb))
- The benchmark passes the unwrap lint ([`9b296b7`](https://github.com/sorinirimies/church/commit/9b296b77f6605df8aeb5525d04f0406a77a09ecc))
- License MIT OR Apache-2.0 (both license files, in each crate too) ([`f4f0e71`](https://github.com/sorinirimies/church/commit/f4f0e7151ce9431646b549adce9bb89978ef40e4))


