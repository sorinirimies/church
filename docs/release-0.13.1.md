# Release preparation: 0.13.1 (not released)

## Compatibility and version recommendation

**Recommend 0.14.0**, despite the working title: `cargo semver-checks --workspace --baseline-rev v0.13.0 --release-type patch` reports no API break, but cannot detect behavioral changes. `NodeId::new` previously accepted names of any length and now panics for names longer than 65,531 bytes; legacy dedupe snapshots in the reserved range are rejected. The default node also refuses more than 4,096 concurrent waiting asks. These can break existing users and persisted data. Under the workspace's 0.x rule, a breaking change calls for a minor bump. `NodeLimits` and `NodeId::try_new` are additive; they do not themselves require a minor bump. The owner should decide whether to accept these compatibility breaks or defer them before releasing a patch.

## Changes

### church-actor

- Node names are limited to **65,531 UTF-8 bytes**. `NodeId::new` panics above the limit; use `NodeId::try_new` for untrusted input. Legacy deduplication snapshots containing 65,532–65,535-byte names are rejected because a legacy encoder may have truncated longer names to those lengths. Recovery records these as dedupe errors. Old journal entries with now-invalid peer names are skipped and counted; inspect the saved original and reconcile.
- `Node::new_with_limits` takes `NodeLimits` to bound concurrent waiting remote asks, including those waiting to send. The default is 4,096; exceeding it returns `RemoteAskError::TooManyWaiting` and cancellation frees capacity.
- `MemoryNetwork::bounded` provides bounded per-endpoint inboxes. A full inbox returns `BoundedMemoryError::Full`; a duplicated send can enqueue one copy before failing. The original `MemoryNetwork::new` remains unbounded.
- `DurableMap` syncs its damage sidecar before truncation, and syncs its directory on Unix; sync failures leave the original intact. On other platforms directory sync is unavailable. `FileJournal` syncs a uniquely named full `.damaged-<time>` copy before replacing a damaged or malformed journal.
- DurableMap replay uses checked record bounds, including the checksum end, so a four-byte `fb ff ff ff` length cannot overflow a 32-bit address. An out-of-range record is handled as a torn tail under the existing recovery heuristic.

### church-seal

- Once a hello or resumption request has been issued, or state imported, `numbering_hellos_from` cannot lower the hello counter. Before first use a caller may still choose the initial number.
- Byte-layout checks exercise the hello, data, replay, session and checkpoint parsing seams. The committed seal vectors remain unchanged.

### Bounded verification

`just kani` is separate from the quality gate and limits each harness to two minutes. Actor: frame decoding up to 32 bytes; CRC reference up to 8 bytes and single-bit changes in 1–2 bytes; partial journal headers of 1–3 bytes; eight bit positions of the first checksum byte in one fixed 17-byte CRC delete; and delivery window arithmetic with values 0–7. Clock: all pairs of `u64` deadline readings. Schedule: the first two linear retries with `u32` millisecond bases and caps. Saga: all cuts of a five-byte body plus four-byte checksum at the framing seam, one-bit changes to a one-byte CRC input, and eight bit positions in the first checksum byte of a fixed 13-byte record. Seal: parser inputs up to 40 bytes and one fixed 2,304-byte offer followed by up to 40 answer bytes. These are bounded checks, not proofs of protocols, cryptography, replay as a whole, filesystem durability or concurrency. A two-timer ordering proof and a saga full-record bit-flip proof exceeded two minutes and were dropped; see the roadmap for limitations.

## One-way CRC32C warning (from 0.13.0)

New actor durable-map and journal and saga file-log records use CRC32C; readers still accept legacy FNV-1a records. Older binaries cannot read the new records and may cut a log at the first one. Back up independently before upgrading, and do not open upgraded files with 0.12.0. Actor journal recovery in 0.12.0 can rewrite the readable prefix without a backup. A damage copy is not a substitute for an independent rollback backup.

## Proposed conventional commits

These are suggestions for grouping the uncommitted changes, not commits already made. Keep the generated `CHANGELOG.md` out of this preparation; git-cliff derives it from commits.

### church-actor

- `feat(actor): bound node names and waiting remote asks`
- `feat(actor): add bounded in-memory transport queues`
- `fix(actor): sync recovery copies and check durable record bounds`
- `test(actor): model-check frame, checksum, journal and window bounds`

### church-seal

- `fix(seal): prevent lowering hello counters after use`
- `test(seal): check bounded byte layouts without changing vectors`

### church-saga

- `test(saga): check bounded file-log framing and checksums`

### church-clock and church-schedule

- `test(clock): model-check deadline comparisons`
- `test(schedule): model-check capped linear delays`

### Workspace

- `ci: add optional time-bounded Kani workflows`
- `docs: describe bounded verification and release compatibility`
