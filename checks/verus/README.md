# Verus: actor receiver-window arithmetic

`nu scripts/ci/verus.nu` verifies the body of `window_has_room` from
`crates/church-actor/src/delivery.rs`, extracted at each run and inserted into
`actor_window.rs.in`. The extractor rejects changed signatures, multiple
matches and bodies outside its deliberately restricted expression syntax. It
fails rather than silently verifying an older copy; update the extractor and its
unit tests if this function is refactored.

The proof covers every `u64` sequence and floor and every `usize` stored/window
count **provided `floor < u64::MAX`**. It proves that the next sequence always
has room and that a full window admits only the next sequence; it also checks
arithmetic overflow for that precondition. It does **not** prove that callers
meet the precondition, or verify sessions, sets, state transitions, liveness,
network behavior, or the actor protocol as a whole. It does not cover crypto.

## Pinned tool

Use Verus **0.2026.12.20.7c69201** and its Rust toolchain **1.100.1**. The
script checks the Verus version and accepts the executable path in `VERUS`;
otherwise it looks for `verus` on PATH. The toolchain must be installed for
rustup in the chosen `RUSTUP_HOME`. The official release is at:

<https://github.com/verus-lang/verus/releases/tag/release%2F0.2026.12.20.7c69201>

Verify the downloaded release asset's SHA-256 before use. For the common CI and
development hosts:

| Asset | SHA-256 |
|---|---|
| `verus-0.2026.12.20.7c69201-x86-linux.zip` | `eadaef1792343e7bb8c220d63411d228d898085f5a66bca79e15754cf443b365` |
| `verus-0.2026.12.20.7c69201-arm64-macos.zip` | `2b4d17369c8e8e19d20455cda8ac057685c0f0735483ea964f99f4c7ba56627c` |

For a temporary, non-system installation, set `RUSTUP_HOME` to a temporary
directory before `rustup toolchain install 1.100.1 --profile minimal
--no-self-update`, and set `VERUS` to the unpacked executable. Run from the
workspace root with both environment variables set. Remove the temporary
toolchain and archive afterward. Verus uses its bundled Z3.

`nu scripts/tests/test_verus.nu` tests extraction and failure cases without
requiring Verus. A deliberately broken `||` → `&&` receiver-window expression
must fail verification, not just the extraction tests.
