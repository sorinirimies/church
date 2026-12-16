#!/usr/bin/env nu
# Run cargo-mutants on one crate: switch each safeguard off in turn, and a test must fail every time.
#
# A mutant that makes the tests hang is caught as well as one that makes them fail (cargo-mutants exits 3 when
# the only trouble is timeouts); a survivor (exit 2) is a gap, and so is anything else.
#
# Usage: nu scripts/ci/mutants.nu church-seal

# What the exit code of cargo-mutants means for this gate: 0 clean, 3 timeouts only (caught), the rest a failure (2 survivors, 4 a red baseline).
export def passes [exit_code: int]: nothing -> bool {
    $exit_code in [0 3]
}

# The cargo arguments for one crate.
export def mutants_args [crate: string]: nothing -> list<string> {
    [mutants -p $crate --in-place --no-shuffle]
}

def main [crate: string] {
    let result = (^cargo ...(mutants_args $crate) | complete)
    print --no-newline $result.stdout
    print --no-newline --stderr $result.stderr
    if not (passes $result.exit_code) { exit $result.exit_code }
}
