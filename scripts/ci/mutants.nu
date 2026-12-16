#!/usr/bin/env nu
# Run cargo-mutants on one crate: switch each safeguard off in turn, and a test must fail every time.
#
# A mutant that makes the tests hang is caught as well as one that makes them fail. cargo-mutants exits 3 when
# a mutant timed out, and that code hides exit 2 (survivors): with both, it is 3. So a 3 passes only when the
# list of survivors (mutants.out/missed.txt) is empty. Exit 4 is a baseline that fails before any mutant is
# tried: nothing was checked, and that is a failure like any other code.
#
# Usage: nu scripts/ci/mutants.nu church-seal

# Where cargo-mutants lists the mutants no test caught.
export const MISSED = "mutants.out/missed.txt"

# What a run means for this gate: clean (0), or timeouts (3) with no survivor; the rest is a failure.
export def passes [exit_code: int, missed: int]: nothing -> bool {
    $missed == 0 and ($exit_code in [0 3])
}

# How many survivors a missed.txt lists (0 when there is no such file).
export def missed_count [path: string]: nothing -> int {
    if not ($path | path exists) { return 0 }
    open --raw $path | lines | where { |line| ($line | str trim) != "" } | length
}

# The cargo arguments for one crate.
export def mutants_args [crate: string]: nothing -> list<string> {
    [mutants -p $crate --in-place --no-shuffle]
}

def main [crate: string] {
    # a list left by an earlier run must not be read as this run's
    if ($MISSED | path exists) { rm $MISSED }
    let result = (^cargo ...(mutants_args $crate) | complete)
    print --no-newline $result.stdout
    print --no-newline --stderr $result.stderr
    let missed = (missed_count $MISSED)
    if not (passes $result.exit_code $missed) {
        exit (if $result.exit_code == 0 { 2 } else { $result.exit_code })
    }
}
