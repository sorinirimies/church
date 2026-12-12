#!/usr/bin/env nu
# ──────────────────────────────────────────────────────────────────────────────
# Church — Fuzz every cargo-fuzz target for a while (nightly toolchain)
# ──────────────────────────────────────────────────────────────────────────────
# New targets are picked up automatically (cargo fuzz list). Stops at the first
# crash; the reproducer is in fuzz/artifacts/<target>/.
#
# cargo-fuzz needs nightly, and a nightly regression in any dependency would stop
# fuzzing altogether. So when the latest nightly cannot *build* the targets, the
# run falls back to an older nightly (FALLBACK_DAYS ago) and says so. A crash
# while fuzzing still fails the run.
#
# A target that runs few inputs a second gets a multiple of the time (WEIGHTS).
#
# Usage: nu scripts/ci/fuzz_all.nu [--secs 60]
# ──────────────────────────────────────────────────────────────────────────────

# How many days back the fallback nightlies are.
export const FALLBACK_DAYS = [7 14]

# How many times the time of an ordinary target a slow one gets. seal_resume
# builds two channels with ML-KEM keys for every input (some 50 inputs a second).
export const WEIGHTS = {seal_resume: 4}

# The seconds a target is fuzzed for: `secs`, times its weight if it has one.
export def secs_for [target: string, secs: int] {
    $secs * ($WEIGHTS | get --optional $target | default 1)
}

# The toolchains to try, newest first: nightly, then nightly-YYYY-MM-DD fallbacks.
export def toolchains [today: datetime] {
    ["nightly" ...($FALLBACK_DAYS | each {|d| $"nightly-(($today - ($d * 1day)) | format date '%Y-%m-%d')" })]
}

export def fuzz_args [toolchain: string, target: string, secs: int] {
    [$"+($toolchain)" fuzz run $target -- $"-max_total_time=($secs)"]
}

# The first toolchain that builds every fuzz target, installing dated ones on demand.
def pick_toolchain [] {
    for tc in (toolchains (date now)) {
        if $tc != "nightly" {
            print -e $"(ansi yellow)⚠(ansi reset) falling back to ($tc)"
            ^rustup toolchain install $tc --profile minimal --no-self-update
        }
        let built = ^cargo $"+($tc)" fuzz build | complete
        if $built.exit_code == 0 { return $tc }
        print -e ($built.stderr | lines | where {|l| $l =~ '^error' } | first 5 | str join "\n")
    }
    print -e $"(ansi red)✗(ansi reset) no nightly in (toolchains (date now)) builds the fuzz targets"
    exit 1
}

def main [--secs: int = 60] {
    let tc = pick_toolchain
    print $"toolchain=($tc)"
    let targets = ^cargo $"+($tc)" fuzz list | lines | where {|l| $l | is-not-empty }
    if ($targets | is-empty) { print -e "no fuzz targets"; exit 1 }
    for t in $targets {
        let s = secs_for $t $secs
        print -e $"(ansi cyan)▶(ansi reset) ($t) for ($s)s on ($tc)"
        ^cargo ...(fuzz_args $tc $t $s)
    }
}
