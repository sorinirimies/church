#!/usr/bin/env nu
# ──────────────────────────────────────────────────────────────────────────────
# Church — every published crate is in an integration test
# ──────────────────────────────────────────────────────────────────────────────
# The crates are meant to be used together, so each one must appear in at least one
# test of `crates/church-integration/tests`, which holds the tests of the crates
# together. A crate that no integration test uses is a crate whose combinations
# nobody checks. Adding a crate to PUBLISH makes this fail until a test uses it.
#
# Usage: nu scripts/ci/integration_coverage.nu
# ──────────────────────────────────────────────────────────────────────────────

use ../project.nu [PUBLISH]

export const TESTS = "crates/church-integration/tests"

# The crates of `crates` that none of the `sources` (the text of the integration tests) mentions by its Rust name.
export def uncovered [crates: list<string>, sources: list<string>]: nothing -> list<string> {
    $crates | where {|c|
        let name = ($c | str replace --all "-" "_")
        # the path in code (`church_stm::`) or a `use church_stm` / `church_stm::{` import: the crate's name followed by `::`
        not ($sources | any {|s| $s | str contains $"($name)::" })
    }
}

# How many tests files each crate appears in, for the report.
export def appearances [crates: list<string>, sources: record]: nothing -> table<crate: string, files: int> {
    $crates | each {|c|
        let name = ($c | str replace --all "-" "_")
        {crate: $c, files: ($sources | values | where {|s| $s | str contains $"($name)::" } | length)}
    }
}

def main [] {
    let files = (glob $"($TESTS)/*.rs")
    let sources = ($files | each {|f| {name: ($f | path basename), text: (open --raw $f)} })
    let by_file = ($sources | reduce --fold {} {|it, acc| $acc | insert $it.name $it.text })
    let missing = (uncovered $PUBLISH ($sources | get text))
    for row in (appearances $PUBLISH $by_file) {
        print $"  ($row.crate | fill --width 18) in ($row.files) integration test file\(s)"
    }
    if ($missing | is-not-empty) {
        print $"(ansi red)✗ no integration test uses: ($missing | str join ', ')(ansi reset)"
        exit 1
    }
    print $"(ansi green)✔ every published crate is in an integration test(ansi reset)"
}
