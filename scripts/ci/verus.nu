#!/usr/bin/env nu
# Verify the production receiver-window helper, not a separately maintained model.
# Requires Verus 0.2026.12.20.7c69201 and its matching rustup toolchain.

export const VERSION = "0.2026.12.20.7c69201"
const SIGNATURE = 'fn window_has_room(floor: u64, seq: u64, stored: usize, window: usize) -> bool {'
const MARKER = '/* PRODUCTION_BODY */'

# Reject signature changes, duplicates, and nested braces rather than verify a stale model.
export def window_body [source: string]: nothing -> string {
    let parts = ($source | split row $SIGNATURE)
    if ($parts | length) != 2 {
        error make {msg: "expected exactly one production window_has_room signature"}
    }
    let after = ($parts | get 1)
    let close = ($after | str index-of "\n}")
    if $close == -1 {
        error make {msg: "missing window_has_room closing brace"}
    }
    let body = ($after | str substring 0..<$close)
    # Only the simple expression syntax here is supported. In particular reject
    # comments, strings and braces, which could conceal an early closing brace.
    if ($body | str trim | is-empty) or not ($body =~ '^[a-zA-Z0-9_ <>=!&|+()\n\r\t-]*$') {
        error make {msg: "unexpected or empty window_has_room body; update proof extraction"}
    }
    $body
}

export def make_proof [source: string, template: string]: nothing -> string {
    if (($template | split row $MARKER | length) != 2) {
        error make {msg: "expected exactly one production body marker"}
    }
    $template | str replace $MARKER (window_body $source)
}

def main [] {
    let verus = ($env.VERUS? | default "verus")
    let version = (do { ^$verus --version } | complete)
    let versions = ($version.stdout | lines | each {|line| $line | str trim })
    if $version.exit_code != 0 or ($"Version: ($VERSION)" not-in $versions) {
        error make {msg: $"expected Verus ($VERSION); set VERUS to its executable\n($version.stderr)"}
    }
    let source = (open --raw crates/church-actor/src/delivery.rs)
    let template = (open --raw checks/verus/actor_window.rs.in)
    let proof = (make_proof $source $template)
    let dir = (mktemp -d)
    let file = ($dir | path join "actor_window.rs")
    $proof | save $file
    let result = (do { ^$verus $file } | complete)
    rm -rf $dir
    print -n $result.stdout
    if ($result.stderr | is-not-empty) { print -e -n $result.stderr }
    if $result.exit_code != 0 { exit $result.exit_code }
}
