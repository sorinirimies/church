#!/usr/bin/env nu
# ──────────────────────────────────────────────────────────────────────────────
# Church — `#[allow]` that should be `#[expect]`
# ──────────────────────────────────────────────────────────────────────────────
#   nu scripts/ci/lint_audit.nu          list every #[allow(..)] / #![allow(..)]; exit 1 when there are some
#   nu scripts/ci/lint_audit.nu --fix    rewrite them to #[expect(..)], then run `just check-all`
# `#[expect]` fails the build when the lint no longer fires, so a suppression cannot outlive
# its cause. A line ending in `// keep-allow` stays (a lint that only fires on some targets).
# ──────────────────────────────────────────────────────────────────────────────

const KEEP = "// keep-allow"

# The `#[allow(` / `#![allow(` lines of a Rust source: [{ line, text }], 1-based.
export def allows_in [text: string]: nothing -> list<record<line: int, text: string>> {
    $text | lines | enumerate
    | where {|r| ($r.item =~ '^\s*#!?\[allow\(') and not ($r.item | str contains $KEEP) }
    | each {|r| { line: ($r.index + 1), text: ($r.item | str trim) } }
}

# The source with every audited `allow` turned into `expect`.
export def to_expect [text: string]: nothing -> string {
    $text | lines
    | each {|l|
        if ($l =~ '^\s*#!?\[allow\(') and not ($l | str contains $KEEP) {
            $l | str replace --regex '^(\s*#!?\[)allow\(' '${1}expect('
        } else { $l }
    }
    | str join "\n"
    | $in + (if ($text | str ends-with "\n") { "\n" } else { "" })
}

def sources [] {
    glob **/*.rs --exclude [target/** fuzz/target/** **/target/**]
}

def main [--fix] {
    mut found = 0
    for f in (sources) {
        let text = (open --raw $f | decode utf-8)
        let hits = (allows_in $text)
        if ($hits | is-empty) { continue }
        $found = $found + ($hits | length)
        for h in $hits { print $"($f):($h.line): ($h.text)" }
        if $fix { to_expect $text | save --force --raw $f }
    }
    if $found == 0 { print "✅ no #[allow] to audit"; return }
    if $fix { print $"✏️  ($found) rewritten to #[expect]: run `just check-all`; a lint that does not fire is now an error (remove it, or mark the line `// keep-allow`)" } else {
        print -e $"❌ ($found) #[allow]: use #[expect] (`nu scripts/ci/lint_audit.nu --fix`) or mark `// keep-allow`"
        exit 1
    }
}
