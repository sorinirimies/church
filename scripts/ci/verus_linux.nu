#!/usr/bin/env nu
# CI: download the pinned Linux verifier, validate it before extraction, and
# verify the production helper. The runner must already have Rust 1.100.1.
use verus.nu [VERSION]

export const SHA256 = "eadaef1792343e7bb8c220d63411d228d898085f5a66bca79e15754cf443b365"

export def verified_archive [data: binary, expected: string]: nothing -> bool {
    ($data | hash sha256) == $expected
}

def main [] {
    let dir = (mktemp -d)
    let archive = ($dir | path join "verus.zip")
    let asset = $"verus-($VERSION)-x86-linux.zip"
    let url = $"https://github.com/verus-lang/verus/releases/download/release%2F($VERSION)/($asset)"
    try {
        ^curl --fail --location --retry 3 --output $archive $url
        if not (verified_archive (open --raw $archive | into binary) $SHA256) {
            error make {msg: "Verus archive SHA-256 mismatch; refusing to extract"}
        }
        ^unzip -q $archive -d $dir
        let verus = ($dir | path join "verus-x86-linux" "verus")
        with-env { VERUS: $verus } { ^nu scripts/ci/verus.nu }
    } catch {|err|
        rm -rf $dir
        error make $err
    }
    rm -rf $dir
}
