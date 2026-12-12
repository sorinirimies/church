#!/usr/bin/env nu
# Run coverage in an isolated target. Old target/debug/build test binaries can be
# picked up by llvm-cov even after its normal clean, inflating missed lines.

export def coverage_args [] {
    [llvm-cov --workspace --all-features --fail-under-lines 95]
}

# The caller supplies the temporary root and operation so cleanup and failure
# propagation can be tested without building the workspace.
export def run_with_target [root: string, operation: closure]: nothing -> int {
    let target = (mktemp -d --tmpdir-path $root "church-coverage-XXXXXXXX")
    let status = try {
        with-env {CARGO_TARGET_DIR: $target} { do $operation }
    } catch {|error|
        rm -rf $target
        error make $error
    }
    rm -rf $target
    $status
}

def main [] {
    let root = (mktemp -d)
    let status = try {
        run_with_target $root {
            let result = (^cargo ...(coverage_args) | complete)
            print --no-newline $result.stdout
            print --no-newline --stderr $result.stderr
            $result.exit_code
        }
    } catch {|error|
        rm -rf $root
        error make $error
    }
    rm -rf $root
    if $status != 0 { exit $status }
}
