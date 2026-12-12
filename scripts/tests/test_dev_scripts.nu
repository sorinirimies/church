#!/usr/bin/env nu
# ── Church · test_dev_scripts.nu ──────────────────────────────────
# The justfile's helpers: remotes, tools, Gitea dispatch, fuzzing.

use std/assert
use runner.nu *
use ../remotes.nu [REMOTES targets git_args]
use ../tools.nu [TOOLS TARGETS missing install_args]
use ../gitea_run.nu [dispatch_url]
use ../ci/fuzz_all.nu [fuzz_args toolchains secs_for FALLBACK_DAYS WEIGHTS]
use ../test_redis.nu [run_args url_of test_args CONTAINER]
use ../interop_kotlin.nu [plan]
use ../ci/coverage.nu [coverage_args run_with_target]

def "test remotes: all hosts, github first" [] {
    assert equal ($REMOTES | columns) ["origin" "gitea-starscream" "codeberg" "gitea-microlab"]
}

def "test remotes: unconfigured remotes are skipped" [] {
    assert equal (targets ["gitea-starscream" "upstream"]) ["gitea-starscream"]
    assert equal (targets []) []
}

def "test remotes: push carries tags and force only when asked" [] {
    assert equal (git_args push origin main) [push --follow-tags origin main]
    assert equal (git_args push origin main --force) [push --follow-tags --force origin main]
    assert equal (git_args push-tags origin main) [push origin --tags]
    assert equal (git_args pull origin main) [pull origin main]
}

def "test redis: the server is published on a free local port only" [] {
    let args = (run_args)
    assert ("127.0.0.1::6379" in $args)
    assert ($CONTAINER in $args)
    assert ("--rm" in $args)
}

def "test redis: the address comes from the published port" [] {
    assert equal (url_of "127.0.0.1:49153\n") "redis://127.0.0.1:49153/"
    assert equal (url_of "127.0.0.1:6380") "redis://127.0.0.1:6380/"
}

def "test redis: the tests run with the feature on" [] {
    assert equal (test_args) [test -p church-resilience --features redis --test redis]
}

def "test interop: every key is unique to the run and each side both writes and reads" [] {
    let steps = (plan "42")
    assert ($steps | all {|s| ($s.cmd | skip 1 | first) =~ "-42$" })
    assert equal ($steps | where who == rust | length) 5
    assert equal ($steps | where who == kotlin | length) 5
    # what one side writes the other side reads back
    assert equal ($steps | get 1.expect) "true,false"
    assert equal ($steps | get 5.expect) "Open"
}

def "test coverage: all features and the threshold are enforced" [] {
    assert equal (coverage_args) [llvm-cov --workspace --all-features --fail-under-lines 95]
}

def "test coverage: fresh target is cleaned and exit status is kept" [] {
    let root = (mktemp -d)
    let seen = ($root | path join "seen")
    let status = (run_with_target $root {
        $env.CARGO_TARGET_DIR | save --force $seen
        assert ($env.CARGO_TARGET_DIR | path exists)
        73
    })
    let target = (open --raw $seen)
    assert equal $status 73
    assert (not ($target | path exists))
    rm -rf $root
}

def "test coverage: subprocess failures clean the target and propagate" [] {
    let root = (mktemp -d)
    let seen = ($root | path join "seen")
    let status = (run_with_target $root {
        $env.CARGO_TARGET_DIR | save --force $seen
        (^nu -c 'exit 73' | complete).exit_code
    })
    assert equal $status 73
    assert (not ((open --raw $seen) | path exists))
    rm -rf $root
}

def "test tools: only the missing ones are installed" [] {
    assert equal (missing ($TOOLS | columns)) []
    assert ("git-cliff" in (missing []))
}

def "test tools: install args use the crate name and the lockfile" [] {
    assert equal (install_args cargo-machete) [install cargo-machete --locked]
    assert equal (install_args some-tool) [install some-tool --locked]
}

def "test tools: the gate tools are known" [] {
    assert ("cargo-machete" in ($TOOLS | columns))
}

def "test gitea_run: dispatch url" [] {
    let url = dispatch_url "http://h:3000/" "fuzz"
    assert ($url | str starts-with "http://h:3000/api/v1/repos/")
    assert ($url | str ends-with "/actions/workflows/fuzz.yml/dispatches")
    assert equal (dispatch_url "http://h" "ci.yml") (dispatch_url "http://h" "ci")
}

def "test fuzz_all: the chosen toolchain with a time limit" [] {
    assert equal (fuzz_args nightly parse 30) [+nightly fuzz run parse -- -max_total_time=30]
    assert equal (fuzz_args nightly-2026-10-25 parse 30) [+nightly-2026-10-25 fuzz run parse -- -max_total_time=30]
}

def "test fuzz_all: a slow target gets a multiple of the time, the others the time asked for" [] {
    assert equal (secs_for parse 60) 60
    assert equal (secs_for seal_resume 60) (60 * $WEIGHTS.seal_resume)
    assert ($WEIGHTS | values | all {|w| $w > 1 }) "a weight of 1 or less is not a weight"
}

def "test fuzz_all: every weighted target exists" [] {
    let targets = (open ($env.FILE_PWD | path join ".." ".." "fuzz" "Cargo.toml") | get bin | get name)
    for t in ($WEIGHTS | columns) {
        assert ($t in $targets) $"($t) has a weight and is not a fuzz target"
    }
}

def "test fuzz_all: latest nightly first then dated fallbacks" [] {
    let tcs = toolchains ("2026-11-01T12:00:00+00:00" | into datetime)
    assert equal $tcs [nightly nightly-2026-10-25 nightly-2026-10-18]
    assert equal ($tcs | length) (($FALLBACK_DAYS | length) + 1)
}

def "test tools: targets are rustup target triples" [] {
    for t in $TARGETS { assert ($t =~ '^[a-z0-9_]+(-[a-z0-9_]+){1,3}$') $"($t) is a target triple" }
}

def main [] { run-tests }
