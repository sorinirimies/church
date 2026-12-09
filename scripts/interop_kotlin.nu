#!/usr/bin/env nu
# Run the Rust and the Kotlin distributed rate limiter and circuit breaker against ONE Redis and check each reads what the other wrote.
# Needs Docker (for Redis), a JDK and Gradle (for the Kotlin half, built from interop/kotlin against the published arrow-resilience-kit). Not run in CI.
#
#   nu scripts/interop_kotlin.nu
#   CHURCH_REDIS_URL=redis://host:6379/ nu scripts/interop_kotlin.nu      # a server you have (keys are unique per run, and left behind)

use test_redis.nu [run_args url_of CONTAINER]

# What each step must print: (who writes or reads, the command, the words expected).
export def plan [id: string] {
    [
        { who: rust,   cmd: [rl-acquire $"rust-($id)" 3 2], expect: "true,true",   why: "Rust takes 2 of 3" }
        { who: kotlin, cmd: [rl-acquire $"rust-($id)" 3 2], expect: "true,false",  why: "Kotlin sees Rust's 2 and gets the last one only" }
        { who: kotlin, cmd: [rl-acquire $"kt-($id)" 3 2],   expect: "true,true",   why: "Kotlin takes 2 of 3" }
        { who: rust,   cmd: [rl-acquire $"kt-($id)" 3 2],   expect: "true,false",  why: "Rust sees Kotlin's 2 and gets the last one only" }
        { who: rust,   cmd: [breaker-fail $"rb-($id)" 2 2], expect: "",            why: "Rust opens a breaker with 2 failures" }
        { who: kotlin, cmd: [breaker-state $"rb-($id)"],    expect: "Open",        why: "Kotlin sees it open" }
        { who: kotlin, cmd: [breaker-fail $"kb-($id)" 2 2], expect: "",            why: "Kotlin opens a breaker with 2 failures" }
        { who: rust,   cmd: [breaker-state $"kb-($id)"],    expect: "Open",        why: "Rust sees it open" }
        { who: rust,   cmd: [breaker-state $"fresh-($id)"], expect: "Closed",      why: "an untouched breaker is closed (Rust)" }
        { who: kotlin, cmd: [breaker-state $"fresh-($id)"], expect: "Closed",      why: "an untouched breaker is closed (Kotlin)" }
    ]
}

def run_step [step: record, kotlin_bin: string] {
    let out = if $step.who == rust {
        ^cargo run -q -p church-resilience --features redis --example interop -- ...$step.cmd | str trim
    } else {
        ^$kotlin_bin ...$step.cmd | str trim
    }
    let ok = ($out == $step.expect)
    let mark = if $ok { "✔" } else { "✗" }
    print $"  ($mark) ($step.who): ($step.cmd | str join ' ')  →  '($out)'   ($step.why)"
    $ok
}

def run_all [url: string] {
    print "▶ building the Kotlin half (gradle installDist)"
    ^gradle -q -p interop/kotlin installDist
    let kotlin_bin = ($env.PWD | path join interop/kotlin/build/install/church-interop/bin/church-interop)
    let id = (date now | format date "%s")
    with-env { CHURCH_REDIS_URL: $url } {
        let results = (plan $id | each {|s| run_step $s $kotlin_bin })
        if ($results | any {|r| not $r }) { error make { msg: "Rust and Kotlin disagree (see the ✗ lines above)" } }
    }
    print "✔ Rust and Kotlin read each other's rate limiter and circuit breaker state"
}

def main [] {
    if "CHURCH_REDIS_URL" in $env {
        run_all $env.CHURCH_REDIS_URL
        return
    }
    ^docker rm --force $CONTAINER | complete | ignore
    ^docker ...(run_args) | ignore
    let outcome = (try {
        let url = (url_of (^docker port $CONTAINER 6379))
        for _ in 1..50 {
            if (^docker exec $CONTAINER redis-cli ping | complete).stdout =~ "PONG" { break }
            sleep 100ms
        }
        run_all $url
        null
    } catch {|e| $e })
    ^docker rm --force $CONTAINER | complete | ignore
    if $outcome != null { error make { msg: $outcome.msg } }
}
