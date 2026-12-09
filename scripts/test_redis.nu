#!/usr/bin/env nu
# ──────────────────────────────────────────────────────────────────────────────
# Church — The Redis store against a real server
# ──────────────────────────────────────────────────────────────────────────────
# Starts a Redis in Docker on a free local port, runs crates/church-resilience/
# tests/redis.rs with CHURCH_REDIS_URL pointing at it, and removes the container
# whatever the tests did. Without CHURCH_REDIS_URL those tests skip themselves.
#
# Usage:
#   nu scripts/test_redis.nu                 # start, test, stop
#   CHURCH_REDIS_URL=redis://host:6379/ nu scripts/test_redis.nu   # use a server you have
# ──────────────────────────────────────────────────────────────────────────────

export const IMAGE = "redis:7-alpine"
export const CONTAINER = "church-test-redis"

# The docker arguments that start the server, publishing its port on a free local one.
export def run_args [] {
    [run --detach --rm --name $CONTAINER --publish "127.0.0.1::6379" $IMAGE]
}

# The address of the server from what `docker port <container> 6379` prints ("127.0.0.1:49153").
export def url_of [published: string] {
    let port = ($published | lines | first | str trim | split row ":" | last)
    $"redis://127.0.0.1:($port)/"
}

# The cargo arguments that run the Redis tests.
export def test_args [] {
    [test -p church-resilience --features redis --test redis]
}

def run_tests [url: string] {
    print $"▶ cargo (test_args | str join ' ')   \(CHURCH_REDIS_URL=($url)\)"
    with-env { CHURCH_REDIS_URL: $url } { ^cargo ...(test_args) }
}

def main [] {
    if "CHURCH_REDIS_URL" in $env {
        run_tests $env.CHURCH_REDIS_URL
        return
    }
    ^docker rm --force $CONTAINER | complete | ignore
    ^docker ...(run_args) | ignore
    let outcome = (try {
        let url = (url_of (^docker port $CONTAINER 6379))
        # the server answers a moment after the container starts
        for _ in 1..50 {
            if (^docker exec $CONTAINER redis-cli ping | complete).stdout =~ "PONG" { break }
            sleep 100ms
        }
        run_tests $url
        null
    } catch {|e| $e })
    ^docker rm --force $CONTAINER | complete | ignore
    if $outcome != null { error make { msg: $"the Redis tests failed: ($outcome.msg)" } }
}
