#!/usr/bin/env nu
# Test the MQTT transport of church-actor against a real broker: start Mosquitto in Docker on a free local port, run tests/mqtt.rs with CHURCH_MQTT_URL pointing at it, and remove
# the container whatever the tests did. Without CHURCH_MQTT_URL those tests skip themselves.
#
#   nu scripts/test_mqtt.nu                       # start, test, stop
#   CHURCH_MQTT_URL=host:1883 nu scripts/test_mqtt.nu   # use a broker you have

export const IMAGE = "eclipse-mosquitto:2"
export const CONTAINER = "church-test-mqtt"

# The docker arguments that start the broker (anonymous, on a free local port): Mosquitto 2 only listens locally without a config.
export def mqtt_run_args [] {
    [run --detach --rm --name $CONTAINER --publish "127.0.0.1::1883" $IMAGE sh -c "printf 'listener 1883\nallow_anonymous true\n' > /tmp/m.conf && exec mosquitto -c /tmp/m.conf"]
}

# `host:port` from what `docker port <container> 1883` prints ("127.0.0.1:49153").
export def mqtt_addr_of [published: string] {
    $published | lines | first | str trim
}

# The cargo arguments that run the MQTT tests.
export def mqtt_test_args [] {
    [test -p church-actor --features mqtt --test mqtt]
}

def run_tests [addr: string] {
    print $"▶ cargo (mqtt_test_args | str join ' ')   \(CHURCH_MQTT_URL=($addr)\)"
    with-env { CHURCH_MQTT_URL: $addr } { ^cargo ...(mqtt_test_args) }
}

def main [] {
    if "CHURCH_MQTT_URL" in $env {
        run_tests $env.CHURCH_MQTT_URL
        return
    }
    ^docker rm --force $CONTAINER | complete | ignore
    ^docker ...(mqtt_run_args) | ignore
    let outcome = (try {
        let addr = (mqtt_addr_of (^docker port $CONTAINER 1883))
        # the broker logs "running" a moment after the container starts
        for _ in 1..100 {
            if (^docker logs $CONTAINER | complete | get stdout stderr | str join | str contains "running") { break }
            sleep 100ms
        }
        run_tests $addr
        null
    } catch {|e| $e })
    ^docker rm --force $CONTAINER | complete | ignore
    if $outcome != null { error make { msg: $"the MQTT tests failed: ($outcome.msg)" } }
}
