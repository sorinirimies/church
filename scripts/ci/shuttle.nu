#!/usr/bin/env nu
# Exercise the STM synchronization seam with Shuttle's scheduler.
# Only this integration test is safe to run under the instrumented build.
export def shuttle_flags [existing: string]: nothing -> string {
    [$existing "--cfg shuttle"] | where {|flag| ($flag | str trim | is-not-empty) } | str join " " | str trim
}

export def shuttle_args []: nothing -> list<string> {
    [test --locked -p church-stm --test shuttle]
}

def main [] {
    with-env { RUSTFLAGS: (shuttle_flags ($env.RUSTFLAGS? | default "")) } {
        ^cargo ...(shuttle_args)
    }
}
