#!/usr/bin/env nu
# ──────────────────────────────────────────────────────────────────────────────
# Church — the crates that run without the standard library, built for chips
# ──────────────────────────────────────────────────────────────────────────────
# Builds and lints each no_std crate for a RISC-V microcontroller (ESP32-C3/C6
# class, with atomics) and an ARM Cortex-M4F, and runs the no_std tests of
# church-stm and church-seal on the host. Installs the two targets when they are missing.
#
# Usage: nu scripts/ci/no_std.nu
# ──────────────────────────────────────────────────────────────────────────────

# The targets: 32-bit chips without 64-bit atomics, where no_std mistakes show.
export const TARGETS = ["riscv32imac-unknown-none-elf" "thumbv7em-none-eabihf"]

# A chip with no atomic compare-and-swap at all (ESP32-C3 class): no `Arc`.
export const NO_ATOMICS = "riscv32imc-unknown-none-elf"

# Each crate, the cargo arguments that build it without the standard library, and whether it needs atomic compare-and-swap.
export const CRATES = [
    [crate args needs_atomics];
    [church-clock [--no-default-features] false]
    [church-stm [--no-default-features] true]
    [church-schedule [--no-default-features] true]
    [church-saga [--no-default-features] false]
    [church-seal [--no-default-features] false]
    [church-resilience [--no-default-features] true]
]

# The cargo arguments for one crate on one target.
export def build_args [crate: string, args: list<string>, target: string]: nothing -> list<string> {
    [clippy -p $crate ...$args --target $target -- -D warnings]
}

def main [] {
    let installed = (^rustup target list --installed | lines)
    for t in ($TARGETS | append $NO_ATOMICS) {
        if $t not-in $installed { ^rustup target add $t }
    }
    for c in $CRATES {
        let targets = if $c.needs_atomics { $TARGETS } else { $TARGETS | append $NO_ATOMICS }
        for t in $targets {
            print $"  ($c.crate) on ($t)"
            ^cargo ...(build_args $c.crate $c.args $t)
        }
    }
    print "  the no_std tests, linted and run on the host"
    ^cargo clippy -p church-stm --no-default-features --tests -- -D warnings
    ^cargo clippy -p church-seal --no-default-features --tests -- -D warnings
    ^cargo clippy -p church-resilience --no-default-features --tests -- -D warnings
    ^cargo clippy -p church-schedule --no-default-features --test neutral_runner -- -D warnings
    ^cargo test -p church-schedule --no-default-features --test neutral_runner
    ^cargo test -p church-stm --no-default-features --test without_std
    ^cargo test -p church-seal --no-default-features --test without_std
    ^cargo test -p church-resilience --no-default-features --test without_std
    print "  church-resilience on smol, without tokio"
    ^cargo test -p church-resilience --no-default-features --features std --test without_tokio
}
