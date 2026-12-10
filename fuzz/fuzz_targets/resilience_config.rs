#![no_main]
//! `church_resilience::ResilienceConfig` fed any text: a stranger's TOML must give an error, never a panic, and whatever parses must also build
//! (no value in a file may make `build` panic: zero sizes, huge durations, empty names).

use church_resilience::ResilienceConfig;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|text: &str| {
    if let Ok(config) = ResilienceConfig::from_toml(text) {
        let built = config.build();
        // asking for a name that is not there is an error, not a panic
        let _ = built.retry("\u{0}");
        let _ = built.circuit_breaker("");
    }
});
