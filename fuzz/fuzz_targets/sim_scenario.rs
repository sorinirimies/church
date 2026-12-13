//! Replay bounded fault traces and check deterministic delivery and at-most-once acceptance.
#![no_main]

use church_sim::{Fault, Scenario};
use libfuzzer_sys::fuzz_target;
use std::collections::BTreeSet;

fuzz_target!(|bytes: &[u8]| {
    let seed = bytes.first().copied().map_or(0, u64::from);
    let faults = bytes
        .iter()
        .take(64)
        .map(|&byte| match byte % 6 {
            0 => Fault::Partition("a".into(), "b".into()),
            1 => Fault::Heal,
            2 => Fault::Crash("a".into()),
            3 => Fault::Restart("a".into()),
            4 => Fault::Advance(u64::from(byte) * 2),
            _ => Fault::Loss {
                from: "b".into(),
                to: "a".into(),
                percent: byte % 101,
            },
        })
        .chain([Fault::Heal, Fault::Advance(4096)])
        .collect();
    let scenario = Scenario::new(seed, faults).expect("bounded trace");
    let replay = || {
        scenario.replay(
            |sim| {
                sim.add_node("a");
                sim.add_node("b").expose("sink");
                sim.send("a", "b", "sink", vec![0]);
            },
            |step, sim| {
                sim.send(
                    "a",
                    "b",
                    "sink",
                    vec![u8::try_from(step + 1).expect("bounded step")],
                );
            },
        )
    };
    let (a, b) = (replay(), replay());
    assert_eq!(a.received("b"), b.received("b"));
    assert_eq!(a.events("a"), b.events("a"));
    let mut seen = BTreeSet::new();
    for item in a.received("b") {
        assert!(
            seen.insert(&item.payload),
            "payload delivered more than once"
        );
    }
});
