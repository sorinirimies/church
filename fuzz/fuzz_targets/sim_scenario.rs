//! Replay bounded fault traces, storage faults included, and check deterministic delivery, at-most-once acceptance, a journal that replays the
//! same and recovers only records that were appended, and a fixture that reads back to the scenario it was written from. Arbitrary text fed to
//! `Scenario::from_fixture` either fails or parses to a scenario that writes and reads back equal.
#![no_main]

use church_sim::{Fault, Journal, Scenario};
use libfuzzer_sys::fuzz_target;
use std::collections::BTreeSet;

/// The journal frame besides its payload (a length and a checksum). `church_sim` keeps it private, so a torn write is sized from this copy:
/// the scenario refuses one that keeps the whole frame, and that refusal panics below.
const FRAME_BYTES: usize = 8;

/// A record of 1 to 32 bytes, derived from `byte` so that the contents vary.
fn record(byte: u8, len: u8) -> Vec<u8> {
    let n = 1 + usize::from(len % 32);
    (0..n)
        .map(|k| byte.wrapping_add(u8::try_from(k).expect("below 32")))
        .collect()
}

fn check_journal(faults: &[Fault], journal: &Journal) {
    let appended: Vec<&Vec<u8>> = faults
        .iter()
        .filter_map(|fault| match fault {
            Fault::Append(record) => Some(record),
            _ => None,
        })
        .collect();
    let torn = faults
        .iter()
        .any(|fault| matches!(fault, Fault::TornAppend { .. }));
    let recovered = journal.recover();
    // every recovered record was appended, in the order it was appended
    let mut appended = appended.into_iter();
    for item in &recovered.records {
        assert!(
            appended.any(|record| record == item),
            "recovered a record that was never appended"
        );
    }
    // without a torn write the durable bytes are whole frames, so the reader never meets damage
    if !torn {
        assert!(!recovered.damaged_tail, "damage without a torn write");
    }
}

fuzz_target!(|bytes: &[u8]| {
    let seed = bytes.first().copied().map_or(0, u64::from);
    let faults: Vec<Fault> = bytes
        .iter()
        .enumerate()
        .take(64)
        .map(|(i, &byte)| {
            let next = bytes.get(i + 1).copied().unwrap_or(byte);
            match byte % 11 {
                0 => Fault::Partition("a".into(), "b".into()),
                1 => Fault::Heal,
                2 => Fault::Crash("a".into()),
                3 => Fault::Restart("a".into()),
                4 => Fault::Advance(u64::from(byte) * 2),
                5 => Fault::Loss {
                    from: "b".into(),
                    to: "a".into(),
                    percent: byte % 101,
                },
                6 => Fault::Append(record(byte, next)),
                7 => Fault::FailAppend(record(byte, next)),
                8 => {
                    let record = record(byte, next);
                    let kept = usize::from(next) % (record.len() + FRAME_BYTES);
                    Fault::TornAppend { record, kept }
                }
                9 => Fault::Sync,
                _ => Fault::FailSync,
            }
        })
        .chain([Fault::Heal, Fault::Advance(4096)])
        .collect();
    let scenario = Scenario::new(seed, faults.clone()).expect("bounded trace");
    let replay = || {
        scenario.replay_with_journal(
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
    let ((a, journal_a), (b, journal_b)) = (replay(), replay());
    assert_eq!(a.received("b"), b.received("b"));
    assert_eq!(a.events("a"), b.events("a"));
    assert_eq!(journal_a, journal_b);
    check_journal(&faults, &journal_a);
    let mut seen = BTreeSet::new();
    for item in a.received("b") {
        assert!(
            seen.insert(&item.payload),
            "payload delivered more than once"
        );
    }
    let written = scenario.to_fixture().expect("a bounded trace writes");
    assert_eq!(
        Scenario::from_fixture(&written).expect("a written fixture reads back"),
        scenario
    );
    // arbitrary text: rejected, or it parses and then writes and reads back to the same scenario
    if let Ok(text) = std::str::from_utf8(bytes) {
        if let Ok(parsed) = Scenario::from_fixture(text) {
            let canonical = parsed.to_fixture().expect("a parsed fixture writes");
            assert_eq!(
                Scenario::from_fixture(&canonical).expect("a written fixture reads back"),
                parsed
            );
        }
    }
});
