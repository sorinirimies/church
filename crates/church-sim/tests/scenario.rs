//! Reproduce a fault sequence with the same topology and seed.
use church_sim::{Fault, FixtureError, Journal, Scenario, Sim, StorageError};
use proptest::prelude::*;

#[test]
fn replay_reproduces_delivery_after_a_partition_heals() {
    let scenario = Scenario::new(
        17,
        vec![
            Fault::Partition("a".into(), "b".into()),
            Fault::Advance(75),
            Fault::Heal,
            Fault::Advance(1000),
        ],
    )
    .expect("bounded scenario");
    let replay = || {
        scenario.replay(
            |sim| {
                sim.add_node("a");
                sim.add_node("b").expose("sink");
            },
            |step, sim| {
                if step == 0 {
                    sim.send("a", "b", "sink", vec![1]);
                }
                if step == 1 {
                    assert!(sim.received("b").is_empty());
                }
            },
        )
    };
    let (a, b) = (replay(), replay());
    assert_eq!(a.received("b").len(), 1);
    assert_eq!(a.received("b"), b.received("b"));
    assert_eq!(a.events("a"), b.events("a"));
    assert!(Scenario::new(0, vec![Fault::Heal; Scenario::MAX_FAULTS + 1]).is_none());
}

#[test]
fn replay_applies_loss_on_one_link_and_a_crash_with_its_restart() {
    let scenario = Scenario::new(
        5,
        vec![
            Fault::Loss {
                from: "a".into(),
                to: "b".into(),
                percent: 100,
            },
            Fault::Advance(40),
            Fault::Crash("a".into()),
            Fault::Loss {
                from: "a".into(),
                to: "b".into(),
                percent: 0,
            },
            Fault::Restart("a".into()),
            Fault::Advance(10_000),
        ],
    )
    .expect("bounded scenario");
    let replay = || {
        scenario.replay(
            |sim| {
                sim.add_node("a");
                sim.add_node("b").expose("sink");
            },
            |step, sim| match step {
                0 => {
                    sim.send("a", "b", "sink", vec![1]);
                }
                // every frame of the link was lost, and the node that would send again is gone
                1 | 2 => assert!(sim.received("b").is_empty()),
                // the new life sends on a link that loses nothing
                4 => {
                    sim.send("a", "b", "sink", vec![2]);
                }
                _ => {}
            },
        )
    };
    let (a, b) = (replay(), replay());
    let payloads: Vec<u8> = a.received("b").iter().map(|r| r.payload[0]).collect();
    assert_eq!(payloads, [2], "what the first life sent died with it");
    assert_eq!(a.received("b"), b.received("b"));
    assert_eq!(a.wire_counts(), b.wire_counts());
    assert!(a.wire_counts().1 >= 1, "the loss was applied");
}

fn sample() -> Scenario {
    Scenario::new(
        0xC0FFEE,
        vec![
            Fault::Partition("node-a".into(), "node-b".into()),
            Fault::Advance(75),
            Fault::Loss {
                from: "node-a".into(),
                to: "node-b".into(),
                percent: 30,
            },
            Fault::Heal,
            Fault::Crash("node-b".into()),
            Fault::Restart("node-b".into()),
            Fault::Advance(0),
        ],
    )
    .expect("bounded scenario")
}

/// The topology and the traffic every fixture test replays: a message on each step, over a lossy, delaying network.
fn run(scenario: &Scenario) -> Sim {
    scenario.replay(
        |sim| {
            sim.add_node("node-a");
            sim.add_node("node-b").expose("sink");
            sim.link_all().loss_percent(10).delay_ms(1, 20);
        },
        |step, sim| {
            sim.send(
                "node-a",
                "node-b",
                "sink",
                vec![u8::try_from(step).unwrap_or(u8::MAX)],
            );
        },
    )
}

fn assert_same_run(a: &Sim, b: &Sim) {
    assert_eq!(a.now(), b.now());
    assert_eq!(a.wire_counts(), b.wire_counts());
    assert_eq!(a.names(), b.names());
    for name in a.names() {
        assert_eq!(a.received(&name), b.received(&name), "{name}");
        assert_eq!(a.events(&name), b.events(&name), "{name}");
    }
}

#[test]
fn a_fixture_is_versioned_text_and_roundtrips() {
    let scenario = sample();
    let text = scenario.to_fixture().expect("writable");
    assert_eq!(
        text,
        "church-sim scenario 1\nseed 12648430\npartition node-a node-b\nadvance 75\nloss node-a node-b 30\nheal\ncrash node-b\nrestart node-b\nadvance 0\nend\n"
    );
    assert_eq!(Scenario::from_fixture(&text), Ok(scenario));

    let empty = Scenario::new(u64::MAX, Vec::new()).expect("bounded scenario");
    let text = empty.to_fixture().expect("writable");
    assert_eq!(
        text,
        format!("church-sim scenario 1\nseed {}\nend\n", u64::MAX)
    );
    assert_eq!(Scenario::from_fixture(&text), Ok(empty));

    let full = Scenario::new(1, vec![Fault::Heal; Scenario::MAX_FAULTS]).expect("bounded");
    let text = full.to_fixture().expect("writable");
    assert_eq!(Scenario::from_fixture(&text), Ok(full));
}

#[test]
fn a_replayed_fixture_gives_the_same_trace_as_the_original() {
    let scenario = sample();
    let restored =
        Scenario::from_fixture(&scenario.to_fixture().expect("writable")).expect("readable");
    let (original, replayed) = (run(&scenario), run(&restored));
    assert!(original.wire_counts().0 > 0, "the scenario sends");
    assert_same_run(&original, &replayed);
}

#[test]
fn a_scenario_that_cannot_be_written_says_why() {
    let written = |faults: Vec<Fault>| Scenario::new(1, faults).expect("bounded").to_fixture();
    assert_eq!(
        written(vec![Fault::Crash(String::new())]),
        Err(FixtureError::Name(String::new()))
    );
    assert_eq!(
        written(vec![Fault::Loss {
            from: "a".into(),
            to: "b".into(),
            percent: 101,
        }]),
        Err(FixtureError::Percent(101))
    );
    assert!(
        written(vec![Fault::Loss {
            from: "a".into(),
            to: "b".into(),
            percent: 100,
        }])
        .is_ok()
    );
}

#[test]
fn node_names_with_whitespace_are_escaped_and_read_back() {
    let names = [
        "two words",
        "b\nc",
        "tab\there",
        "back\\slash",
        "\u{0}nul",
        "é ü",
    ];
    let scenario = Scenario::new(
        3,
        names
            .iter()
            .map(|name| Fault::Crash((*name).to_owned()))
            .collect(),
    )
    .expect("bounded scenario");
    let text = scenario.to_fixture().expect("escaped, not refused");
    assert_eq!(
        text,
        "church-sim scenario 1\nseed 3\ncrash two\\u{20}words\ncrash b\\u{a}c\ncrash tab\\u{9}here\ncrash back\\\\slash\ncrash \\u{0}nul\ncrash é\\u{20}ü\nend\n"
    );
    assert_eq!(Scenario::from_fixture(&text), Ok(scenario));

    let empty = Scenario::new(3, vec![Fault::Restart(String::new())]).expect("bounded");
    assert_eq!(empty.to_fixture(), Err(FixtureError::Name(String::new())));
}

/// The fixtures written before storage faults existed, as they were written: they still read.
#[test]
fn a_fixture_from_before_the_storage_faults_still_loads() {
    let text = "church-sim scenario 1\nseed 7\npartition a b\nadvance 75\nloss a b 30\nheal\nend\n";
    assert_eq!(
        Scenario::from_fixture(text),
        Ok(Scenario::new(
            7,
            vec![
                Fault::Partition("a".into(), "b".into()),
                Fault::Advance(75),
                Fault::Loss {
                    from: "a".into(),
                    to: "b".into(),
                    percent: 30,
                },
                Fault::Heal,
            ],
        )
        .expect("bounded"))
    );
}

#[test]
fn decimal_numbers_must_be_canonical() {
    for (text, line) in [
        ("church-sim scenario 1\nseed 007\nend\n", 2),
        ("church-sim scenario 1\nseed 00\nend\n", 2),
        ("church-sim scenario 1\nseed 7\nadvance 01\nend\n", 3),
        ("church-sim scenario 1\nseed 7\nloss a b 001\nend\n", 3),
        ("church-sim scenario 1\nseed 7\ntorn-append 00 01\nend\n", 3),
    ] {
        let error = Scenario::from_fixture(text).expect_err("leading zeros rejected");
        assert_eq!(error, FixtureError::Syntax { line });
        assert!(error.to_string().contains("leading zeros"));
    }
    let canonical =
        "church-sim scenario 1\nseed 0\nadvance 0\nloss 007 b 0\ntorn-append 0 00\nend\n";
    let scenario = Scenario::from_fixture(canonical).expect("canonical numbers and numeric name");
    assert_eq!(scenario.to_fixture().expect("written"), canonical);
}

#[test]
fn malformed_fixtures_are_rejected_at_the_line_that_is_wrong() {
    use FixtureError::{Header, Syntax, TrailingContent, Truncated};
    const V: &str = "church-sim scenario 1\n";
    let cases: [(&str, FixtureError); 30] = [
        ("", Truncated),
        (V, Truncated),
        ("church-sim scenario 1\nseed 7\nheal\n", Truncated),
        ("church-sim scenario 1\nseed 7\nheal", Truncated),
        ("church-sim scenario 1\nseed 7\nend", Truncated),
        ("seed 7\nend\n", Header),
        ("church-sim scenario 2\nseed 7\nend\n", Header),
        ("church-sim scenario 1\r\nseed 7\r\nend\r\n", Header),
        ("church-sim scenario 1\nheal\nend\n", Syntax { line: 2 }),
        ("church-sim scenario 1\nseed -1\nend\n", Syntax { line: 2 }),
        ("church-sim scenario 1\nseed +1\nend\n", Syntax { line: 2 }),
        (
            "church-sim scenario 1\nseed 18446744073709551616\nend\n",
            Syntax { line: 2 },
        ),
        (
            "church-sim scenario 1\nseed 7\nexplode a\nend\n",
            Syntax { line: 3 },
        ),
        (
            "church-sim scenario 1\nseed 7\nheal now\nend\n",
            Syntax { line: 3 },
        ),
        (
            "church-sim scenario 1\nseed 7\npartition a\nend\n",
            Syntax { line: 3 },
        ),
        (
            "church-sim scenario 1\nseed 7\npartition  a b\nend\n",
            Syntax { line: 3 },
        ),
        (
            "church-sim scenario 1\nseed 7\nadvance 1.5\nend\n",
            Syntax { line: 3 },
        ),
        (
            "church-sim scenario 1\nseed 7\nadvance\nend\n",
            Syntax { line: 3 },
        ),
        (
            "church-sim scenario 1\nseed 7\nloss a b 101\nend\n",
            Syntax { line: 3 },
        ),
        (
            "church-sim scenario 1\nseed 7\nloss a b\nend\n",
            Syntax { line: 3 },
        ),
        (
            "church-sim scenario 1\nseed 7\nloss a b -5\nend\n",
            Syntax { line: 3 },
        ),
        (
            "church-sim scenario 1\nseed 7\nheal\r\nend\n",
            Syntax { line: 3 },
        ),
        ("church-sim scenario 1\nseed 7\n\nend\n", Syntax { line: 3 }),
        (
            "church-sim scenario 1\nseed 7\ncrash \tb\nend\n",
            Syntax { line: 3 },
        ),
        (
            "church-sim scenario 1\nseed 7\nheal\nend\nheal\n",
            TrailingContent { line: 5 },
        ),
        (
            "church-sim scenario 1\nseed 7\nend\nend\n",
            TrailingContent { line: 4 },
        ),
        (
            "church-sim scenario 1\nseed 7\nend\n\n",
            TrailingContent { line: 4 },
        ),
        (
            "church-sim scenario 1\nseed 7\nend\nseed 8\n",
            TrailingContent { line: 4 },
        ),
        (
            "church-sim scenario 1\nseed 7\nend\nx\n",
            TrailingContent { line: 4 },
        ),
        ("church-sim scenario 1\nseed 7\nend \n", Syntax { line: 3 }),
    ];
    for (text, expected) in cases {
        assert_eq!(Scenario::from_fixture(text), Err(expected), "{text:?}");
    }
    assert!(Scenario::from_fixture("church-sim scenario 1\nseed 7\nheal\nend\n").is_ok());
}

#[test]
fn a_fixture_with_too_many_faults_is_rejected_and_one_at_the_limit_is_not() {
    let fixture = |faults: usize| {
        let mut text = String::from("church-sim scenario 1\nseed 1\n");
        text.push_str(&"heal\n".repeat(faults));
        text.push_str("end\n");
        text
    };
    assert!(Scenario::from_fixture(&fixture(Scenario::MAX_FAULTS)).is_ok());
    assert_eq!(
        Scenario::from_fixture(&fixture(Scenario::MAX_FAULTS + 1)),
        Err(FixtureError::TooManyFaults)
    );
}

/// A script that uses every storage fault: a successful write, a failed write, a torn write, a sync, and a sync that loses its bytes.
fn storage_script() -> Scenario {
    Scenario::new(
        9,
        vec![
            Fault::Append(vec![1, 2, 3]),
            Fault::Append(vec![4]),
            Fault::Sync,
            Fault::FailAppend(vec![5]),
            Fault::Append(vec![6]),
            Fault::TornAppend {
                record: vec![7, 8],
                kept: 5,
            },
            Fault::Sync,
            Fault::Append(vec![9]),
            Fault::FailSync,
            Fault::Advance(10),
            Fault::Append(vec![10]),
            Fault::Sync,
        ],
    )
    .expect("bounded scenario")
}

/// The network under the storage script: every step sends, so the simulation and the journal both move.
fn run_storage(scenario: &Scenario) -> (Sim, Journal) {
    scenario.replay_with_journal(
        |sim| {
            sim.add_node("node-a");
            sim.add_node("node-b").expose("sink");
            sim.link_all().loss_percent(10).delay_ms(1, 20);
        },
        |step, sim| {
            sim.send(
                "node-a",
                "node-b",
                "sink",
                vec![u8::try_from(step).unwrap_or(u8::MAX)],
            );
        },
    )
}

#[test]
fn a_storage_replay_is_identical_for_one_seed() {
    let scenario = storage_script();
    let (sim_a, journal_a) = run_storage(&scenario);
    let (sim_b, journal_b) = run_storage(&scenario);
    assert_same_run(&sim_a, &sim_b);
    assert_eq!(journal_a, journal_b);
    assert!(sim_a.wire_counts().0 > 0, "the scenario sends");
    // replay drops the journal and keeps the same simulation
    assert_same_run(
        &scenario.replay(
            |sim| {
                sim.add_node("node-a");
                sim.add_node("node-b").expose("sink");
                sim.link_all().loss_percent(10).delay_ms(1, 20);
            },
            |step, sim| {
                sim.send(
                    "node-a",
                    "node-b",
                    "sink",
                    vec![u8::try_from(step).unwrap_or(u8::MAX)],
                );
            },
        ),
        &sim_a,
    );
}

#[test]
fn a_failed_write_writes_nothing_and_a_torn_one_leaves_its_prefix() {
    let (_, journal) = run_storage(&storage_script());
    let failures: Vec<(usize, StorageError)> = journal
        .failures()
        .iter()
        .map(|f| (f.step, f.error))
        .collect();
    assert_eq!(
        failures,
        [
            (3, StorageError::Write),
            (5, StorageError::Write),
            (8, StorageError::Sync),
        ]
    );
    // the bytes after the first sync: the record of 6, then 5 bytes of the torn record of 7 and 8 (a frame of 10)
    // then the sync at step 6 made them durable; the failed sync at step 8 lost the record of 9
    let frame = |record: &[u8]| {
        let mut out = u32::try_from(record.len())
            .expect("short")
            .to_le_bytes()
            .to_vec();
        out.extend_from_slice(record);
        let sum = record.iter().fold(0x811c_9dc5_u32, |h, &b| {
            (h ^ u32::from(b)).wrapping_mul(0x0100_0193)
        });
        out.extend_from_slice(&sum.to_le_bytes());
        out
    };
    let mut durable = frame(&[1, 2, 3]);
    durable.extend(frame(&[4]));
    durable.extend(frame(&[6]));
    durable.extend(&frame(&[7, 8])[..5]);
    durable.extend(frame(&[10]));
    assert_eq!(journal.durable(), durable.as_slice());
    assert!(
        journal.pending().is_empty(),
        "the last sync made the rest durable"
    );
}

#[test]
fn recovery_reads_the_records_before_a_torn_write_and_says_so() {
    let (_, journal) = run_storage(&storage_script());
    let recovered = journal.recover();
    assert_eq!(recovered.records, vec![vec![1, 2, 3], vec![4], vec![6]]);
    assert!(
        recovered.damaged_tail,
        "the torn record is not read, and nothing after it is"
    );

    // no torn write: every record reads and the tail is clean
    let clean = Scenario::new(
        1,
        vec![
            Fault::Append(vec![1]),
            Fault::Append(vec![2, 2]),
            Fault::Sync,
            Fault::Append(vec![3]),
            Fault::FailSync,
            Fault::Append(vec![4]),
            Fault::Sync,
        ],
    )
    .expect("bounded");
    let (_, journal) = clean.replay_with_journal(|_| {}, |_, _| {});
    let recovered = journal.recover();
    assert_eq!(recovered.records, vec![vec![1], vec![2, 2], vec![4]]);
    assert!(!recovered.damaged_tail);
    assert_eq!(journal.failures().len(), 1, "only the failed sync");
    assert_eq!(journal.failures()[0].step, 4);
}

#[test]
fn a_storage_script_roundtrips_through_the_fixture() {
    let scenario = storage_script();
    let text = scenario.to_fixture().expect("writable");
    assert_eq!(
        text,
        "church-sim scenario 1\nseed 9\nappend 010203\nappend 04\nsync\nfail-append 05\nappend 06\ntorn-append 5 0708\nsync\nappend 09\nfail-sync\nadvance 10\nappend 0a\nsync\nend\n"
    );
    assert_eq!(Scenario::from_fixture(&text), Ok(scenario.clone()));
    let (original, original_journal) = run_storage(&scenario);
    let restored = Scenario::from_fixture(&text).expect("readable");
    let (replayed, replayed_journal) = run_storage(&restored);
    assert_same_run(&original, &replayed);
    assert_eq!(original_journal, replayed_journal);
}

#[test]
fn malformed_storage_lines_are_rejected() {
    use FixtureError::Syntax;
    const V: &str = "church-sim scenario 1\nseed 7\n";
    let too_long = "00".repeat(Scenario::MAX_RECORD + 1);
    let longest = "00".repeat(Scenario::MAX_RECORD);
    let cases: Vec<(String, FixtureError)> = vec![
        (format!("{V}append\nend\n"), Syntax { line: 3 }),
        (format!("{V}append \nend\n"), Syntax { line: 3 }),
        (format!("{V}append 0\nend\n"), Syntax { line: 3 }),
        (format!("{V}append 0G\nend\n"), Syntax { line: 3 }),
        (format!("{V}append AB\nend\n"), Syntax { line: 3 }),
        (format!("{V}append -1\nend\n"), Syntax { line: 3 }),
        (format!("{V}append 00 00\nend\n"), Syntax { line: 3 }),
        (format!("{V}append {too_long}\nend\n"), Syntax { line: 3 }),
        (format!("{V}fail-append\nend\n"), Syntax { line: 3 }),
        (format!("{V}torn-append 00\nend\n"), Syntax { line: 3 }),
        (format!("{V}torn-append 9 00\nend\n"), Syntax { line: 3 }),
        (format!("{V}torn-append 10 00\nend\n"), Syntax { line: 3 }),
        (format!("{V}torn-append -1 00\nend\n"), Syntax { line: 3 }),
        (format!("{V}torn-append 1 0\nend\n"), Syntax { line: 3 }),
        (format!("{V}torn-append 1\nend\n"), Syntax { line: 3 }),
        (format!("{V}sync now\nend\n"), Syntax { line: 3 }),
        (format!("{V}fail-sync 1\nend\n"), Syntax { line: 3 }),
        (format!("{V}sync\r\nend\n"), Syntax { line: 3 }),
    ];
    for (text, expected) in cases {
        assert_eq!(Scenario::from_fixture(&text), Err(expected), "{text:?}");
    }
    // the longest record, and the longest torn write (one byte short of its frame), are read
    let torn_max = format!(
        "{V}torn-append {} {longest}\nend\n",
        Scenario::MAX_RECORD + 7
    );
    assert!(Scenario::from_fixture(&torn_max).is_ok());
    assert!(Scenario::from_fixture(&format!("{V}append {longest}\nend\n")).is_ok());
    assert!(Scenario::from_fixture(&format!("{V}torn-append 8 00\nend\n")).is_ok());
}

#[test]
fn a_node_name_must_have_one_spelling() {
    use FixtureError::Syntax;
    const V: &str = "church-sim scenario 1\nseed 7\n";
    let cases = [
        // not the spelling the writer gives: a letter does not need an escape
        "crash \\u{61}",
        "crash \\u{09}",
        "crash \\u{+9}",
        // unknown escapes, and an escape cut short
        "crash \\x",
        "crash \\u61",
        "crash \\u{",
        "crash a\\",
        "crash \\u{d800}",
        // raw whitespace, which an escape must stand in for
        "crash a\tb",
        "crash \u{a0}",
    ];
    for line in cases {
        let text = format!("{V}{line}\nend\n");
        assert_eq!(
            Scenario::from_fixture(&text),
            Err(Syntax { line: 3 }),
            "{line:?}"
        );
    }
    // the canonical spellings are read
    let text = format!("{V}crash \\u{{9}}\\\\x\nend\n");
    let name = "\t\\x".to_owned();
    assert_eq!(
        Scenario::from_fixture(&text),
        Ok(Scenario::new(7, vec![Fault::Crash(name)]).expect("bounded"))
    );
}

#[test]
fn a_storage_fault_that_cannot_be_recorded_is_refused_at_construction() {
    assert!(Scenario::new(1, vec![Fault::Append(Vec::new())]).is_none());
    assert!(
        Scenario::new(
            1,
            vec![Fault::FailAppend(vec![0; Scenario::MAX_RECORD + 1])]
        )
        .is_none()
    );
    assert!(
        Scenario::new(
            1,
            vec![Fault::TornAppend {
                record: vec![1],
                kept: 9,
            }],
        )
        .is_none()
    );
    assert!(
        Scenario::new(
            1,
            vec![Fault::TornAppend {
                record: vec![1],
                kept: 8,
            }],
        )
        .is_some()
    );
}

fn assert_fixture_is_stable(text: &str) {
    if let Ok(scenario) = Scenario::from_fixture(text) {
        let written = scenario
            .to_fixture()
            .expect("a fixture that parses writes back");
        assert_eq!(Scenario::from_fixture(&written), Ok(scenario));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// Random bytes, random lines of fixture words, and damaged fixtures: each is rejected or read, never a panic, and what is read writes back to
    /// the same scenario.
    #[test]
    fn garbage_is_rejected_or_read_and_never_panics(
        bytes in proptest::collection::vec(any::<u8>(), 0..512),
        words in proptest::collection::vec(
            proptest::sample::select(vec![
                "church-sim scenario 1", "seed 7", "seed 99999999999999999999999", "heal",
                "advance 5", "advance x", "end", "loss a b 100", "loss a b 101",
                "partition a b", "partition a", "crash ", " ", "x\ty", "\r", "é",
                "append 00", "append 0", "fail-append 0102", "torn-append 3 0102", "torn-append 9 01", "sync", "fail-sync",
                "crash \\u{20}", "crash \\\\", "crash \\u{",
            ]),
            0..40,
        ),
        damage in proptest::collection::vec((any::<usize>(), any::<u8>()), 0..8),
        cut in any::<usize>(),
    ) {
        assert_fixture_is_stable(&String::from_utf8_lossy(&bytes));
        let structured = words.join("\n");
        assert_fixture_is_stable(&structured);
        assert_fixture_is_stable(&format!("church-sim scenario 1\nseed 3\n{structured}\nend\n"));

        let mut damaged = sample().to_fixture().expect("writable").into_bytes();
        for (at, byte) in damage {
            let len = damaged.len();
            damaged[at % len] = byte;
        }
        damaged.truncate(cut % (damaged.len() + 1));
        assert_fixture_is_stable(&String::from_utf8_lossy(&damaged));
    }
}
