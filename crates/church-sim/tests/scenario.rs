//! Reproduce a fault sequence with the same topology and seed.
use church_sim::{Fault, FixtureError, Scenario, Sim};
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
        written(vec![Fault::Crash("two words".into())]),
        Err(FixtureError::Name("two words".into()))
    );
    assert_eq!(
        written(vec![Fault::Partition("a".into(), "b\nc".into())]),
        Err(FixtureError::Name("b\nc".into()))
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
