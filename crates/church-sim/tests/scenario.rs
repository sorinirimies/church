//! Reproduce a fault sequence with the same topology and seed.
use church_sim::{Fault, Scenario};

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
