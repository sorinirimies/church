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
