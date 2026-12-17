//! The simulation, and what it shows about the delivery core: one seed is one run; every fault is applied as told; and through loss, repeats, delay, a
//! partition, a full mailbox and a restart, the core's promises hold.

use church_actor::delivery::{CoreConfig, Event};
use church_schedule::Schedule;
use church_sim::Sim;
use proptest::prelude::*;
use std::time::Duration;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn pair(seed: u64) -> Sim {
    let mut sim = Sim::new(seed);
    sim.add_node("a");
    sim.add_node("b").expose("sink");
    sim
}

fn payloads(sim: &Sim, node: &str) -> Vec<u8> {
    sim.received(node).iter().map(|r| r.payload[0]).collect()
}

#[test]
fn a_good_network_delivers_at_once_in_the_time_of_the_link() {
    let mut sim = pair(1);
    sim.link_all().delay_ms(5, 5);
    sim.send("a", "b", "sink", vec![1]);
    assert!(sim.run_until_idle(1_000));
    let got = &sim.received("b")[0];
    assert_eq!(
        (got.at, got.from.as_str(), got.actor.as_str()),
        (5, "a", "sink")
    );
    // the acknowledgement is back at 10 ms
    assert_eq!(sim.now(), 10);
    assert_eq!((sim.acked("a"), sim.undelivered("a")), (1, 0));
    assert_eq!(sim.wire_counts(), (2, 0, 2));
}

#[test]
fn one_seed_is_one_run_and_another_seed_is_another() {
    let run = |seed| {
        let mut sim = pair(seed);
        sim.link_all()
            .loss_percent(40)
            .duplicate_percent(20)
            .delay_ms(1, 30);
        for n in 0..30u8 {
            sim.send("a", "b", "sink", vec![n]);
        }
        sim.run_until_idle(120_000);
        (
            sim.received("b")
                .iter()
                .map(|r| (r.payload[0], r.at))
                .collect::<Vec<_>>(),
            sim.wire_counts(),
            sim.now(),
        )
    };
    assert_eq!(
        run(7),
        run(7),
        "the same seed, the same run, to the millisecond"
    );
    assert_ne!(run(7), run(8), "another seed, another run");
    // a seed of zero is a seed like another
    assert_eq!(run(0).0.len(), 30);
}

#[test]
fn loss_is_applied_at_the_percent_asked_and_duplication_too() {
    let mut sim = pair(3);
    sim.link_all().loss_percent(50);
    for n in 0..200u8 {
        sim.send("a", "b", "sink", vec![n]);
    }
    let (sent, lost, _) = sim.wire_counts();
    assert_eq!(sent, 200);
    assert!((70..130).contains(&lost), "about half of 200 lost: {lost}");
    let mut sim = pair(3);
    sim.link_all().duplicate_percent(100);
    sim.send("a", "b", "sink", vec![1]);
    sim.run_until_idle(10_000);
    assert_eq!(
        sim.received("b").len(),
        1,
        "delivered twice by the wire, once to the actor"
    );
    assert!(sim.core("b").stats().duplicates >= 1);
    // 0 and 100 percent are exact
    let mut sim = pair(3);
    sim.link_all().loss_percent(100);
    sim.send("a", "b", "sink", vec![1]);
    assert_eq!(sim.wire_counts(), (1, 1, 0));
}

#[test]
fn delay_reorders_frames_that_were_sent_in_order() {
    let mut sim = pair(5);
    sim.link("a", "b").delay_ms(1, 100);
    sim.node_config(|| CoreConfig {
        resend: Schedule::constant(ms(10_000)).take(1),
        ..CoreConfig::default()
    });
    sim.add_node("c").expose("sink");
    sim.add_node("d");
    sim.link("d", "c").delay_ms(1, 100);
    for n in 0..40u8 {
        sim.send("d", "c", "sink", vec![n]);
    }
    sim.run_until(500);
    let order = payloads(&sim, "c");
    assert_eq!(order.len(), 40);
    assert!(
        order.windows(2).any(|w| w[0] > w[1]),
        "arrived out of order: {order:?}"
    );
}

#[test]
fn ordered_delivery_hands_over_in_order_through_the_same_disorder() {
    let mut sim = Sim::new(9);
    sim.node_config(|| CoreConfig {
        ordered: true,
        resend: Schedule::constant(ms(30)).take(500),
        ..CoreConfig::default()
    });
    sim.add_node("a");
    sim.add_node("b").expose("sink");
    sim.link_all()
        .loss_percent(30)
        .duplicate_percent(20)
        .delay_ms(1, 80);
    for n in 0..50u8 {
        sim.send("a", "b", "sink", vec![n]);
    }
    assert!(sim.run_until_idle(600_000));
    assert_eq!(payloads(&sim, "b"), (0..50).collect::<Vec<_>>());
}

#[test]
fn bandwidth_makes_frames_wait_for_the_ones_before_them() {
    let mut sim = pair(2);
    sim.link("a", "b").bandwidth(Some(10)); // 10 bytes a millisecond
    sim.node_config(|| CoreConfig {
        resend: Schedule::constant(ms(100_000)).take(1),
        ..CoreConfig::default()
    });
    sim.add_node("c").expose("sink");
    sim.add_node("d");
    sim.link("d", "c").bandwidth(Some(10));
    for n in 0..5u8 {
        sim.send("d", "c", "sink", vec![n; 100]);
    }
    sim.run_until(100_000);
    let times: Vec<u64> = sim.received("c").iter().map(|r| r.at).collect();
    assert_eq!(times.len(), 5);
    assert!(
        times.windows(2).all(|w| w[1] - w[0] >= 10),
        "each ~110 bytes takes 11 ms: {times:?}"
    );
    assert!(times[4] >= 50);
}

#[test]
fn a_partition_loses_everything_until_it_is_healed_and_then_the_resends_get_through() {
    let mut sim = pair(4);
    sim.partition("a", "b");
    for n in 0..5u8 {
        sim.send("a", "b", "sink", vec![n]);
    }
    sim.run_until(2_000);
    assert!(sim.received("b").is_empty());
    assert_eq!(sim.acked("a"), 0);
    sim.heal();
    assert!(sim.run_until_idle(20_000));
    assert_eq!(payloads(&sim, "b").len(), 5);
    assert_eq!(sim.acked("a"), 5);
}

#[test]
fn a_schedule_that_ends_inside_a_partition_gives_up_and_says_so() {
    let mut sim = Sim::new(6);
    sim.node_config(|| CoreConfig {
        resend: Schedule::constant(ms(100)).take(3),
        ..CoreConfig::default()
    });
    sim.add_node("a");
    sim.add_node("b").expose("sink");
    sim.partition("a", "b");
    sim.send("a", "b", "sink", vec![1]);
    assert!(sim.run_until_idle(10_000));
    assert_eq!((sim.acked("a"), sim.undelivered("a")), (0, 1));
    assert!(matches!(sim.events("a")[0], Event::Undelivered { .. }));
    // 3 resends and the wait for the last: 400 ms
    assert_eq!(sim.now(), 400);
}

#[test]
fn a_full_mailbox_holds_a_message_back_and_it_arrives_when_there_is_room() {
    let mut sim = pair(8);
    sim.mailbox_full("b", true);
    sim.send("a", "b", "sink", vec![1]);
    sim.run_until(500);
    assert!(sim.received("b").is_empty());
    assert!(sim.core("b").stats().backpressure >= 5);
    sim.mailbox_full("b", false);
    assert!(sim.run_until_idle(5_000));
    assert_eq!(payloads(&sim, "b"), [1]);
    assert_eq!(sim.acked("a"), 1);
}

#[test]
fn a_frame_for_an_actor_that_is_not_exposed_is_never_acknowledged() {
    let mut sim = pair(8);
    sim.send("a", "b", "nobody", vec![1]);
    sim.node_config(CoreConfig::default);
    sim.run_until(1_000);
    assert!(sim.received("b").is_empty());
    assert_eq!(sim.acked("a"), 0);
    assert!(sim.core("b").stats().unrouted >= 1);
}

#[test]
fn a_node_that_crashes_and_restarts_numbers_from_one_again_and_is_not_taken_for_a_repeat() {
    let mut sim = pair(11);
    sim.send("a", "b", "sink", vec![1]);
    sim.send("a", "b", "sink", vec![2]);
    assert!(sim.run_until_idle(5_000));
    assert_eq!(payloads(&sim, "b"), [1, 2]);
    let before = sim.session("a");
    sim.crash("a");
    sim.restart("a");
    assert!(sim.session("a") > before);
    // its first message of the new life has the number 1, as the first of the old life had: b must still deliver it
    sim.send("a", "b", "sink", vec![3]);
    assert!(sim.run_until_idle(5_000));
    assert_eq!(payloads(&sim, "b"), [1, 2, 3]);
    assert_eq!(
        sim.acked("a"),
        3,
        "the events of a node are kept across its lives: 2 before the restart, 1 after"
    );
    assert_eq!(
        sim.core("a").stats().acked,
        1,
        "the counters of the core are the new one's"
    );
}

#[test]
fn frames_to_a_crashed_node_are_lost_and_its_senders_keep_trying_until_it_is_back() {
    let mut sim = pair(12);
    sim.crash("b");
    sim.send("a", "b", "sink", vec![7]);
    sim.run_until(1_000);
    assert!(sim.received("b").is_empty());
    sim.restart("b");
    // a restarted node has exposed nothing yet: its actors come back with it
    sim.add_node("b").expose("sink");
    assert!(sim.run_until_idle(20_000));
    assert_eq!(payloads(&sim, "b"), [7]);
}

#[test]
fn run_until_idle_says_when_it_did_not_go_quiet_in_time() {
    let mut sim = pair(13);
    sim.partition("a", "b");
    sim.send("a", "b", "sink", vec![1]);
    assert!(
        !sim.run_until_idle(100),
        "the resends go on for longer than that"
    );
    assert_eq!(sim.names().len(), 2);
    assert!(format!("{sim:?}").contains("Sim"));
    assert!(Sim::new(1).next_event_at().is_none());
    assert!(!Sim::new(1).step());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(40))]

    /// Whatever the seed, the faults and the number of messages: every message reaches its actor exactly once, and the sender is told of each, once the network is
    /// not a partition for good.
    #[test]
    fn exactly_once_through_any_faults(
        seed in any::<u64>(),
        loss in 0u8..60,
        dup in 0u8..60,
        delay in 0u64..80,
        messages in 1usize..40,
        ordered in any::<bool>(),
    ) {
        let mut sim = Sim::new(seed);
        sim.node_config(move || CoreConfig {
            ordered,
            resend: Schedule::constant(ms(25)).take(2_000),
            ..CoreConfig::default()
        });
        sim.add_node("a");
        sim.add_node("b").expose("sink");
        sim.link_all().loss_percent(loss).duplicate_percent(dup).delay_ms(0, delay);
        for n in 0..messages {
            sim.send("a", "b", "sink", vec![u8::try_from(n).expect("small")]);
        }
        prop_assert!(sim.run_until_idle(3_000_000), "it went quiet");
        let mut got = payloads(&sim, "b");
        if ordered {
            prop_assert_eq!(&got, &(0..messages).map(|n| u8::try_from(n).expect("small")).collect::<Vec<_>>());
        }
        got.sort_unstable();
        prop_assert_eq!(got, (0..messages).map(|n| u8::try_from(n).expect("small")).collect::<Vec<_>>());
        prop_assert_eq!(sim.acked("a"), messages);
        prop_assert_eq!(sim.undelivered("a"), 0);
        prop_assert_eq!(sim.core("a").outstanding(), 0);
    }

    /// Messages both ways at once between three nodes, with a partition that is healed: nothing is lost, nothing is delivered twice, and no node's counters disagree
    /// with what its actors saw.
    #[test]
    fn three_nodes_talking_both_ways_through_a_partition(seed in any::<u64>(), loss in 0u8..40) {
        let mut sim = Sim::new(seed);
        for name in ["x", "y", "z"] {
            sim.add_node(name).expose("sink");
        }
        sim.link_all().loss_percent(loss).duplicate_percent(15).delay_ms(0, 40);
        let mut expected = 0usize;
        for (from, to) in [("x", "y"), ("y", "z"), ("z", "x"), ("x", "z"), ("y", "x")] {
            for n in 0..6u8 {
                sim.send(from, to, "sink", vec![n]);
                expected += 1;
            }
        }
        sim.partition("x", "y");
        sim.run_until(500);
        sim.heal();
        prop_assert!(sim.run_until_idle(3_000_000));
        let delivered: usize = ["x", "y", "z"].iter().map(|n| sim.received(n).len()).sum();
        let acked: usize = ["x", "y", "z"].iter().map(|n| sim.acked(n)).sum();
        prop_assert_eq!((delivered, acked), (expected, expected));
        for n in ["x", "y", "z"] {
            prop_assert_eq!(sim.core(n).stats().received as usize, sim.received(n).len());
        }
    }
}

fn frame_len() -> u64 {
    church_actor::Frame::data(1, 1, "sink", vec![0])
        .encode()
        .len() as u64
}

#[test]
fn a_frame_leaves_a_link_with_a_bandwidth_after_the_time_it_takes_and_then_travels_for_its_delay() {
    let mut sim = Sim::new(1);
    sim.node_config(|| CoreConfig {
        resend: Schedule::constant(ms(100_000)).take(1),
        ..CoreConfig::default()
    });
    sim.add_node("a");
    sim.add_node("b").expose("sink");
    // 4 bytes a millisecond: a frame takes ceil(len / 4) ms to go, then 7 ms to arrive
    sim.link("a", "b").bandwidth(Some(4)).delay_ms(7, 7);
    let busy = frame_len().div_ceil(4);
    sim.send("a", "b", "sink", vec![0]);
    sim.send("a", "b", "sink", vec![0]);
    sim.run_until(50_000);
    let times: Vec<u64> = sim.received("b").iter().map(|r| r.at).collect();
    // the second waits for the first to be on its way: it leaves at 2 * busy
    assert_eq!(times, [busy + 7, 2 * busy + 7]);
}

#[test]
fn frames_that_arrive_at_the_same_moment_are_handed_over_in_the_order_they_were_sent() {
    let mut sim = Sim::new(1);
    sim.node_config(|| CoreConfig {
        resend: Schedule::constant(ms(100_000)).take(1),
        ..CoreConfig::default()
    });
    sim.add_node("a");
    sim.add_node("b").expose("sink");
    sim.link("a", "b").delay_ms(5, 5);
    // 9 is sent before 1, and bytes that sort the other way: the order is the order of sending, not of the bytes
    for n in [9u8, 1, 5, 2] {
        sim.send("a", "b", "sink", vec![n]);
    }
    sim.run_until(1_000);
    assert_eq!(payloads(&sim, "b"), [9, 1, 5, 2]);
}

#[test]
fn a_frame_in_flight_to_a_node_that_crashes_is_lost_and_counted() {
    let mut sim = pair(3);
    sim.link_all().delay_ms(50, 50);
    sim.send("a", "b", "sink", vec![1]);
    assert_eq!(sim.wire_counts(), (1, 0, 0), "on its way");
    sim.crash("b");
    sim.run_until(51);
    // the frame arrived at a node that is down (lost), and the resend due at the same moment went to it too (lost at once)
    assert_eq!(sim.wire_counts(), (2, 2, 0));
    assert!(sim.received("b").is_empty());
}

#[test]
fn a_delay_range_is_inclusive_at_both_ends() {
    let mut sim = pair(21);
    sim.link("a", "b").delay_ms(5, 6);
    sim.node_config(|| CoreConfig {
        resend: Schedule::constant(ms(100_000)).take(1),
        ..CoreConfig::default()
    });
    sim.add_node("c").expose("sink");
    sim.add_node("d");
    sim.link("d", "c").delay_ms(5, 6);
    for n in 0..60u8 {
        sim.send("d", "c", "sink", vec![n]);
    }
    sim.run_until(1_000);
    let times: std::collections::BTreeSet<u64> = sim.received("c").iter().map(|r| r.at).collect();
    assert_eq!(
        times,
        [5, 6].into(),
        "both ends of 5 to 6 are drawn, and nothing else"
    );
}

#[test]
fn frames_from_different_senders_due_together_are_taken_in_the_order_they_were_sent() {
    let mut sim = Sim::new(1);
    sim.node_config(|| CoreConfig {
        resend: Schedule::constant(ms(100_000)).take(1),
        ..CoreConfig::default()
    });
    for name in ["a", "c"] {
        sim.add_node(name);
    }
    sim.add_node("b").expose("sink");
    sim.link_all().delay_ms(5, 5);
    // c sends first, then a: the names sort the other way
    sim.send("c", "b", "sink", vec![1]);
    sim.send("a", "b", "sink", vec![2]);
    sim.run_until(1_000);
    let from: Vec<&str> = sim.received("b").iter().map(|r| r.from.as_str()).collect();
    assert_eq!(from, ["c", "a"]);
}

#[test]
fn bandwidth_set_for_every_link_holds_for_links_made_before_and_after() {
    let mut sim = pair(2);
    sim.node_config(|| CoreConfig {
        resend: Schedule::constant(ms(100_000)).take(1),
        ..CoreConfig::default()
    });
    // one link exists already, the other is made later from the defaults: both get 10 bytes a millisecond
    sim.link("a", "b");
    sim.link_all().bandwidth(Some(10));
    sim.add_node("c").expose("sink");
    sim.add_node("d");
    for n in 0..5u8 {
        sim.send("a", "b", "sink", vec![n; 100]);
        sim.send("d", "c", "sink", vec![n; 100]);
    }
    sim.run_until(100_000);
    for node in ["b", "c"] {
        let times: Vec<u64> = sim.received(node).iter().map(|r| r.at).collect();
        assert_eq!(times.len(), 5);
        assert!(
            times.windows(2).all(|w| w[1] - w[0] >= 10),
            "{node}: each ~110 bytes takes 11 ms: {times:?}"
        );
    }
}

#[test]
fn full_range_delay_is_representable() {
    let mut sim = pair(19);
    sim.link("a", "b").delay_ms(0, u64::MAX);
    sim.send("a", "b", "sink", vec![1]);
    assert!(sim.next_event_at().is_some());
}

#[test]
fn simulated_time_saturates_instead_of_wrapping_at_the_end() {
    let mut sim = pair(20);
    sim.run_until(u64::MAX - 1);
    sim.link("a", "b").delay_ms(10, 10).bandwidth(Some(1));
    sim.send("a", "b", "sink", vec![1]);
    assert_eq!(sim.next_event_at(), Some(u64::MAX));
    assert!(sim.run_until_idle(100));
    assert_eq!(sim.now(), u64::MAX);
    assert_eq!(sim.received("b").len(), 1);
}
