//! Monitors: a node that answers is Up, one that stops answering is Down after the number of failed probes asked for, and it is Up again when it comes back.
//! Time is paused, so every number here is exact.

use church_actor::{MemoryNetwork, Monitor, MonitorConfig, Node, NodeConfig, NodeId, PeerState};
use church_schedule::Schedule;
use std::time::Duration;

fn id(s: &str) -> NodeId {
    NodeId::new(s)
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn config() -> MonitorConfig {
    MonitorConfig {
        interval: ms(1_000),
        timeout: ms(200),
        down_after: 3,
    }
}

struct World {
    net: MemoryNetwork,
    a: Node<church_actor::MemoryTransport>,
    _handles: Vec<church_actor::NodeHandle>,
}

fn world(start_b: bool) -> World {
    let net = MemoryNetwork::new();
    let node_config = || NodeConfig {
        resend: Schedule::constant(ms(50)).take(5),
        ..NodeConfig::default()
    };
    let a = Node::new(id("a"), net.endpoint(&id("a")), node_config());
    let b = Node::new(id("b"), net.endpoint(&id("b")), node_config());
    let mut handles = vec![a.start()];
    if start_b {
        handles.push(b.start());
    }
    World {
        net,
        a,
        _handles: handles,
    }
}

async fn next(m: &mut Monitor) -> PeerState {
    tokio::time::timeout(ms(60_000), m.changed())
        .await
        .expect("a change in time")
        .expect("the monitor runs")
}

#[tokio::test(start_paused = true)]
async fn a_node_that_answers_is_up_and_nothing_is_reported_while_it_stays_so() {
    let w = world(true);
    let mut m = w.a.monitor(&id("b"), config());
    assert_eq!((m.state(), m.peer()), (PeerState::Unknown, &id("b")));
    assert_eq!(next(&mut m).await, PeerState::Up);
    // many probes later: still up, and no second report
    assert!(
        tokio::time::timeout(ms(30_000), m.changed()).await.is_err(),
        "no change to report"
    );
    assert_eq!(m.state(), PeerState::Up);
    assert!(w.a.stats().acked >= 30, "a probe a second");
    assert!(w.a.outstanding() <= 1, "probes do not pile up");
}

#[tokio::test(start_paused = true)]
async fn a_node_that_stops_answering_is_down_after_exactly_the_failed_probes_asked_for() {
    let w = world(true);
    let mut m = w.a.monitor(&id("b"), config());
    assert_eq!(next(&mut m).await, PeerState::Up);
    let cut = tokio::time::Instant::now();
    w.net.partition(&id("a"), &id("b"));
    assert_eq!(next(&mut m).await, PeerState::Down);
    // probes start at 1, 2 and 3 s after the cut and each takes 0.4 s to fail (sent, once more after 0.2 s, given up on after 0.2 s more): the third failure is
    // at 3.4 s, and the two before it (at 1.4 s and 2.4 s) were not enough
    let took = cut.elapsed();
    assert!(
        took >= ms(3_400) && took < ms(3_450),
        "down after the third failed probe, not sooner and not later: {took:?}"
    );
    // one failed probe, or two, would not have been enough: a node that misses only one is still up
    assert!(w.a.stats().undelivered >= 3);
}

#[tokio::test(start_paused = true)]
async fn one_or_two_lost_probes_do_not_make_a_node_down() {
    let w = world(true);
    let mut m = w.a.monitor(&id("b"), config());
    assert_eq!(next(&mut m).await, PeerState::Up);
    // two cuts of 1.3 s, one probe each: the failures are not in a row
    for _ in 0..2 {
        w.net.partition(&id("a"), &id("b"));
        tokio::time::sleep(ms(1_300)).await;
        w.net.heal();
        tokio::time::sleep(ms(2_000)).await;
    }
    assert_eq!(m.state(), PeerState::Up);
    assert!(
        tokio::time::timeout(ms(1), m.changed()).await.is_err(),
        "never reported down"
    );
}

#[tokio::test(start_paused = true)]
async fn a_node_that_comes_back_is_up_again_and_that_is_reported() {
    let w = world(true);
    let mut m = w.a.monitor(&id("b"), config());
    assert_eq!(next(&mut m).await, PeerState::Up);
    w.net.partition(&id("a"), &id("b"));
    assert_eq!(next(&mut m).await, PeerState::Down);
    assert_eq!(m.state(), PeerState::Down);
    w.net.heal();
    assert_eq!(next(&mut m).await, PeerState::Up);
}

#[tokio::test(start_paused = true)]
async fn a_node_that_was_never_there_goes_straight_to_down_and_never_to_up() {
    let w = world(false);
    let mut m = w.a.monitor(&id("b"), config());
    assert_eq!(next(&mut m).await, PeerState::Down, "Unknown, then Down");
    assert_eq!(w.a.stats().acked, 0);
}

#[tokio::test(start_paused = true)]
async fn down_after_one_reports_the_first_failure_and_zero_is_taken_as_one() {
    for down_after in [1, 0] {
        let w = world(true);
        let mut m = w.a.monitor(
            &id("b"),
            MonitorConfig {
                down_after,
                ..config()
            },
        );
        assert_eq!(next(&mut m).await, PeerState::Up);
        w.net.partition(&id("a"), &id("b"));
        let cut = tokio::time::Instant::now();
        assert_eq!(next(&mut m).await, PeerState::Down);
        assert!(cut.elapsed() <= ms(1_500), "{:?}", cut.elapsed());
    }
}

#[tokio::test(start_paused = true)]
async fn a_stopped_or_dropped_monitor_probes_no_more() {
    let w = world(true);
    let m = w.a.monitor(&id("b"), config());
    tokio::time::sleep(ms(3_500)).await;
    let before = w.a.stats().sent;
    assert!(before >= 3);
    m.stop();
    tokio::time::sleep(ms(5_000)).await;
    assert_eq!(w.a.stats().sent, before, "stopped");
    let m2 = w.a.monitor(&id("b"), config());
    tokio::time::sleep(ms(2_500)).await;
    drop(m2);
    let at_drop = w.a.stats().sent;
    tokio::time::sleep(ms(5_000)).await;
    assert_eq!(w.a.stats().sent, at_drop, "dropped");
    let mut m3 = w.a.monitor(&id("b"), config());
    m3.stop();
    assert_eq!(m3.changed().await, None, "a stopped monitor says so");
}

#[tokio::test(start_paused = true)]
async fn two_nodes_watch_each_other_and_a_cut_is_seen_from_both_sides() {
    let net = MemoryNetwork::new();
    let mk = |n: &str| Node::new(id(n), net.endpoint(&id(n)), NodeConfig::default());
    let (a, b) = (mk("a"), mk("b"));
    let _h = (a.start(), b.start());
    let (mut ma, mut mb) = (a.monitor(&id("b"), config()), b.monitor(&id("a"), config()));
    assert_eq!(next(&mut ma).await, PeerState::Up);
    assert_eq!(next(&mut mb).await, PeerState::Up);
    net.partition(&id("a"), &id("b"));
    assert_eq!(next(&mut ma).await, PeerState::Down);
    assert_eq!(next(&mut mb).await, PeerState::Down);
}

#[tokio::test(start_paused = true)]
async fn the_default_monitor_probes_every_second_and_gives_a_node_three_chances() {
    let c = MonitorConfig::default();
    assert_eq!(
        (c.interval, c.timeout, c.down_after),
        (ms(1_000), ms(400), 3)
    );
    let w = world(true);
    let mut m = w.a.monitor(&id("b"), c);
    assert_eq!(next(&mut m).await, PeerState::Up);
    let cut = tokio::time::Instant::now();
    w.net.partition(&id("a"), &id("b"));
    assert_eq!(next(&mut m).await, PeerState::Down);
    let took = cut.elapsed();
    assert!(
        took > ms(3_000) && took < ms(4_000),
        "down on the third failed probe: {took:?}"
    );
}
