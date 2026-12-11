//! The simulation and the real node, given the same faults, do the same thing to the millisecond. `church-sim` runs the delivery core with a virtual clock; a `Node`
//! runs it on tokio's clock over `MemoryNetwork`. If the sim drifted from what a node does, a property proved on the sim would say nothing about the node: these
//! tests are what keeps the two together. Time is paused in the node's run, so its times are exact too.

use church_actor::delivery::CoreConfig;
use church_actor::{
    Actor, Codec, CodecError, Confirmation, Context, FnCodec, MemoryNetwork, Node, NodeConfig,
    NodeId,
};
use church_schedule::Schedule;
use church_sim::Sim;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn byte() -> impl Codec<u8> {
    FnCodec::new(
        |n: &u8| vec![*n],
        |b: &[u8]| b.first().copied().ok_or_else(|| CodecError("empty".into())),
    )
}

/// What the actor of a node saw: each message and when (ms since the start).
type Seen = Arc<Mutex<Vec<(u8, u64)>>>;

struct Sink {
    seen: Seen,
    start: Instant,
}

impl Actor for Sink {
    type Message = u8;
    async fn handle(&mut self, n: u8, _: &Context<u8>) {
        let at = u64::try_from(self.start.elapsed().as_millis()).expect("small");
        self.seen.lock().expect("a list").push((n, at));
    }
}

struct Real {
    net: MemoryNetwork,
    a: Node<church_actor::MemoryTransport>,
    b: Node<church_actor::MemoryTransport>,
    seen: Seen,
    start: Instant,
    _keep: Vec<Box<dyn std::any::Any + Send>>,
}

fn real(ordered: bool) -> Real {
    let net = MemoryNetwork::new();
    let config = || NodeConfig {
        resend: Schedule::constant(ms(50)).take(200),
        ordered,
        ..NodeConfig::default()
    };
    let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
    let (a, b) = (
        Node::new(ida.clone(), net.endpoint(&ida), config()),
        Node::new(idb.clone(), net.endpoint(&idb), config()),
    );
    let seen: Seen = Arc::default();
    let start = Instant::now();
    let sink = church_actor::spawn(
        Sink {
            seen: Arc::clone(&seen),
            start,
        },
        64,
    );
    b.expose("sink", &sink.addr(), byte());
    let keep: Vec<Box<dyn std::any::Any + Send>> =
        vec![Box::new(a.start()), Box::new(b.start()), Box::new(sink)];
    Real {
        net,
        a,
        b,
        seen,
        start,
        _keep: keep,
    }
}

fn sim(ordered: bool) -> Sim {
    let mut sim = Sim::new(1);
    sim.node_config(move || CoreConfig {
        resend: Schedule::constant(ms(50)).take(200),
        ordered,
        ..CoreConfig::default()
    });
    sim.add_node("a");
    sim.add_node("b").expose("sink");
    sim
}

fn sim_seen(sim: &Sim) -> Vec<(u8, u64)> {
    sim.received("b")
        .iter()
        .map(|r| (r.payload[0], r.at))
        .collect()
}

fn real_seen(r: &Real) -> Vec<(u8, u64)> {
    r.seen.lock().expect("a list").clone()
}

fn since(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_millis()).expect("small")
}

#[tokio::test(start_paused = true)]
async fn a_partition_that_ends_between_two_resends_delivers_at_the_next_resend_in_both() {
    // the simulation
    let mut s = sim(false);
    s.partition("a", "b");
    s.send("a", "b", "sink", vec![7]);
    s.run_until(275);
    s.heal();
    assert!(s.run_until_idle(10_000));
    let (sim_delivery, sim_done) = (sim_seen(&s), s.now());

    // the node
    let r = real(false);
    r.net.partition(&NodeId::new("a"), &NodeId::new("b"));
    let remote = r.a.remote(&NodeId::new("b"), "sink", byte());
    let confirmed = tokio::spawn({
        let remote = remote.clone();
        async move { remote.send_confirmed(&7).await }
    });
    tokio::time::sleep(ms(275)).await;
    r.net.heal();
    assert_eq!(
        confirmed.await.expect("joined").expect("sent"),
        Confirmation::Delivered
    );
    let real_done = since(r.start);

    assert_eq!(sim_delivery, [(7, 300)]);
    assert_eq!(real_seen(&r), sim_delivery, "delivered at the same moment");
    assert_eq!(
        real_done, sim_done,
        "and the sender is told at the same moment"
    );
}

#[tokio::test(start_paused = true)]
async fn frames_lost_one_after_another_cost_the_same_number_of_resends_in_both() {
    // three frames lost: the sends at 0, 50 and 100 ms; the one at 150 gets through
    let mut s = sim(false);
    s.partition("a", "b");
    s.send("a", "b", "sink", vec![1]);
    s.run_until(120);
    s.heal();
    assert!(s.run_until_idle(10_000));

    let r = real(false);
    r.net.drop_next(3);
    let confirmed =
        r.a.remote(&NodeId::new("b"), "sink", byte())
            .send_confirmed(&1)
            .await
            .expect("sent");
    assert_eq!(confirmed, Confirmation::Delivered);

    assert_eq!(sim_seen(&s), [(1, 150)]);
    assert_eq!(real_seen(&r), sim_seen(&s));
    assert_eq!(since(r.start), s.now());
    assert_eq!(
        r.a.stats().resent,
        s.core("a").stats().resent,
        "the same resends"
    );
}

#[tokio::test(start_paused = true)]
async fn a_repeated_frame_reaches_the_actor_once_in_both_and_is_counted_as_a_duplicate_in_both() {
    let mut s = sim(false);
    s.link_all().duplicate_percent(100);
    s.send("a", "b", "sink", vec![3]);
    assert!(s.run_until_idle(10_000));

    let r = real(false);
    r.net.duplicate_next(1);
    r.a.remote(&NodeId::new("b"), "sink", byte())
        .send_confirmed(&3)
        .await
        .expect("sent");
    tokio::time::sleep(ms(10)).await;

    assert_eq!(sim_seen(&s).len(), 1);
    assert_eq!(real_seen(&r).len(), 1);
    assert!(s.core("b").stats().duplicates >= 1);
    assert!(
        r.b.stats().duplicates >= 1,
        "the node counted the repeat too"
    );
}

#[tokio::test(start_paused = true)]
async fn ordered_delivery_holds_what_came_ahead_of_a_lost_message_and_hands_over_together_in_both()
{
    // message 1 is lost, 2 and 3 arrive first and wait; 1 comes at the first resend and all three are handed over then, in order
    let mut s = sim(true);
    s.partition("a", "b");
    s.send("a", "b", "sink", vec![1]);
    s.run_until(1);
    s.heal();
    s.send("a", "b", "sink", vec![2]);
    s.send("a", "b", "sink", vec![3]);
    assert!(s.run_until_idle(10_000));

    let r = real(true);
    let remote = r.a.remote(&NodeId::new("b"), "sink", byte());
    r.net.drop_next(1);
    let handles: Vec<_> = [1u8, 2, 3]
        .into_iter()
        .map(|n| {
            let remote = remote.clone();
            tokio::spawn(async move { remote.send_confirmed(&n).await })
        })
        .collect();
    for h in handles {
        assert_eq!(
            h.await.expect("joined").expect("sent"),
            Confirmation::Delivered
        );
    }

    assert_eq!(sim_seen(&s), [(1, 50), (2, 50), (3, 50)]);
    assert_eq!(real_seen(&r), sim_seen(&s));
}

#[tokio::test(start_paused = true)]
async fn a_schedule_that_ends_inside_a_partition_gives_up_at_the_same_moment_in_both() {
    let schedule = || Schedule::constant(ms(100)).take(3);
    let mut s = Sim::new(1);
    s.node_config(move || CoreConfig {
        resend: schedule(),
        ..CoreConfig::default()
    });
    s.add_node("a");
    s.add_node("b").expose("sink");
    s.partition("a", "b");
    s.send("a", "b", "sink", vec![1]);
    assert!(s.run_until_idle(10_000));
    assert_eq!(s.undelivered("a"), 1);

    let net = MemoryNetwork::new();
    let config = NodeConfig {
        resend: schedule(),
        ..NodeConfig::default()
    };
    let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
    let a = Node::new(ida.clone(), net.endpoint(&ida), config);
    let _h = a.start();
    net.partition(&ida, &idb);
    let start = Instant::now();
    let outcome = a
        .remote(&idb, "sink", byte())
        .send_confirmed(&1)
        .await
        .expect("sent");
    assert_eq!(outcome, Confirmation::Undelivered);
    assert_eq!(
        since(start),
        s.now(),
        "3 resends and the wait for the last: 400 ms in both"
    );
    assert_eq!(a.stats().undelivered, s.core("a").stats().undelivered);
}
