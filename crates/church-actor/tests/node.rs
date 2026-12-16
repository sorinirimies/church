//! Nodes: delivery over a network that loses, repeats and splits, acknowledgements, resends, back-pressure across the network, and giving up.

use church_actor::{
    Actor, Codec, Confirmation, Context, FnCodec, MemoryNetwork, MemoryTransport, Node, NodeConfig,
    NodeId, Remote, Undelivered, spawn,
};
use church_schedule::Schedule;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};

fn codec() -> impl Codec<u32> {
    FnCodec::new(
        |n: &u32| n.to_le_bytes().to_vec(),
        |b: &[u8]| {
            <[u8; 4]>::try_from(b)
                .map(u32::from_le_bytes)
                .map_err(|_| church_actor::CodecError("not 4 bytes".into()))
        },
    )
}

/// An actor that reports what it gets, and can be held up.
struct Sink {
    out: mpsc::UnboundedSender<u32>,
    hold: Option<Arc<Notify>>,
}

impl Actor for Sink {
    type Message = u32;
    async fn handle(&mut self, m: u32, _: &Context<u32>) {
        if let Some(h) = &self.hold {
            h.notified().await;
        }
        let _ = self.out.send(m);
    }
}

fn quick() -> NodeConfig {
    NodeConfig {
        resend: Schedule::constant(Duration::from_millis(20)).take(50),
        ..NodeConfig::default()
    }
}

struct Pair {
    net: MemoryNetwork,
    a: Node<MemoryTransport>,
    b: Node<MemoryTransport>,
    to_b: Remote<MemoryTransport, u32>,
    out: mpsc::UnboundedReceiver<u32>,
    _hs: Vec<Box<dyn std::any::Any + Send>>,
}

fn pair(config: NodeConfig, capacity: usize, hold: Option<Arc<Notify>>) -> Pair {
    let net = MemoryNetwork::new();
    let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
    let a = Node::new(ida, net.endpoint(&NodeId::new("a")), config.clone());
    let b = Node::new(idb.clone(), net.endpoint(&idb), config);
    let (tx, out) = mpsc::unbounded_channel();
    let actor = spawn(Sink { out: tx, hold }, capacity);
    b.expose("sink", &actor.addr(), codec());
    let to_b = a.remote(&idb, "sink", codec());
    assert_eq!((to_b.peer(), to_b.actor()), (&idb, "sink"));
    let hs: Vec<Box<dyn std::any::Any + Send>> =
        vec![Box::new(a.start()), Box::new(b.start()), Box::new(actor)];
    Pair {
        net,
        a,
        b,
        to_b,
        out,
        _hs: hs,
    }
}

async fn drain(out: &mut mpsc::UnboundedReceiver<u32>) -> Vec<u32> {
    tokio::time::sleep(Duration::from_millis(1)).await;
    let mut v = Vec::new();
    while let Ok(x) = out.try_recv() {
        v.push(x);
    }
    v
}

#[tokio::test(start_paused = true)]
async fn a_message_arrives_is_acknowledged_and_the_outbox_empties() {
    let mut p = pair(quick(), 8, None);
    assert_eq!(
        p.to_b.send_confirmed(&41).await,
        Ok(Confirmation::Delivered)
    );
    assert_eq!(drain(&mut p.out).await, vec![41]);
    let (sa, sb) = (p.a.stats(), p.b.stats());
    assert_eq!((sa.sent, sa.acked, sa.resent, sa.undelivered), (1, 1, 0, 0));
    assert_eq!((sb.received, sb.duplicates), (1, 0));
    assert_eq!(p.a.outstanding(), 0);
    assert_eq!(p.a.id().as_str(), "a");
    assert!(format!("{:?}{:?}", p.a, p.to_b).contains("Node"));
}

#[tokio::test(start_paused = true)]
async fn a_lost_frame_is_sent_again_and_arrives_once() {
    let mut p = pair(quick(), 8, None);
    p.net.drop_next(1);
    assert_eq!(p.to_b.send_confirmed(&7).await, Ok(Confirmation::Delivered));
    assert_eq!(drain(&mut p.out).await, vec![7]);
    assert_eq!(p.a.stats().resent, 1);
}

#[tokio::test(start_paused = true)]
async fn a_lost_acknowledgement_makes_a_resend_that_the_receiver_recognises_as_a_repeat() {
    let mut p = pair(quick(), 8, None);
    p.net.drop_next_acks(2);
    assert_eq!(p.to_b.send_confirmed(&9).await, Ok(Confirmation::Delivered));
    assert_eq!(
        drain(&mut p.out).await,
        vec![9],
        "delivered to the actor once although sent three times"
    );
    assert_eq!(p.b.stats().duplicates, 2);
    assert_eq!(p.b.stats().received, 1);
}

#[tokio::test(start_paused = true)]
async fn a_duplicating_network_does_not_deliver_twice() {
    let mut p = pair(quick(), 8, None);
    p.net.duplicate_next(3);
    for n in 0..3u32 {
        p.to_b.send_confirmed(&n).await.unwrap();
    }
    let mut got = drain(&mut p.out).await;
    got.sort_unstable();
    assert_eq!(got, vec![0, 1, 2]);
    assert!(p.b.stats().duplicates >= 1);
}

#[tokio::test(start_paused = true)]
async fn a_partition_holds_messages_back_and_healing_delivers_them() {
    let mut p = pair(quick(), 8, None);
    p.net.partition(p.a.id(), p.b.id());
    for n in 1..=3u32 {
        p.to_b.send(&n).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        drain(&mut p.out).await.is_empty(),
        "nothing crosses the partition"
    );
    assert_eq!(p.a.outstanding(), 3);
    p.net.heal();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut got = drain(&mut p.out).await;
    got.sort_unstable();
    assert_eq!(got, vec![1, 2, 3]);
    assert_eq!(p.a.outstanding(), 0);
}

#[tokio::test(start_paused = true)]
async fn when_the_schedule_runs_out_the_sender_gives_up_and_says_so() {
    let given_up: Arc<Mutex<Vec<Undelivered>>> = Arc::default();
    let g2 = Arc::clone(&given_up);
    let config = NodeConfig {
        resend: Schedule::constant(Duration::from_millis(10)).take(3),
        on_undelivered: Some(Arc::new(move |u: &Undelivered| {
            g2.lock().unwrap().push(u.clone())
        })),
        ..NodeConfig::default()
    };
    let p = pair(config, 8, None);
    p.net.partition(p.a.id(), p.b.id());
    assert_eq!(
        p.to_b.send_confirmed(&5).await,
        Ok(Confirmation::Undelivered)
    );
    let s = p.a.stats();
    assert_eq!((s.undelivered, s.resent), (1, 3));
    assert_eq!(p.a.outstanding(), 0);
    let list = given_up.lock().unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(
        (list[0].to.as_str(), list[0].actor.as_str(), list[0].seq),
        ("b", "sink", 1)
    );
}

#[tokio::test(start_paused = true)]
async fn a_full_mailbox_is_not_acknowledged_so_pressure_crosses_the_network_and_nothing_is_lost() {
    let hold = Arc::new(Notify::new());
    let mut p = pair(quick(), 1, Some(Arc::clone(&hold)));
    for n in 1..=4u32 {
        p.to_b.send(&n).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        p.b.stats().backpressure >= 1,
        "the actor is stuck, its mailbox is full, the rest is refused"
    );
    assert!(
        p.a.outstanding() >= 1,
        "unacknowledged messages are still the sender's"
    );
    for _ in 0..4 {
        hold.notify_one();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let mut got = drain(&mut p.out).await;
    got.sort_unstable();
    assert_eq!(got, vec![1, 2, 3, 4], "each exactly once");
    assert_eq!(p.a.outstanding(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_message_for_an_actor_that_is_not_exposed_is_never_acknowledged() {
    let config = NodeConfig {
        resend: Schedule::constant(Duration::from_millis(10)).take(2),
        ..NodeConfig::default()
    };
    let p = pair(config, 8, None);
    let nobody = p.a.remote(p.b.id(), "nobody", codec());
    assert_eq!(
        nobody.send_confirmed(&1).await,
        Ok(Confirmation::Undelivered)
    );
    assert!(p.b.stats().unrouted >= 1);
}

#[tokio::test(start_paused = true)]
async fn bytes_that_do_not_decode_are_acknowledged_and_dropped_so_they_do_not_loop_forever() {
    let net = MemoryNetwork::new();
    let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
    let a = Node::new(ida, net.endpoint(&NodeId::new("a")), quick());
    let b = Node::new(idb.clone(), net.endpoint(&idb), quick());
    let (tx, mut out) = mpsc::unbounded_channel();
    let actor = spawn(
        Sink {
            out: tx,
            hold: None,
        },
        8,
    );
    b.expose("sink", &actor.addr(), codec());
    // the sender encodes a u64 where the receiver expects a u32
    let wrong = a.remote(
        &idb,
        "sink",
        FnCodec::new(|n: &u64| n.to_le_bytes().to_vec(), |_: &[u8]| Ok(0u64)),
    );
    let (_ha, _hb) = (a.start(), b.start());
    assert_eq!(
        wrong.send_confirmed(&1).await,
        Ok(Confirmation::Delivered),
        "acknowledged: the sender stops"
    );
    assert!(drain(&mut out).await.is_empty());
    assert_eq!(b.stats().undecodable, 1);
}

#[tokio::test(start_paused = true)]
async fn garbage_on_the_wire_is_counted_and_the_node_keeps_working() {
    let mut p = pair(quick(), 8, None);
    let intruder = p.net.endpoint(&NodeId::new("evil"));
    church_actor::Transport::send(&intruder, p.b.id(), vec![1, 2, 3])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(p.b.stats().bad_frames, 1);
    p.to_b.send_confirmed(&3).await.unwrap();
    assert_eq!(drain(&mut p.out).await, vec![3]);
}

#[tokio::test(start_paused = true)]
async fn a_sender_that_restarts_and_counts_from_one_again_is_not_mistaken_for_repeats() {
    let net = MemoryNetwork::new();
    let idb = NodeId::new("b");
    let b = Node::new(idb.clone(), net.endpoint(&idb), quick());
    let (tx, mut out) = mpsc::unbounded_channel();
    let actor = spawn(
        Sink {
            out: tx,
            hold: None,
        },
        64,
    );
    b.expose("sink", &actor.addr(), codec());
    let _hb = b.start();
    for life in 0..2u32 {
        // a new node with the same name: a new session, numbering from 1 again
        let a = Node::new(NodeId::new("a"), net.endpoint(&NodeId::new("a")), quick());
        let _ha = a.start();
        let to_b = a.remote(&idb, "sink", codec());
        for n in 0..3u32 {
            to_b.send_confirmed(&(life * 10 + n)).await.unwrap();
        }
    }
    let mut got = drain(&mut out).await;
    got.sort_unstable();
    assert_eq!(
        got,
        vec![0, 1, 2, 10, 11, 12],
        "the second life's numbers 1 to 3 were not dropped as repeats"
    );
}

#[tokio::test(start_paused = true)]
async fn the_limit_on_outstanding_messages_makes_a_further_send_wait() {
    let config = NodeConfig {
        max_outstanding: 1,
        resend: Schedule::constant(Duration::from_millis(100)).take(3),
        ..NodeConfig::default()
    };
    let p = pair(config, 8, None);
    p.net.partition(p.a.id(), p.b.id());
    p.to_b.send(&1).await.unwrap();
    let second = {
        let r = p.to_b.clone();
        tokio::spawn(async move { r.send(&2).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !second.is_finished(),
        "one is outstanding and that is the limit"
    );
    tokio::time::sleep(Duration::from_millis(300)).await; // the first (three resends, 100 ms apart) is given up on, freeing the place
    second.await.unwrap().unwrap();
    assert_eq!(
        p.a.stats().undelivered,
        1,
        "only the first so far: the second was just let through"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_thousand_messages_over_a_network_that_keeps_losing_frames_arrive_exactly_once_each() {
    let config = NodeConfig {
        resend: Schedule::constant(Duration::from_millis(5)).take(2_000),
        ..NodeConfig::default()
    };
    let mut p = pair(config, 2_000, None);
    let net = p.net.clone();
    // a network that loses and repeats frames at random: a quarter of the milliseconds arm a loss, another quarter a repeat. It used to arm one of each every
    // single millisecond, which is the loss of every frame sent after a quiet millisecond: a message left alone (its resends 5 ms apart) could never get
    // through. Whether that happened depended on how fast the node was (release builds found it at once), not on what it does
    let chaos = tokio::spawn(async move {
        let mut rng = 0x2545_F491_4F6C_DD1Du64;
        loop {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            if rng & 3 == 0 {
                net.drop_next(1);
            }
            if (rng >> 8) & 3 == 0 {
                net.duplicate_next(1);
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    let sends: Vec<_> = (0..1_000u32)
        .map(|n| {
            let r = p.to_b.clone();
            tokio::spawn(async move { r.send_confirmed(&n).await })
        })
        .collect();
    for s in sends {
        assert_eq!(s.await.unwrap(), Ok(Confirmation::Delivered));
    }
    chaos.abort();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut got = Vec::new();
    while let Ok(v) = p.out.try_recv() {
        got.push(v);
    }
    got.sort_unstable();
    assert_eq!(got, (0..1_000).collect::<Vec<_>>(), "all 1000, none twice");
    assert!(
        p.a.stats().resent > 0 && p.b.stats().duplicates > 0,
        "the faults really happened"
    );
}

/// A transport that fails when told to, around the in-memory one.
struct Flaky {
    inner: MemoryTransport,
    fail_sends: AtomicU32,
    fail_receives: AtomicU32,
}

#[derive(Debug)]
struct Broken;

impl std::fmt::Display for Broken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the link is down")
    }
}

impl std::error::Error for Broken {}

impl church_actor::Transport for Flaky {
    type Error = Broken;

    async fn send(&self, to: &NodeId, frame: Vec<u8>) -> Result<(), Broken> {
        let n = self.fail_sends.load(Ordering::SeqCst);
        if n > 0 {
            self.fail_sends.store(n - 1, Ordering::SeqCst);
            return Err(Broken);
        }
        church_actor::Transport::send(&self.inner, to, frame)
            .await
            .map_err(|e| match e {})
    }

    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, Broken> {
        let n = self.fail_receives.load(Ordering::SeqCst);
        if n > 0 {
            self.fail_receives.store(n - 1, Ordering::SeqCst);
            return Err(Broken);
        }
        church_actor::Transport::receive(&self.inner)
            .await
            .map_err(|e| match e {})
    }
}

#[tokio::test(start_paused = true)]
async fn transport_errors_are_counted_and_do_not_stop_the_node_or_lose_the_message() {
    let net = MemoryNetwork::new();
    let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
    let flaky = Flaky {
        inner: net.endpoint(&ida),
        fail_sends: AtomicU32::new(2),
        fail_receives: AtomicU32::new(1),
    };
    let a = Node::new(ida, flaky, quick());
    let b = Node::new(idb.clone(), net.endpoint(&idb), quick());
    let (tx, mut out) = mpsc::unbounded_channel();
    let actor = spawn(
        Sink {
            out: tx,
            hold: None,
        },
        8,
    );
    b.expose("sink", &actor.addr(), codec());
    let (ha, _hb) = (a.start(), b.start());
    let to_b = a.remote(&idb, "sink", codec());
    assert_eq!(
        to_b.send_confirmed(&6).await,
        Ok(Confirmation::Delivered),
        "the first two sends failed, the third got through"
    );
    assert_eq!(drain(&mut out).await, vec![6]);
    assert!(
        a.stats().transport_errors >= 3,
        "two sends and one receive failed: {}",
        a.stats().transport_errors
    );
    assert!(ha.is_running());
    ha.stop();
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(!ha.is_running(), "stopped");
    assert_eq!(Broken.to_string(), "the link is down");
}

#[tokio::test(start_paused = true)]
async fn a_closed_mailbox_is_not_acknowledged_and_the_sender_gives_up_in_the_end() {
    let net = MemoryNetwork::new();
    let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
    let config = NodeConfig {
        resend: Schedule::constant(Duration::from_millis(10)).take(2),
        ..NodeConfig::default()
    };
    let a = Node::new(ida, net.endpoint(&NodeId::new("a")), config.clone());
    let b = Node::new(idb.clone(), net.endpoint(&idb), config);
    let (tx, _out) = mpsc::unbounded_channel();
    let actor = spawn(
        Sink {
            out: tx,
            hold: None,
        },
        8,
    );
    actor.addr().close();
    b.expose("sink", &actor.addr(), codec());
    let (_ha, _hb) = (a.start(), b.start());
    let to_b = a.remote(&idb, "sink", codec());
    assert_eq!(to_b.send_confirmed(&1).await, Ok(Confirmation::Undelivered));
    assert!(b.stats().backpressure >= 1);
    assert_eq!(b.stats().received, 0);
}

#[tokio::test(start_paused = true)]
async fn an_acknowledgement_from_an_earlier_session_is_ignored() {
    let mut p = pair(quick(), 8, None);
    p.net.partition(p.a.id(), p.b.id());
    p.to_b.send(&1).await.unwrap();
    // a stray ack with a session that is not this node's current one, for the same number
    let stray = p.net.endpoint(&NodeId::new("b"));
    church_actor::Transport::send(
        &stray,
        p.a.id(),
        church_actor::Frame::ack(12345, 1).encode(),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(p.a.stats().acked, 0, "not this node's message");
    assert_eq!(p.a.outstanding(), 1);
    assert!(drain(&mut p.out).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn sending_to_a_node_nobody_runs_is_lost_quietly_and_the_network_counts_it() {
    let net = MemoryNetwork::new();
    let a = Node::new(
        NodeId::new("a"),
        net.endpoint(&NodeId::new("a")),
        NodeConfig {
            resend: Schedule::constant(Duration::from_millis(5)).take(1),
            ..NodeConfig::default()
        },
    );
    let _ha = a.start();
    let ghost = a.remote(&NodeId::new("ghost"), "x", codec());
    assert_eq!(
        ghost.send_confirmed(&1).await,
        Ok(Confirmation::Undelivered)
    );
    assert!(net.sent() >= 1);
    assert_eq!(net.delivered(), 0);
    assert!(
        format!("{net:?}").contains("MemoryNetwork")
            && format!("{:?}", MemoryNetwork::default()).contains("sent")
    );
    assert!(
        format!(
            "{:?}{:?}",
            NodeConfig::default(),
            net.endpoint(&NodeId::new("z"))
        )
        .contains("max_outstanding")
    );
    assert_eq!(
        church_actor::RemoteError::Closed.to_string(),
        "the node is shut down"
    );
}

fn config(resend: Schedule<()>, dedupe_window: usize) -> NodeConfig {
    NodeConfig {
        resend,
        dedupe_window,
        ..NodeConfig::default()
    }
}

#[tokio::test(start_paused = true)]
async fn a_message_resent_after_more_later_ones_than_the_receiver_remembers_is_still_delivered() {
    // the first frame is lost and resent only after 300 ms; ten later messages arrive meanwhile, and the receiver holds four numbers at most.
    // It used to close over the gap and take the resend for a repeat: acknowledged, reported delivered, and never given to the actor
    let mut p = pair(
        config(Schedule::constant(Duration::from_millis(300)).take(20), 4),
        64,
        None,
    );
    p.net.drop_next(1);
    let first = {
        let to_b = p.to_b.clone();
        tokio::spawn(async move { to_b.send_confirmed(&0).await })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    let later: Vec<_> = (1..=10u32)
        .map(|n| {
            let to_b = p.to_b.clone();
            tokio::spawn(async move { to_b.send_confirmed(&n).await })
        })
        .collect();
    assert_eq!(first.await.unwrap(), Ok(Confirmation::Delivered));
    for t in later {
        assert_eq!(t.await.unwrap(), Ok(Confirmation::Delivered));
    }
    let mut got = drain(&mut p.out).await;
    got.sort_unstable();
    assert_eq!(got, (0..=10).collect::<Vec<u32>>(), "each once, none lost");
    let stats = p.b.stats();
    assert_eq!(stats.received, 11);
    assert!(
        stats.backpressure > 0,
        "the ones beyond the window were made to wait, not guessed at"
    );
    assert_eq!(p.a.outstanding(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_message_given_up_on_does_not_hold_the_receiver_back_for_ever() {
    // the first message is never delivered (three sends lost, then given up on). The receiver holds two numbers at most: without word from the
    // sender that the first is finished, the third message after it would wait for ever
    let mut p = pair(
        config(Schedule::constant(Duration::from_millis(20)).take(2), 2),
        64,
        None,
    );
    p.net.drop_next(3);
    assert_eq!(
        p.to_b.send_confirmed(&0).await,
        Ok(Confirmation::Undelivered)
    );
    for n in 1..=20u32 {
        assert_eq!(
            p.to_b.send_confirmed(&n).await,
            Ok(Confirmation::Delivered),
            "{n}"
        );
    }
    assert_eq!(drain(&mut p.out).await, (1..=20).collect::<Vec<u32>>());
    assert_eq!(p.b.stats().backpressure, 0);
}

#[tokio::test(start_paused = true)]
async fn each_receiving_node_gets_numbers_without_holes() {
    // one sender, two receivers, turn about. With one numbering for both, each would see every second number, hold them all as "beyond a gap",
    // and (holding two at most) stop taking messages
    let net = MemoryNetwork::new();
    let cfg = config(Schedule::constant(Duration::from_millis(20)).take(3), 2);
    let ids = [NodeId::new("a"), NodeId::new("b"), NodeId::new("c")];
    let nodes: Vec<_> = ids
        .iter()
        .map(|id| Node::new(id.clone(), net.endpoint(id), cfg.clone()))
        .collect();
    let (tx, mut out) = mpsc::unbounded_channel();
    let actor = spawn(
        Sink {
            out: tx,
            hold: None,
        },
        1024,
    );
    nodes[1].expose("sink", &actor.addr(), codec());
    nodes[2].expose("sink", &actor.addr(), codec());
    let _running: Vec<_> = nodes.iter().map(Node::start).collect();
    let to_b = nodes[0].remote(&ids[1], "sink", codec());
    let to_c = nodes[0].remote(&ids[2], "sink", codec());
    for n in 0..50u32 {
        assert_eq!(to_b.send_confirmed(&n).await, Ok(Confirmation::Delivered));
        assert_eq!(
            to_c.send_confirmed(&(1_000 + n)).await,
            Ok(Confirmation::Delivered)
        );
    }
    assert_eq!(drain(&mut out).await.len(), 100);
    for receiver in &nodes[1..] {
        let s = receiver.stats();
        assert_eq!((s.received, s.backpressure, s.duplicates), (50, 0, 0));
    }
}

#[tokio::test(start_paused = true)]
async fn the_last_resend_is_given_time_to_be_acknowledged() {
    // one resend allowed; the first frame is lost, the resend arrives. Giving up right after sending it reported a delivered message as undelivered
    let mut p = pair(
        config(Schedule::constant(Duration::from_millis(100)).take(1), 16),
        8,
        None,
    );
    p.net.drop_next(1);
    assert_eq!(p.to_b.send_confirmed(&7).await, Ok(Confirmation::Delivered));
    assert_eq!(drain(&mut p.out).await, [7]);
    let s = p.a.stats();
    assert_eq!((s.resent, s.acked, s.undelivered), (1, 1, 0));
    // and when the resend is lost too, it gives up one delay after it: 200 ms in all
    p.net.drop_next(2);
    let start = tokio::time::Instant::now();
    assert_eq!(
        p.to_b.send_confirmed(&8).await,
        Ok(Confirmation::Undelivered)
    );
    assert_eq!(start.elapsed(), Duration::from_millis(200));
}

#[tokio::test(start_paused = true)]
async fn a_late_frame_of_a_senders_earlier_life_neither_arrives_nor_wipes_what_is_known_of_the_present_one()
 {
    use church_actor::{Frame, Transport};
    let mut p = pair(quick(), 8, None);
    // a sender written by hand, so the sessions are ours to choose
    let x = NodeId::new("x");
    let wire = p.net.endpoint(&x);
    let frame = |session: u64, seq: u64, n: u32| {
        Frame::data(session, seq, "sink", n.to_le_bytes().to_vec())
            .with_low(seq)
            .encode()
    };
    let send = |bytes: Vec<u8>| async {
        wire.send(p.b.id(), bytes).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    send(frame(100, 1, 1)).await;
    send(frame(100, 2, 2)).await;
    // a frame of the life before arrives late
    send(frame(50, 1, 99)).await;
    // and the present life's messages are still known: a repeat is a repeat
    send(frame(100, 1, 1)).await;
    send(frame(100, 2, 2)).await;
    // a later life starts from 1 again
    send(frame(200, 1, 3)).await;
    let s = p.b.stats();
    assert_eq!((s.received, s.stale, s.duplicates), (3, 1, 2));
    assert_eq!(drain(&mut p.out).await, [1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn draining_refuses_new_sends_and_waits_for_what_was_sent_to_end() {
    use church_actor::{RemoteAskError, RemoteError};
    // nothing outstanding: done at once, and the node says it is draining
    let mut p = pair(quick(), 8, None);
    assert!(!p.a.is_draining());
    p.to_b.send(&1).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let asked = tokio::time::Instant::now();
    assert_eq!(p.a.drain(Duration::from_secs(5)).await, 0);
    assert_eq!(asked.elapsed(), Duration::ZERO);
    assert!(p.a.is_draining());
    assert_eq!(p.to_b.send(&2).await, Err(RemoteError::Closed));
    let ask =
        p.a.remote_ask::<u32, u32>(p.b.id(), "nobody", codec(), codec());
    assert_eq!(
        ask.ask(&1, Duration::from_secs(1)).await,
        Err(RemoteAskError::Closed)
    );
    assert_eq!(drain(&mut p.out).await, [1]);

    // messages held back by a partition that heals during the wait: the drain ends when the last is acknowledged, not at its limit
    let mut p = pair(quick(), 8, None);
    p.net.partition(p.a.id(), p.b.id());
    for n in 1..=3u32 {
        p.to_b.send(&n).await.unwrap();
    }
    let net = p.net.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        net.heal();
    });
    let asked = tokio::time::Instant::now();
    assert_eq!(p.a.drain(Duration::from_secs(5)).await, 0);
    assert!(asked.elapsed() >= Duration::from_millis(200));
    assert!(
        asked.elapsed() < Duration::from_millis(300),
        "{:?}",
        asked.elapsed()
    );
    let mut got = drain(&mut p.out).await;
    got.sort_unstable();
    assert_eq!(got, [1, 2, 3]);
    // the node being drained still takes what others send it
    let back = p.b.remote(p.a.id(), "nobody", codec());
    back.send(&9).await.unwrap();

    // a partition that does not heal in time: the wait ends at its limit and says how many are left
    let p = pair(
        NodeConfig {
            resend: Schedule::constant(Duration::from_millis(20)).take(10_000),
            ..NodeConfig::default()
        },
        8,
        None,
    );
    p.net.partition(p.a.id(), p.b.id());
    for n in 1..=2u32 {
        p.to_b.send(&n).await.unwrap();
    }
    let asked = tokio::time::Instant::now();
    assert_eq!(p.a.drain(Duration::from_millis(500)).await, 2);
    assert_eq!(asked.elapsed(), Duration::from_millis(500));
}
