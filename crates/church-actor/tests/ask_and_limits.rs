//! Questions across nodes, the limits a node sets on its peers, and the authenticated transport.

use church_actor::{
    Actor, Codec, CodecError, Context, FnCodec, MemoryNetwork, MemoryTransport, Node, NodeConfig,
    NodeId, RemoteAskError, Reply, Transport, spawn,
};
use church_schedule::Schedule;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

fn num() -> impl Codec<u32> {
    FnCodec::new(
        |n: &u32| n.to_le_bytes().to_vec(),
        |b: &[u8]| {
            <[u8; 4]>::try_from(b)
                .map(u32::from_le_bytes)
                .map_err(|_| CodecError("not 4 bytes".into()))
        },
    )
}

fn text() -> impl Codec<String> {
    FnCodec::new(
        |s: &String| s.as_bytes().to_vec(),
        |b: &[u8]| String::from_utf8(b.to_vec()).map_err(|e| CodecError(e.to_string())),
    )
}

enum Msg {
    /// Answers "<n> squared is <n*n>"; 0 drops the reply, 13 crashes.
    Square(u32, Reply<String>),
    Tell,
}

#[derive(Default)]
struct Squarer {
    asked: Arc<AtomicU32>,
    told: Arc<AtomicU32>,
}

impl Actor for Squarer {
    type Message = Msg;
    async fn handle(&mut self, m: Msg, _: &Context<Msg>) {
        match m {
            Msg::Square(0, reply) => drop(reply),
            Msg::Square(13, _) => panic!("unlucky"),
            Msg::Square(n, reply) => {
                self.asked.fetch_add(1, Ordering::SeqCst);
                reply.send(format!("{n} squared is {}", n * n));
            }
            Msg::Tell => {
                self.told.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
}

fn quick() -> NodeConfig {
    NodeConfig {
        resend: Schedule::constant(Duration::from_millis(20)).take(10),
        ..NodeConfig::default()
    }
}

struct World {
    net: MemoryNetwork,
    a: Node<MemoryTransport>,
    b: Node<MemoryTransport>,
    asked: Arc<AtomicU32>,
    told: Arc<AtomicU32>,
    _keep: Vec<Box<dyn std::any::Any + Send>>,
}

fn world(config_b: NodeConfig) -> World {
    let net = MemoryNetwork::new();
    let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
    let a = Node::new(ida.clone(), net.endpoint(&ida), quick());
    let b = Node::new(idb.clone(), net.endpoint(&idb), config_b);
    let squarer = Squarer::default();
    let (asked, told) = (Arc::clone(&squarer.asked), Arc::clone(&squarer.told));
    let actor = spawn(squarer, 64);
    b.expose_ask("square", &actor.addr(), num(), text(), Msg::Square);
    b.expose(
        "tell",
        &actor.addr(),
        FnCodec::new(
            |_: &Msg| Vec::new(),
            |b: &[u8]| {
                <[u8; 4]>::try_from(b)
                    .map(|_| Msg::Tell)
                    .map_err(|_| CodecError("not 4 bytes".into()))
            },
        ),
    );
    let keep: Vec<Box<dyn std::any::Any + Send>> =
        vec![Box::new(a.start()), Box::new(b.start()), Box::new(actor)];
    World {
        net,
        a,
        b,
        asked,
        told,
        _keep: keep,
    }
}

const WAIT: Duration = Duration::from_secs(2);

#[tokio::test(start_paused = true)]
async fn a_question_to_another_node_comes_back_answered() {
    let w = world(quick());
    let ask = w.a.remote_ask(w.b.id(), "square", num(), text());
    assert_eq!(ask.ask(&7, WAIT).await, Ok("7 squared is 49".to_string()));
    assert_eq!(
        ask.clone().ask(&3, WAIT).await,
        Ok("3 squared is 9".to_string())
    );
    assert!(format!("{ask:?}").contains("square"));
    // nothing is left in the books of either node
    assert_eq!((w.a.outstanding(), w.b.outstanding()), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn through_a_network_that_loses_and_repeats_frames_each_question_is_asked_once_and_answered()
{
    let w = world(quick());
    let ask = w.a.remote_ask(w.b.id(), "square", num(), text());
    for n in 1..=30u32 {
        // lose the question, then its ack, then repeat a frame, in turn
        match n % 3 {
            0 => w.net.drop_next(1),
            1 => w.net.drop_next_acks(1),
            _ => w.net.duplicate_next(2),
        }
        let n = if n == 13 { 14 } else { n };
        assert_eq!(
            ask.ask(&n, WAIT).await,
            Ok(format!("{n} squared is {}", n * n))
        );
    }
    assert_eq!(
        w.asked.load(Ordering::SeqCst),
        30,
        "each asked exactly once"
    );
    assert!(w.a.stats().resent > 0 && w.b.stats().duplicates > 0);
}

#[tokio::test(start_paused = true)]
async fn every_way_a_question_can_fail_has_its_own_answer() {
    let w = world(quick());
    let ask = w.a.remote_ask(w.b.id(), "square", num(), text());
    // the actor drops the reply: told at once, not after the full wait
    let start = tokio::time::Instant::now();
    assert_eq!(ask.ask(&0, WAIT).await, Err(RemoteAskError::NoReply));
    assert!(start.elapsed() < Duration::from_millis(100));
    // the answer does not decode (the asker expects a number, the actor answers text)
    let wrong = w.a.remote_ask::<u32, u32>(w.b.id(), "square", num(), num());
    assert!(matches!(
        wrong.ask(&5, WAIT).await,
        Err(RemoteAskError::Undecodable(_))
    ));
    // the question never arrives: given up on
    w.net.partition(w.a.id(), w.b.id());
    assert_eq!(ask.ask(&2, WAIT).await, Err(RemoteAskError::Undelivered));
    // or the time allowed is shorter than that
    assert_eq!(
        ask.ask(&2, Duration::from_millis(30)).await,
        Err(RemoteAskError::TimedOut)
    );
    w.net.heal();
    // the actor crashes on the question: its reply is dropped with it
    assert_eq!(ask.ask(&13, WAIT).await, Err(RemoteAskError::NoReply));
    for e in [
        RemoteAskError::Closed,
        RemoteAskError::Undelivered,
        RemoteAskError::NoReply,
        RemoteAskError::TimedOut,
        RemoteAskError::Undecodable(CodecError("x".into())),
    ] {
        assert!(!e.to_string().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn an_asker_that_stops_waiting_leaves_nothing_behind_and_a_late_answer_is_dropped() {
    let w = world(quick());
    let ask = w.a.remote_ask(w.b.id(), "square", num(), text());
    // the answer cannot come back for a while
    w.net.drop_next_acks(1);
    w.net.partition(w.a.id(), w.b.id());
    assert_eq!(
        ask.ask(&4, Duration::from_millis(10)).await,
        Err(RemoteAskError::TimedOut)
    );
    w.net.heal();
    tokio::time::sleep(Duration::from_millis(500)).await;
    // the question got through after all and was answered; the answer found no one waiting, and the next question is not confused by it
    assert_eq!(ask.ask(&5, WAIT).await, Ok("5 squared is 25".to_string()));
}

/// An actor that hands every question's reply to the test, to be answered when the test likes.
struct Holder(tokio::sync::mpsc::UnboundedSender<Reply<String>>);

impl Actor for Holder {
    type Message = Reply<String>;
    async fn handle(&mut self, reply: Reply<String>, _: &Context<Reply<String>>) {
        let _ = self.0.send(reply);
    }
}

#[tokio::test(start_paused = true)]
async fn only_the_node_that_was_asked_can_answer_and_only_a_question_of_this_life() {
    let net = MemoryNetwork::new();
    let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
    let b = Node::new(idb.clone(), net.endpoint(&idb), quick());
    let (held_tx, mut held) = tokio::sync::mpsc::unbounded_channel();
    let holder = spawn(Holder(held_tx), 8);
    b.expose_ask("hold", &holder.addr(), num(), text(), |_: u32, reply| reply);
    let _b_running = b.start();

    // the first life of node a asks, and is gone before the answer
    let first_life = Node::new(ida.clone(), net.endpoint(&ida), quick());
    let first_running = first_life.start();
    let ask = first_life.remote_ask(&idb, "hold", num(), text());
    let first = tokio::spawn(async move { ask.ask(&1, WAIT).await });
    let reply_to_first = held.recv().await.expect("the first question");
    first.abort();
    drop(first_running);

    // its second life asks again: the numbering of questions starts over, so this is "question 1" too
    let a = Node::new(ida.clone(), net.endpoint(&ida), quick());
    let _a_running = a.start();
    let ask = a.remote_ask(&idb, "hold", num(), text());
    let second = tokio::spawn(async move { ask.ask(&2, WAIT).await });
    let reply_to_second = held.recv().await.expect("the second question");

    // the answer to the first life's question arrives now: it is not this life's
    reply_to_first.send("for the first life".to_string());
    // and a third node answers "question 1" in b's place, with a token it could have read off the wire
    let seen_on_the_wire = {
        let listener = net.endpoint(&NodeId::new("listener"));
        let probe = a.remote_ask::<u32, u32>(&NodeId::new("listener"), "x", num(), num());
        tokio::spawn(async move { probe.ask(&0, Duration::from_millis(1)).await });
        let (_, bytes) = listener.receive().await.expect("open").expect("a frame");
        church_actor::Frame::decode(&bytes)
            .expect("a frame")
            .payload[..8]
            .to_vec()
    };
    let forged = [
        seen_on_the_wire,
        1u64.to_le_bytes().to_vec(),
        vec![1],
        b"forged".to_vec(),
    ]
    .concat();
    raw(
        &net,
        "mallory",
        &ida,
        church_actor::Frame::data(1, 1, "\u{0}reply", forged).encode(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!second.is_finished(), "neither was taken for the answer");

    reply_to_second.send("the real answer".to_string());
    assert_eq!(
        second.await.expect("the asker"),
        Ok("the real answer".to_string())
    );
}

/// A frame as a node would send it, from `from` to `b`.
async fn raw(net: &MemoryNetwork, from: &str, to: &NodeId, frame: Vec<u8>) {
    let wire = net.endpoint(&NodeId::new(from));
    wire.send(to, frame).await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
}

fn tell(session: u64, seq: u64) -> Vec<u8> {
    church_actor::Frame::data(session, seq, "tell", 1u32.to_le_bytes().to_vec()).encode()
}

#[tokio::test(start_paused = true)]
async fn a_node_bounds_what_strangers_can_make_it_hold() {
    let w = world(NodeConfig {
        max_frame_bytes: 64,
        max_senders: 3,
        ..quick()
    });
    // a frame larger than allowed is dropped unread
    let big = church_actor::Frame::data(1, 1, "tell", vec![0; 100]).encode();
    raw(&w.net, "x0", w.b.id(), big).await;
    assert_eq!((w.b.stats().refused, w.told.load(Ordering::SeqCst)), (1, 0));
    // a flood of made-up sender names: three are remembered, the rest refused, however many come
    for i in 0..50 {
        raw(&w.net, &format!("ghost-{i}"), w.b.id(), tell(1, 1)).await;
    }
    assert_eq!(w.told.load(Ordering::SeqCst), 3);
    assert_eq!(w.b.stats().refused, 1 + 47);
    // a sender already known is still served
    raw(&w.net, "ghost-0", w.b.id(), tell(1, 2)).await;
    assert_eq!(w.told.load(Ordering::SeqCst), 4);
}

#[tokio::test(start_paused = true)]
async fn with_a_list_of_peers_frames_from_anyone_else_are_dropped() {
    let w = world(NodeConfig {
        accept_from: Some(Arc::new(HashSet::from([NodeId::new("a")]))),
        ..quick()
    });
    raw(&w.net, "mallory", w.b.id(), tell(1, 1)).await;
    assert_eq!((w.b.stats().refused, w.told.load(Ordering::SeqCst)), (1, 0));
    let ask = w.a.remote_ask(w.b.id(), "square", num(), text());
    assert_eq!(ask.ask(&2, WAIT).await, Ok("2 squared is 4".to_string()));
    assert!(format!("{:?}", NodeConfig::default()).contains("max_senders"));
}

#[cfg(feature = "auth")]
mod auth {
    use super::*;
    use church_actor::{Authenticated, Confirmation};

    const KEY: &[u8] = b"0123456789abcdef0123456789abcdef";

    fn node(net: &MemoryNetwork, name: &str, key: &[u8]) -> Node<Authenticated<MemoryTransport>> {
        let id = NodeId::new(name);
        let transport = Authenticated::new(net.endpoint(&id), &id, key);
        Node::new(id, transport, quick())
    }

    #[tokio::test(start_paused = true)]
    async fn nodes_with_the_key_talk_and_everything_else_is_dropped() {
        let net = MemoryNetwork::new();
        let (a, b) = (node(&net, "a", KEY), node(&net, "b", KEY));
        let squarer = Squarer::default();
        let asked = Arc::clone(&squarer.asked);
        let actor = spawn(squarer, 8);
        b.expose_ask("square", &actor.addr(), num(), text(), Msg::Square);
        let _running = (a.start(), b.start());
        let ask = a.remote_ask(b.id(), "square", num(), text());
        assert_eq!(ask.ask(&6, WAIT).await, Ok("6 squared is 36".to_string()));

        // no tag at all, in the name of a real node
        let question = [vec![0; 16], 9u32.to_le_bytes().to_vec()].concat();
        let forged = church_actor::Frame::data(u64::MAX, 1, "square", question).encode();
        raw(&net, "a", b.id(), forged.clone()).await;
        // a tag made with another key
        let outsider = Authenticated::new(
            net.endpoint(&NodeId::new("a")),
            &NodeId::new("a"),
            b"another key",
        );
        outsider.send(b.id(), forged).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(asked.load(Ordering::SeqCst), 1, "only the real question");
        assert_eq!(
            b.stats().stale + b.stats().received,
            1,
            "the node saw none of the forgeries"
        );
        // (the endpoints made above took over node a's inbox; what matters here is what b accepted)
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_with_the_wrong_key_is_not_heard_and_the_sender_is_told_undelivered() {
        let net = MemoryNetwork::new();
        let (a, b) = (node(&net, "a", b"one key"), node(&net, "b", KEY));
        let actor = spawn(Squarer::default(), 8);
        b.expose_ask("square", &actor.addr(), num(), text(), Msg::Square);
        let _running = (a.start(), b.start());
        let to_b = a.remote(b.id(), "square", num());
        assert_eq!(to_b.send_confirmed(&1).await, Ok(Confirmation::Undelivered));
        assert_eq!(b.stats().received, 0);
    }

    #[tokio::test]
    async fn the_tag_covers_sender_receiver_and_every_byte_and_the_key_is_never_printed() {
        let net = MemoryNetwork::new();
        let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
        let sender = Authenticated::new(net.endpoint(&ida), &ida, KEY);
        let plain_b = net.endpoint(&idb);
        sender.send(&idb, vec![1, 2, 3]).await.unwrap();
        let (_, signed) = plain_b.receive().await.unwrap().unwrap();
        assert_eq!(signed.len(), 32 + 3);
        // the same frame, signed for another node
        let idc = NodeId::new("c");
        let plain_c = net.endpoint(&idc);
        sender.send(&idc, vec![1, 2, 3]).await.unwrap();
        let (_, signed_for_c) = plain_c.receive().await.unwrap().unwrap();

        // what a receiver with the key accepts: fed by hand through a second network
        let net2 = MemoryNetwork::new();
        let receiver = Authenticated::new(net2.endpoint(&idb), &idb, KEY);
        let inject = |from: &str, bytes: Vec<u8>| {
            let wire = net2.endpoint(&NodeId::new(from));
            let idb = idb.clone();
            async move { wire.send(&idb, bytes).await.unwrap() }
        };
        let mut flipped = signed.clone();
        *flipped.last_mut().unwrap() ^= 1;
        inject("a", flipped).await; // a changed byte
        inject("z", signed.clone()).await; // the right frame under another name
        inject("a", vec![0; 10]).await; // too short to carry a tag
        inject("a", signed_for_c).await; // a real frame, but meant for another node
        inject("a", signed).await; // the real thing
        assert_eq!(
            receiver.receive().await.unwrap(),
            Some((ida, vec![1, 2, 3]))
        );
        assert_eq!(receiver.rejected(), 4);
        let shown = format!("{receiver:?}");
        assert!(shown.contains("rejected") && !shown.contains("0123456789"));
    }
}

#[tokio::test(start_paused = true)]
async fn concurrent_questions_survive_loss_and_duplication_without_repeating_the_handler() {
    let w = world(quick());
    let ask = w.a.remote_ask(w.b.id(), "square", num(), text());
    w.net.drop_next(1);
    w.net.duplicate_next(8);
    let tasks: Vec<_> = (20..68u32)
        .map(|n| {
            let ask = ask.clone();
            tokio::spawn(async move { (n, ask.ask(&n, WAIT).await) })
        })
        .collect();
    for task in tasks {
        let (n, result) = task.await.expect("ask task");
        assert_eq!(result, Ok(format!("{n} squared is {}", n * n)));
    }
    assert_eq!(w.asked.load(Ordering::SeqCst), 48);
    assert!(w.a.stats().resent > 0);
    assert!(w.b.stats().duplicates > 0);
}

#[tokio::test]
async fn waiting_asks_are_bounded_and_cancelled_slots_return() {
    use church_actor::node::NodeLimits;
    use std::{future::Future, task::Poll};
    let network = MemoryNetwork::new();
    let a = NodeId::new("bounded-a");
    let b = NodeId::new("bounded-b");
    let node = Node::new_with_limits(
        a.clone(),
        network.endpoint(&a),
        NodeConfig {
            max_outstanding: 1,
            ..quick()
        },
        NodeLimits {
            max_waiting_asks: 2,
        },
    );
    let ask = node.remote_ask(&b, "square", num(), text());
    let mut first = Box::pin(ask.ask(&1, WAIT));
    let mut second = Box::pin(ask.ask(&2, WAIT));
    std::future::poll_fn(|cx| {
        assert!(first.as_mut().poll(cx).is_pending());
        assert!(second.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    let mut excess = Box::pin(ask.ask(&3, WAIT));
    std::future::poll_fn(|cx| {
        assert_eq!(
            excess.as_mut().poll(cx),
            Poll::Ready(Err(RemoteAskError::TooManyWaiting))
        );
        Poll::Ready(())
    })
    .await;
    drop(excess);
    drop(second); // This question was still waiting for an outstanding-message permit.
    let mut third = Box::pin(ask.ask(&3, WAIT));
    std::future::poll_fn(|cx| {
        assert!(third.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    let mut excess = Box::pin(ask.ask(&4, WAIT));
    std::future::poll_fn(|cx| {
        assert_eq!(
            excess.as_mut().poll(cx),
            Poll::Ready(Err(RemoteAskError::TooManyWaiting))
        );
        Poll::Ready(())
    })
    .await;
}
