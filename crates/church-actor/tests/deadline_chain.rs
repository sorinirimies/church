//! A deadline across nodes: a question carries the time left, a node with none left does not give it to its actor, and an actor that has to ask another node
//! on the way to answering asks **by the same deadline**, so a chain of three shares one budget instead of each adding a timeout. Time is paused: every number is exact.

use church_actor::{
    Actor, Asker, Codec, CodecError, Context, FnCodec, MemoryNetwork, MemoryTransport, Node,
    NodeConfig, NodeId, RemoteAskError, Reply, spawn,
};
use church_schedule::Schedule;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn id(s: &str) -> NodeId {
    NodeId::new(s)
}

fn number() -> impl Codec<u32> {
    FnCodec::new(
        |n: &u32| n.to_le_bytes().to_vec(),
        |b: &[u8]| {
            <[u8; 4]>::try_from(b)
                .map(u32::from_le_bytes)
                .map_err(|_| CodecError("not 4 bytes".into()))
        },
    )
}

/// The last node: it takes `work` to answer, and notes what it was asked and how much time the question had left.
struct Leaf {
    work: Duration,
    seen: Arc<Mutex<Vec<Option<Duration>>>>,
    asked: Arc<AtomicU32>,
}

impl Actor for Leaf {
    type Message = (u32, Reply<u32>);
    async fn handle(&mut self, (n, reply): Self::Message, _: &Context<Self::Message>) {
        self.asked.fetch_add(1, Ordering::SeqCst);
        self.seen.lock().expect("a list").push(reply.remaining());
        tokio::time::sleep(self.work).await;
        reply.send(n + 1);
    }
}

/// The middle node: it asks the leaf by the deadline it was given, and passes the answer on (or `u32::MAX` when the leaf did not answer).
struct Middle {
    leaf: Asker<MemoryTransport, u32, u32>,
    fixed_timeout: Option<Duration>,
    seen: Arc<Mutex<Vec<Option<Duration>>>>,
}

impl Actor for Middle {
    type Message = (u32, Reply<u32>);
    async fn handle(&mut self, (n, reply): Self::Message, _: &Context<Self::Message>) {
        self.seen.lock().expect("a list").push(reply.remaining());
        let answer = match (self.fixed_timeout, reply.deadline()) {
            // a node that gives each hop a timeout of its own, whatever the asker has left
            (Some(t), _) => self.leaf.ask(&n, t).await,
            (None, Some(deadline)) => self.leaf.ask_by(&n, deadline).await,
            (None, None) => self.leaf.ask(&n, Duration::from_secs(60)).await,
        };
        reply.send(answer.unwrap_or(u32::MAX));
    }
}

struct Chain {
    a: Node<MemoryTransport>,
    to_middle: Asker<MemoryTransport, u32, u32>,
    leaf_seen: Arc<Mutex<Vec<Option<Duration>>>>,
    middle_seen: Arc<Mutex<Vec<Option<Duration>>>>,
    leaf_asked: Arc<AtomicU32>,
    _keep: Vec<Box<dyn std::any::Any + Send>>,
}

fn chain(leaf_work: Duration, middle_fixed_timeout: Option<Duration>) -> Chain {
    let net = MemoryNetwork::new();
    let config = || NodeConfig {
        resend: Schedule::constant(ms(20)).take(500),
        ..NodeConfig::default()
    };
    let nodes: Vec<_> = ["a", "b", "c"]
        .iter()
        .map(|n| Node::new(id(n), net.endpoint(&id(n)), config()))
        .collect();
    let (a, b, c) = (nodes[0].clone(), nodes[1].clone(), nodes[2].clone());
    let (leaf_seen, middle_seen, leaf_asked) = (Arc::default(), Arc::default(), Arc::default());
    let leaf = spawn(
        Leaf {
            work: leaf_work,
            seen: Arc::clone(&leaf_seen),
            asked: Arc::clone(&leaf_asked),
        },
        8,
    );
    c.expose_ask("leaf", &leaf.addr(), number(), number(), |q, r| (q, r));
    let middle = spawn(
        Middle {
            leaf: b.remote_ask(&id("c"), "leaf", number(), number()),
            fixed_timeout: middle_fixed_timeout,
            seen: Arc::clone(&middle_seen),
        },
        8,
    );
    b.expose_ask("middle", &middle.addr(), number(), number(), |q, r| (q, r));
    let keep: Vec<Box<dyn std::any::Any + Send>> = vec![
        Box::new(a.start()),
        Box::new(b.start()),
        Box::new(c.start()),
        Box::new(leaf),
        Box::new(middle),
    ];
    Chain {
        to_middle: a.remote_ask(&id("b"), "middle", number(), number()),
        a,
        leaf_seen,
        middle_seen,
        leaf_asked,
        _keep: keep,
    }
}

#[tokio::test(start_paused = true)]
async fn the_time_left_goes_down_the_chain_and_the_leaf_sees_what_remains_of_one_budget() {
    let ch = chain(ms(50), None);
    let deadline = Instant::now() + ms(1_000);
    assert_eq!(ch.to_middle.ask_by(&1, deadline).await, Ok(2));
    // the question reached each node at once (a memory network), so each saw the whole budget less nothing: both were asked by the same moment
    assert_eq!(*ch.middle_seen.lock().expect("a list"), [Some(ms(1_000))]);
    assert_eq!(*ch.leaf_seen.lock().expect("a list"), [Some(ms(1_000))]);
    assert_eq!(ch.leaf_asked.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn the_budget_is_spent_along_the_way_and_what_the_next_hop_sees_is_what_is_left() {
    // the middle node works 300 ms before it asks (a slow step), the leaf then sees 700
    struct SlowMiddle(
        Asker<MemoryTransport, u32, u32>,
        Arc<Mutex<Vec<Option<Duration>>>>,
    );
    impl Actor for SlowMiddle {
        type Message = (u32, Reply<u32>);
        async fn handle(&mut self, (n, reply): Self::Message, _: &Context<Self::Message>) {
            tokio::time::sleep(ms(300)).await;
            let d = reply.deadline().expect("a deadline");
            self.1.lock().expect("a list").push(reply.remaining());
            reply.send(self.0.ask_by(&n, d).await.unwrap_or(u32::MAX));
        }
    }
    let net = MemoryNetwork::new();
    let config = || NodeConfig {
        resend: Schedule::constant(ms(20)).take(500),
        ..NodeConfig::default()
    };
    let (a, b, c) = (
        Node::new(id("a"), net.endpoint(&id("a")), config()),
        Node::new(id("b"), net.endpoint(&id("b")), config()),
        Node::new(id("c"), net.endpoint(&id("c")), config()),
    );
    let (seen, mid_seen) = (Arc::default(), Arc::default());
    let leaf = spawn(
        Leaf {
            work: ms(10),
            seen: Arc::clone(&seen),
            asked: Arc::default(),
        },
        8,
    );
    c.expose_ask("leaf", &leaf.addr(), number(), number(), |q, r| (q, r));
    let middle = spawn(
        SlowMiddle(
            b.remote_ask(&id("c"), "leaf", number(), number()),
            Arc::clone(&mid_seen),
        ),
        8,
    );
    b.expose_ask("middle", &middle.addr(), number(), number(), |q, r| (q, r));
    let _running = (a.start(), b.start(), c.start());
    let ask = a.remote_ask(&id("b"), "middle", number(), number());
    assert_eq!(ask.ask_by(&1, Instant::now() + ms(1_000)).await, Ok(2));
    assert_eq!(
        *mid_seen.lock().expect("a list"),
        [Some(ms(700))],
        "300 ms were spent in the middle node"
    );
    assert_eq!(
        *seen.lock().expect("a list"),
        [Some(ms(700))],
        "and the leaf sees the same 700: asked by the same deadline"
    );
    drop((leaf, middle));
}

#[tokio::test(start_paused = true)]
async fn with_a_deadline_the_whole_chain_ends_at_it_and_with_a_timeout_per_hop_it_takes_longer() {
    // the leaf takes 400 ms; the asker allows 300 ms in all
    let by = chain(ms(400), None);
    let t0 = Instant::now();
    let r = by.to_middle.ask_by(&1, t0 + ms(300)).await;
    // the middle's ask_by gives up at the deadline and passes the failure on as MAX; a's own ask also ends at the deadline
    assert!(
        matches!(
            r,
            Err(RemoteAskError::TimedOut | RemoteAskError::NoReply) | Ok(u32::MAX)
        ),
        "{r:?}"
    );
    assert!(
        t0.elapsed() <= ms(300),
        "the chain ended at the deadline: {:?}",
        t0.elapsed()
    );
    // the same with a fixed timeout of a minute per hop: the leaf's answer is waited for, 400 ms
    let per_hop = chain(ms(400), Some(Duration::from_secs(60)));
    let t1 = Instant::now();
    let r = per_hop.to_middle.ask(&1, Duration::from_secs(60)).await;
    assert_eq!(r, Ok(2));
    assert_eq!(
        t1.elapsed(),
        ms(400),
        "a node that does not pass the budget on works for as long as its own timeout allows"
    );
}

#[tokio::test(start_paused = true)]
async fn a_question_that_reaches_a_node_with_no_time_left_is_not_given_to_its_actor() {
    let ch = chain(ms(1), None);
    // a deadline that has passed: no message is sent at all
    let t = Instant::now();
    tokio::time::sleep(ms(10)).await;
    assert_eq!(
        ch.to_middle.ask_by(&1, t).await,
        Err(RemoteAskError::Expired)
    );
    assert_eq!(ch.middle_seen.lock().expect("a list").len(), 0);
    // a question with 0 ms left on the wire (as one that spent its budget in transit is) is refused by the node, which says so at once
    let raw = ch.a.remote_ask(
        &id("b"),
        "middle\u{0}by",
        FnCodec::new(
            |q: &u32| [&0u32.to_le_bytes()[..], &q.to_le_bytes()].concat(),
            |_: &[u8]| Ok(0u32),
        ),
        number(),
    );
    let before = Instant::now();
    assert_eq!(raw.ask(&1, ms(500)).await, Err(RemoteAskError::Expired));
    assert!(
        before.elapsed() < ms(100),
        "answered at once, not after the 500 ms wait: {:?}",
        before.elapsed()
    );
    assert_eq!(
        ch.middle_seen.lock().expect("a list").len(),
        0,
        "the actor never saw it"
    );
    assert_eq!(ch.a.stats().denied + ch.a.stats().undecodable, 0);
    assert_eq!(
        RemoteAskError::Expired.to_string(),
        "the question arrived with no time left"
    );
}

#[tokio::test(start_paused = true)]
async fn a_node_that_does_not_know_the_deadline_route_is_not_acknowledging_and_the_asker_gives_up_at_the_deadline()
 {
    // an "old" node: it exposes the actor with the plain route only (registered by `expose`, which is all a node of the earlier version had)
    let net = MemoryNetwork::new();
    let config = || NodeConfig {
        resend: Schedule::constant(ms(20)).take(500),
        ..NodeConfig::default()
    };
    let (a, old) = (
        Node::new(id("a"), net.endpoint(&id("a")), config()),
        Node::new(id("old"), net.endpoint(&id("old")), config()),
    );
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<u32>();
    struct Echo(tokio::sync::mpsc::UnboundedSender<u32>);
    impl Actor for Echo {
        type Message = u32;
        async fn handle(&mut self, n: u32, _: &Context<u32>) {
            let _ = self.0.send(n);
        }
    }
    let actor = spawn(Echo(tx), 4);
    old.expose("middle", &actor.addr(), number());
    let _running = (a.start(), old.start());
    let ask = a.remote_ask(&id("old"), "middle", number(), number());
    let t0 = Instant::now();
    assert_eq!(
        ask.ask_by(&1, t0 + ms(300)).await,
        Err(RemoteAskError::TimedOut)
    );
    assert_eq!(t0.elapsed(), ms(300));
    assert!(rx.try_recv().is_err(), "nothing was misread by the actor");
}
