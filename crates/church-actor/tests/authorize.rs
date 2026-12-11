//! Who may ask what: `expose_if` and `expose_ask_if` decide per sender and per message, a refusal is acknowledged and counted, and a refused asker is told at once.

use church_actor::{
    Actor, Codec, CodecError, Context, FnCodec, MemoryNetwork, MemoryTransport, Node, NodeConfig,
    NodeId, RemoteAskError, Reply, spawn,
};
use church_schedule::Schedule;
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
    Who(u32, Reply<String>),
    Note(u32),
}

struct Registry {
    asked: Arc<AtomicU32>,
    noted: Arc<AtomicU32>,
}

impl Actor for Registry {
    type Message = Msg;
    async fn handle(&mut self, m: Msg, _: &Context<Msg>) {
        match m {
            Msg::Who(n, reply) => {
                self.asked.fetch_add(1, Ordering::SeqCst);
                reply.send(format!("peer {n}"));
            }
            Msg::Note(_) => {
                self.noted.fetch_add(1, Ordering::SeqCst);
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
    coordinator: Node<MemoryTransport>,
    nodes: Vec<Node<MemoryTransport>>,
    asked: Arc<AtomicU32>,
    noted: Arc<AtomicU32>,
    _keep: Vec<Box<dyn std::any::Any + Send>>,
}

/// A coordinator "coord" whose registry answers "who is peer n" only to the node called "node<n>" (a node may ask about itself, not about the others), and takes
/// notes only from nodes whose note is below 100.
fn world() -> World {
    let net = MemoryNetwork::new();
    let id = NodeId::new("coord");
    let coordinator = Node::new(id.clone(), net.endpoint(&id), quick());
    let asked = Arc::new(AtomicU32::new(0));
    let noted = Arc::new(AtomicU32::new(0));
    let actor = spawn(
        Registry {
            asked: Arc::clone(&asked),
            noted: Arc::clone(&noted),
        },
        64,
    );
    coordinator.expose_ask_if(
        "who",
        &actor.addr(),
        num(),
        text(),
        |from, n| from.as_str() == format!("node{n}"),
        Msg::Who,
    );
    coordinator.expose_if(
        "note",
        &actor.addr(),
        FnCodec::new(
            |_: &Msg| Vec::new(),
            |b: &[u8]| {
                <[u8; 4]>::try_from(b)
                    .map(|b| Msg::Note(u32::from_le_bytes(b)))
                    .map_err(|_| CodecError("not 4 bytes".into()))
            },
        ),
        |_, m| matches!(m, Msg::Note(n) if *n < 100),
    );
    let mut keep: Vec<Box<dyn std::any::Any + Send>> =
        vec![Box::new(coordinator.start()), Box::new(actor)];
    let nodes: Vec<_> = (1..=2)
        .map(|i| {
            let id = NodeId::new(&format!("node{i}"));
            let node = Node::new(id.clone(), net.endpoint(&id), quick());
            keep.push(Box::new(node.start()));
            node
        })
        .collect();
    World {
        coordinator,
        nodes,
        asked,
        noted,
        _keep: keep,
    }
}

const WAIT: Duration = Duration::from_secs(2);

#[tokio::test(start_paused = true)]
async fn a_node_may_ask_about_itself_and_is_refused_at_once_about_the_others() {
    let w = world();
    let ask1 = w.nodes[0].remote_ask(w.coordinator.id(), "who", num(), text());
    assert_eq!(ask1.ask(&1, WAIT).await, Ok("peer 1".to_string()));
    // the refusal comes back as an answer, not as a time-out: far less than WAIT passes
    let before = tokio::time::Instant::now();
    assert_eq!(ask1.ask(&2, WAIT).await, Err(RemoteAskError::Denied));
    assert!(before.elapsed() < Duration::from_millis(500));
    // the other node has the same right over its own name
    let ask2 = w.nodes[1].remote_ask(w.coordinator.id(), "who", num(), text());
    assert_eq!(ask2.ask(&2, WAIT).await, Ok("peer 2".to_string()));
    assert_eq!(ask2.ask(&1, WAIT).await, Err(RemoteAskError::Denied));
    // the actor saw two questions, the refused ones never reached it
    assert_eq!(w.asked.load(Ordering::SeqCst), 2);
    assert_eq!(w.coordinator.stats().denied, 2);
    assert_eq!(
        RemoteAskError::Denied.to_string(),
        "the question was refused"
    );
    // nothing stays in the books
    assert_eq!(w.coordinator.outstanding(), 0);
    assert_eq!(w.nodes[0].outstanding(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_refused_message_is_acknowledged_so_it_is_not_sent_again_and_is_counted() {
    let w = world();
    let note = w.nodes[0].remote(
        w.coordinator.id(),
        "note",
        FnCodec::new(
            |n: &u32| n.to_le_bytes().to_vec(),
            |_: &[u8]| Err::<u32, _>(CodecError("send only".into())),
        ),
    );
    assert!(note.send(&5).await.is_ok());
    assert!(note.send(&500).await.is_ok());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(w.noted.load(Ordering::SeqCst), 1, "only the allowed one");
    let stats = w.coordinator.stats();
    assert_eq!(stats.denied, 1);
    assert_eq!(stats.received, 1);
    // acknowledged: the sender has nothing left to resend, and nothing was sent twice
    assert_eq!(w.nodes[0].outstanding(), 0);
    assert_eq!(w.nodes[0].stats().resent, 0);
}

#[tokio::test(start_paused = true)]
async fn without_an_authorizer_everyone_may_ask_and_nothing_is_denied() {
    let net = MemoryNetwork::new();
    let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
    let a = Node::new(ida.clone(), net.endpoint(&ida), quick());
    let b = Node::new(idb.clone(), net.endpoint(&idb), quick());
    let actor = spawn(
        Registry {
            asked: Arc::default(),
            noted: Arc::default(),
        },
        8,
    );
    b.expose_ask("who", &actor.addr(), num(), text(), Msg::Who);
    let (_ha, _hb) = (a.start(), b.start());
    let ask = a.remote_ask(&idb, "who", num(), text());
    assert_eq!(ask.ask(&9, WAIT).await, Ok("peer 9".to_string()));
    assert_eq!(b.stats().denied, 0);
}
