//! Many actors and many nodes in one process: nothing is lost, and what a node keeps does not grow with what has passed through it.

use church_actor::{
    Actor, Codec, CodecError, Confirmation, Context, FnCodec, MemoryNetwork, Node, NodeConfig,
    NodeId, Reply, spawn,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

enum Msg {
    Add(u64),
    Total(Reply<u64>),
}

#[derive(Default)]
struct Sum(u64, Arc<AtomicU64>);

impl Actor for Sum {
    type Message = Msg;
    async fn handle(&mut self, m: Msg, _: &Context<Msg>) {
        match m {
            Msg::Add(n) => {
                self.0 += n;
                self.1.fetch_add(n, Ordering::Relaxed);
            }
            Msg::Total(reply) => {
                reply.send(self.0);
            }
        }
    }
}

fn codec() -> impl Codec<Msg> {
    FnCodec::new(
        |m: &Msg| match m {
            Msg::Add(n) => n.to_le_bytes().to_vec(),
            Msg::Total(_) => Vec::new(),
        },
        |b: &[u8]| {
            <[u8; 8]>::try_from(b)
                .map(|b| Msg::Add(u64::from_le_bytes(b)))
                .map_err(|_| CodecError("not 8 bytes".into()))
        },
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ten_thousand_actors_each_handle_their_messages_and_stop() {
    const ACTORS: u64 = 10_000;
    let actors: Vec<_> = (0..ACTORS).map(|_| spawn(Sum::default(), 4)).collect();
    let senders: Vec<_> = actors
        .chunks(1_000)
        .map(|chunk| {
            let addrs: Vec<_> = chunk.iter().map(church_actor::ActorHandle::addr).collect();
            tokio::spawn(async move {
                for round in 1..=3u64 {
                    for a in &addrs {
                        a.send(Msg::Add(round)).await.expect("open");
                    }
                }
            })
        })
        .collect();
    for s in senders {
        s.await.expect("a sender");
    }
    let mut total = 0;
    for a in &actors {
        total += a.addr().ask(Msg::Total).await.expect("a total");
    }
    assert_eq!(total, ACTORS * 6);
    for a in actors {
        a.stop();
        assert_eq!(a.join().await, church_actor::Exit::Stopped);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_thousand_nodes_send_to_a_hub_and_to_each_other_and_nothing_is_lost() {
    const NODES: usize = 2_000;
    const EACH: u64 = 10;
    let net = MemoryNetwork::new();
    let ids: Vec<NodeId> = (0..NODES).map(|i| NodeId::new(&format!("n{i}"))).collect();
    let mut running = Vec::new();
    let mut sums = Vec::new();
    let nodes: Vec<_> = ids
        .iter()
        .map(|id| {
            let node = Node::new(id.clone(), net.endpoint(id), NodeConfig::default());
            let sum = Sum::default();
            sums.push(Arc::clone(&sum.1));
            let actor = spawn(sum, 1024);
            node.expose("sum", &actor.addr(), codec());
            running.push((node.start(), actor));
            node
        })
        .collect();

    // every node sends to the hub (node 0) and to its neighbour
    let tasks: Vec<_> = (1..NODES)
        .map(|i| {
            let to_hub = nodes[i].remote(&ids[0], "sum", codec());
            let to_next = nodes[i].remote(&ids[(i % (NODES - 1)) + 1], "sum", codec());
            tokio::spawn(async move {
                for n in 1..=EACH {
                    assert_eq!(
                        to_hub.send_confirmed(&Msg::Add(n)).await,
                        Ok(Confirmation::Delivered)
                    );
                    to_next.send(&Msg::Add(1)).await.expect("open");
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.expect("a node's sender");
    }
    let per_node = EACH * (EACH + 1) / 2;
    let senders = (NODES - 1) as u64;
    // the confirmed ones are in; the others follow
    for _ in 0..2_000 {
        if sums[1..]
            .iter()
            .map(|s| s.load(Ordering::Relaxed))
            .sum::<u64>()
            == senders * EACH
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(sums[0].load(Ordering::Relaxed), senders * per_node);
    assert_eq!(
        sums[1..]
            .iter()
            .map(|s| s.load(Ordering::Relaxed))
            .sum::<u64>(),
        senders * EACH
    );
    let hub = nodes[0].stats();
    assert_eq!(hub.received, senders * EACH);
    // (a resend on a slow machine may add duplicates; they are not delivered twice, which the sums above show)
    assert_eq!((hub.refused, hub.unrouted), (0, 0));
    // nothing stays in a sender's books once it is acknowledged
    for node in &nodes {
        for _ in 0..1_000 {
            if node.outstanding() == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(node.outstanding(), 0);
    }
}
