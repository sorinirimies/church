//! A coordinator on UDP, the way a VPN would run one: sealed (so the name of an asker means something), in segments, with a registry that survives a restart
//! and an authorizer that lets a node ask about itself and no one else.

use church_actor::{
    Actor, Codec, CodecError, Context, DurableMap, FnCodec, Identity, Node, NodeConfig, NodeId,
    RemoteAskError, Reply, Sealed, Segmented, UdpTransport, spawn,
};
use church_schedule::Schedule;
use std::sync::Arc;
use std::time::Duration;

fn text() -> impl Codec<String> {
    FnCodec::new(
        |s: &String| s.as_bytes().to_vec(),
        |b: &[u8]| String::from_utf8(b.to_vec()).map_err(|e| CodecError(e.to_string())),
    )
}

type Stack = Arc<Sealed<Segmented<Arc<UdpTransport>>>>;

struct Registry(Arc<DurableMap<String, String>>);

impl Actor for Registry {
    type Message = (String, Reply<String>);
    async fn handle(&mut self, (who, reply): Self::Message, _: &Context<Self::Message>) {
        reply.send(self.0.get(&who).unwrap_or_else(|| "unknown".into()));
    }
}

fn config() -> NodeConfig {
    NodeConfig {
        resend: Schedule::constant(Duration::from_millis(100)).take(100),
        ..NodeConfig::default()
    }
}

async fn stack(
    name: &str,
    identity: Identity,
) -> (NodeId, Stack, Arc<UdpTransport>, std::net::SocketAddr) {
    let id = NodeId::new(name);
    let udp = Arc::new(
        UdpTransport::bind(id.clone(), "127.0.0.1:0")
            .await
            .expect("a socket"),
    );
    let addr = udp.local_addr().expect("an address");
    let sealed = Arc::new(Sealed::new(
        Segmented::new(Arc::clone(&udp), 1_200),
        &id,
        identity,
    ));
    (id, sealed, udp, addr)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sealed_coordinator_on_udp_answers_a_node_about_itself_and_refuses_it_about_others_even_after_a_restart()
 {
    let dir = std::env::temp_dir().join(format!("church-coord-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("peers.log");

    let (ci, ni) = (Identity::generate(), Identity::generate());
    let (cp, np) = (ci.public(), ni.public());
    let (cid, csealed, cudp, caddr) = stack("coord", ci).await;
    let (nid, nsealed, nudp, naddr) = stack("node1", ni).await;
    assert!(csealed.trust(&nid, &np) && nsealed.trust(&cid, &cp));
    cudp.add_peer(nid.clone(), naddr);
    nudp.add_peer(cid.clone(), caddr);

    // the registry is on disk: a first life writes, the second life (a new map on the same file) is what answers
    let first = DurableMap::<String, String>::open(&file, true).unwrap();
    first.insert("node1".into(), "10.0.0.1".into()).unwrap();
    first.insert("node2".into(), "10.0.0.2".into()).unwrap();
    drop(first);
    let registry = Arc::new(DurableMap::<String, String>::open(&file, true).unwrap());

    let coordinator = Node::new(cid.clone(), Arc::clone(&csealed), config());
    let actor = spawn(Registry(Arc::clone(&registry)), 16);
    coordinator.expose_ask_if(
        "where",
        &actor.addr(),
        text(),
        text(),
        |asker, who| asker.as_str() == who,
        |q, reply| (q, reply),
    );
    let node = Node::new(nid.clone(), Arc::clone(&nsealed), config());
    let (_h1, _h2) = (coordinator.start(), node.start());

    let ask = node.remote_ask(&cid, "where", text(), text());
    let long = Duration::from_secs(20);
    assert_eq!(
        ask.ask(&"node1".to_string(), long).await,
        Ok("10.0.0.1".to_string())
    );
    // node2's address is on the coordinator's disk, and node1 may not read it
    assert_eq!(
        ask.ask(&"node2".to_string(), long).await,
        Err(RemoteAskError::Denied)
    );
    assert_eq!(coordinator.stats().denied, 1);
    assert!(
        csealed.rejected() == 0,
        "nothing sealed was refused on the way"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
