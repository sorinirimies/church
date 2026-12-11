//! The hello budget of `Settings::exposed()` on a real socket. A coordinator is open to the network; an attacker who knows the names and the public identities (not
//! the secrets) floods it with hellos in the name of a real worker, while that worker connects and asks. Forged hellos (a wrong tag) cost the coordinator no budget
//! and do not keep the worker out. Valid fresh hellos (what only a holder of the worker's secret can make) are capped, and the coordinator is the same afterwards.

use church_actor::{
    Actor, Channel, Codec, CodecError, Context, FnCodec, Identity, Node, NodeConfig, NodeId,
    PublicIdentity, Reply, SealSettings, Sealed, UdpTransport, spawn,
};
use church_schedule::Schedule;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;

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

struct Echo;

impl Actor for Echo {
    type Message = (u32, Reply<u32>);
    async fn handle(&mut self, (n, reply): Self::Message, _: &Context<Self::Message>) {
        reply.send(n + 1);
    }
}

type SealedUdp = Arc<Sealed<Arc<UdpTransport>>>;

struct Fleet {
    coord: Node<SealedUdp>,
    coord_sealed: SealedUdp,
    coord_addr: SocketAddr,
    worker: Node<SealedUdp>,
    worker_sealed: SealedUdp,
    coord_public: PublicIdentity,
    _keep: Vec<Box<dyn std::any::Any + Send>>,
}

async fn fleet() -> Fleet {
    let (ci, wi) = (Identity::generate(), Identity::generate());
    let (cp, wp) = (ci.public(), wi.public());
    let (cid, wid) = (NodeId::new("coord"), NodeId::new("worker"));
    let cu = Arc::new(
        UdpTransport::bind(cid.clone(), "127.0.0.1:0")
            .await
            .expect("a socket"),
    );
    let wu = Arc::new(
        UdpTransport::bind(wid.clone(), "127.0.0.1:0")
            .await
            .expect("a socket"),
    );
    let coord_addr = cu.local_addr().expect("an address");
    cu.add_peer(wid.clone(), wu.local_addr().expect("an address"));
    wu.add_peer(cid.clone(), coord_addr);
    // the coordinator is exposed: the safe preset. The worker is an ordinary peer.
    let mut channel = Channel::with_settings("coord", ci, SealSettings::exposed());
    assert!(channel.trust("worker", &wp));
    let coord_sealed: SealedUdp = Arc::new(Sealed::with_channel(Arc::clone(&cu), channel));
    let mut worker_channel = Channel::with_settings(
        "worker",
        wi,
        SealSettings {
            silent_rekey_ms: 2_000,
            ..SealSettings::default()
        },
    );
    assert!(worker_channel.trust("coord", &cp));
    let worker_sealed: SealedUdp = Arc::new(Sealed::with_channel(Arc::clone(&wu), worker_channel));
    let config = || NodeConfig {
        resend: Schedule::constant(Duration::from_millis(100)).take(100),
        ..NodeConfig::default()
    };
    let coord = Node::new(cid, Arc::clone(&coord_sealed), config());
    let worker = Node::new(wid, Arc::clone(&worker_sealed), config());
    let echo = spawn(Echo, 16);
    coord.expose_ask("echo", &echo.addr(), number(), number(), |q, r| (q, r));
    let keep: Vec<Box<dyn std::any::Any + Send>> = vec![
        Box::new(coord.start()),
        Box::new(worker.start()),
        Box::new(echo),
    ];
    Fleet {
        coord,
        coord_sealed,
        coord_addr,
        worker,
        worker_sealed,
        coord_public: cp,
        _keep: keep,
    }
}

/// A datagram as `UdpTransport` reads it: the sender's name, then the frame.
fn datagram(name: &str, frame: &[u8]) -> Vec<u8> {
    let mut d = vec![u8::try_from(name.len()).expect("short")];
    d.extend_from_slice(name.as_bytes());
    d.extend_from_slice(frame);
    d
}

/// `n` hellos that look like the worker's to the coordinator, made by someone who is not the worker: right names, wrong secret.
fn forged_hellos(coord_public: &PublicIdentity, n: usize) -> Vec<Vec<u8>> {
    let mut attacker = Channel::new("worker", Identity::generate());
    assert!(attacker.trust("coord", coord_public));
    (0..n).map(|_| attacker.rekey("coord").remove(0)).collect()
}

async fn flood(to: SocketAddr, frames: Vec<Vec<u8>>) {
    let socket = UdpSocket::bind("127.0.0.1:0").await.expect("a socket");
    for (i, f) in frames.iter().enumerate() {
        socket
            .send_to(&datagram("worker", f), to)
            .await
            .expect("sent");
        if i % 20 == 19 {
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

async fn ask(f: &Fleet, n: u32) -> Result<u32, church_actor::RemoteAskError> {
    f.worker
        .remote_ask(&NodeId::new("coord"), "echo", number(), number())
        .ask(&n, Duration::from_secs(15))
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forged_hellos_in_the_workers_name_cost_no_budget_and_do_not_keep_the_worker_out() {
    let f = fleet().await;
    let forged = forged_hellos(&f.coord_public, 500);
    let attack = tokio::spawn(flood(f.coord_addr, forged));
    // while the flood runs, the real worker connects (three hellos) and asks
    assert_eq!(ask(&f, 41).await, Ok(42));
    attack.await.expect("the flood ended");
    assert_eq!(
        f.coord_sealed.hellos_shed(),
        0,
        "a forged hello is refused by its tag, before any budget"
    );
    assert!(
        f.coord_sealed.rejected() >= 100,
        "and refused: {}",
        f.coord_sealed.rejected()
    );
    // and afterwards, as before
    assert_eq!(ask(&f, 1).await, Ok(2));
    assert!(f.coord.stats().denied == 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn valid_fresh_hellos_are_capped_per_second_and_the_coordinator_is_as_before_when_they_stop()
{
    let f = fleet().await;
    // a peer that keeps making new keys (a bug, or a stolen secret): every hello is genuine, fresh and numbered above the last, so each costs key agreement
    let coord = NodeId::new("coord");
    for i in 0..400u32 {
        f.worker_sealed.rekey(&coord).await.expect("sent");
        if i % 20 == 19 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    // hellos beyond 64 a second were refused unread (and a socket buffer may have dropped some more before that)
    let shed = f.coord_sealed.hellos_shed();
    assert!(
        shed >= 100,
        "the budget refused hellos: {shed} of 400 (64 a second get through)"
    );
    // one window later the worker asks. After a storm of its own rekeys it may hold keys the exposed coordinator dropped, and the coordinator does not answer frames
    // under keys it does not know: the worker's node keeps resending into silence, until `silent_rekey_ms` of it makes the transport start new keys by itself.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(ask(&f, 9).await, Ok(10));
}
