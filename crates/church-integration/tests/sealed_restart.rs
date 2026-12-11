//! A sealed link where one side forgets its keys (it restarted and kept only its identity), over real UDP. The side that restarted is an exposed peer: it does not
//! answer frames under keys it does not know. It also has nothing of its own to say (a plain one-way notification, no answer to send back: an answer would make its
//! own transport start a handshake, which is the other way out of the silence), so from the other side there is only silence, which looks like a slow network. With `silent_rekey_ms` the sending side
//! starts new keys by itself, and the message that was waiting is delivered. Without it, nothing ever recovers (the same test with the setting off shows it).

use church_actor::{
    Actor, Channel, Codec, CodecError, Confirmation, Context, FnCodec, Identity, Node, NodeConfig,
    NodeId, SealSettings, Sealed, UdpTransport, spawn,
};
use church_schedule::Schedule;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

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

/// Counts what it is sent. It answers nothing, so its node has no frame of its own to seal.
struct Sink(Arc<AtomicU32>);

impl Actor for Sink {
    type Message = u32;
    async fn handle(&mut self, n: u32, _: &Context<u32>) {
        self.0.fetch_add(n, Ordering::SeqCst);
    }
}

type SealedUdp = Arc<Sealed<Arc<UdpTransport>>>;

struct Link {
    client: Node<SealedUdp>,
    server_sealed: SealedUdp,
    total: Arc<AtomicU32>,
    _keep: Vec<Box<dyn std::any::Any + Send>>,
}

async fn link(silent_rekey_ms: u64) -> Link {
    let (ci, si) = (Identity::generate(), Identity::generate());
    let (cp, sp) = (ci.public(), si.public());
    let (cid, sid) = (NodeId::new("client"), NodeId::new("server"));
    let cu = Arc::new(
        UdpTransport::bind(cid.clone(), "127.0.0.1:0")
            .await
            .expect("a socket"),
    );
    let su = Arc::new(
        UdpTransport::bind(sid.clone(), "127.0.0.1:0")
            .await
            .expect("a socket"),
    );
    cu.add_peer(sid.clone(), su.local_addr().expect("an address"));
    su.add_peer(cid.clone(), cu.local_addr().expect("an address"));
    let mut cc = Channel::with_settings(
        "client",
        ci,
        SealSettings {
            silent_rekey_ms,
            ..SealSettings::default()
        },
    );
    assert!(cc.trust("server", &sp));
    let client_sealed: SealedUdp = Arc::new(Sealed::with_channel(cu, cc));
    let mut sc = Channel::with_settings("server", si, SealSettings::exposed());
    assert!(sc.trust("client", &cp));
    let server_sealed: SealedUdp = Arc::new(Sealed::with_channel(Arc::clone(&su), sc));
    let config = || NodeConfig {
        resend: Schedule::constant(Duration::from_millis(100)).take(400),
        ..NodeConfig::default()
    };
    let client = Node::new(cid, client_sealed, config());
    let server = Node::new(sid, Arc::clone(&server_sealed), config());
    let total = Arc::new(AtomicU32::new(0));
    let sink = spawn(Sink(Arc::clone(&total)), 8);
    server.expose("sink", &sink.addr(), number());
    let keep: Vec<Box<dyn std::any::Any + Send>> = vec![
        Box::new(client.start()),
        Box::new(server.start()),
        Box::new(sink),
    ];
    Link {
        client,
        server_sealed,
        total,
        _keep: keep,
    }
}

/// Send `n` to the sink and wait until it is acknowledged or `within` has passed: whether it was.
async fn notify(l: &Link, n: u32, within: Duration) -> bool {
    let remote = l.client.remote(&NodeId::new("server"), "sink", number());
    matches!(
        tokio::time::timeout(within, remote.send_confirmed(&n)).await,
        Ok(Ok(Confirmation::Delivered))
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_forgot_its_keys_is_reached_again_when_the_client_rekeys_by_itself() {
    let l = link(1_000).await;
    assert!(
        notify(&l, 1, Duration::from_secs(10)).await,
        "the link works"
    );
    // the server restarts: every key gone
    assert!(l.server_sealed.expire_keys(&NodeId::new("client")));
    // the next message goes into silence; after a second of it the client starts new keys, and the resend that is still going gets through
    let started = std::time::Instant::now();
    assert!(
        notify(&l, 10, Duration::from_secs(20)).await,
        "delivered after the automatic rekey"
    );
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(900) && took < Duration::from_secs(8),
        "recovered by the silence limit, not at once and not never: {took:?}"
    );
    assert!(
        notify(&l, 100, Duration::from_secs(5)).await,
        "and the link keeps working"
    );
    assert_eq!(
        l.total.load(Ordering::SeqCst),
        111,
        "each message arrived once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_the_setting_the_same_silence_is_for_ever() {
    let l = link(0).await;
    assert!(notify(&l, 1, Duration::from_secs(10)).await);
    assert!(l.server_sealed.expire_keys(&NodeId::new("client")));
    assert!(
        !notify(&l, 10, Duration::from_secs(4)).await,
        "no automatic rekey: the exposed server stays silent and nothing is delivered"
    );
    assert_eq!(l.total.load(Ordering::SeqCst), 1);
}
