//! `Sealed`: every node its own identity, frames encrypted and authenticated per pair, keys from X25519 and ML-KEM-768 together.
#![cfg(feature = "secure")]

use church_actor::{
    Actor, Codec, CodecError, Confirmation, Context, FnCodec, Identity, MemoryNetwork,
    MemoryTransport, Node, NodeConfig, NodeId, PublicIdentity, Sealed, Transport, spawn,
};
use church_schedule::Schedule;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

fn text() -> impl Codec<String> {
    FnCodec::new(
        |s: &String| s.as_bytes().to_vec(),
        |b: &[u8]| String::from_utf8(b.to_vec()).map_err(|e| CodecError(e.to_string())),
    )
}

struct Sink(mpsc::UnboundedSender<String>);

impl Actor for Sink {
    type Message = String;
    async fn handle(&mut self, m: String, _: &Context<String>) {
        let _ = self.0.send(m);
    }
}

/// Everything a transport sent, as it went onto the network.
type Wire = Arc<Mutex<Vec<(NodeId, Vec<u8>)>>>;

/// A transport that keeps a copy of what is sent through it.
struct Tap {
    inner: MemoryTransport,
    wire: Wire,
}

impl Transport for Tap {
    type Error = <MemoryTransport as Transport>::Error;
    async fn send(&self, to: &NodeId, frame: Vec<u8>) -> Result<(), Self::Error> {
        self.wire
            .lock()
            .expect("the tap")
            .push((to.clone(), frame.clone()));
        self.inner.send(to, frame).await
    }
    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, Self::Error> {
        self.inner.receive().await
    }
}

fn quick() -> NodeConfig {
    NodeConfig {
        resend: Schedule::constant(Duration::from_millis(20)).take(15),
        ..NodeConfig::default()
    }
}

type SealedNode = (Node<Arc<Sealed<Tap>>>, Arc<Sealed<Tap>>);

/// A node called `name` with `identity`, trusting `peers`.
fn node(
    net: &MemoryNetwork,
    wire: &Wire,
    name: &str,
    identity: Identity,
    peers: &[(&str, PublicIdentity)],
) -> SealedNode {
    let id = NodeId::new(name);
    let tap = Tap {
        inner: net.endpoint(&id),
        wire: Arc::clone(wire),
    };
    let sealed = Arc::new(Sealed::new(tap, &id, identity));
    for (peer, public) in peers {
        assert!(sealed.trust(&NodeId::new(peer), public));
    }
    (Node::new(id, Arc::clone(&sealed), quick()), sealed)
}

/// A receiving node "b" with an actor, and what the actor gets.
fn receiver(
    net: &MemoryNetwork,
    wire: &Wire,
    identity: Identity,
    peers: &[(&str, PublicIdentity)],
) -> (
    SealedNode,
    mpsc::UnboundedReceiver<String>,
    impl Sized + use<>,
) {
    let (tx, out) = mpsc::unbounded_channel();
    let b = node(net, wire, "b", identity, peers);
    let actor = spawn(Sink(tx), 64);
    b.0.expose("sink", &actor.addr(), text());
    let running = b.0.start();
    (b, out, (actor, running))
}

fn idb() -> NodeId {
    NodeId::new("b")
}

#[tokio::test(start_paused = true)]
async fn two_nodes_that_trust_each_other_talk_and_the_wire_shows_nothing() {
    let (net, wire) = (MemoryNetwork::new(), Wire::default());
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let (_b, mut out, _keep) = receiver(&net, &wire, ib, &[("a", pa)]);
    let (a, sealed_a) = node(&net, &wire, "a", ia, &[("b", pb)]);
    let _running = a.start();
    let to_b = a.remote(&idb(), "sink", text());
    for n in 0..20 {
        let secret = format!("the launch code is {n:04}");
        assert_eq!(
            to_b.send_confirmed(&secret).await,
            Ok(Confirmation::Delivered)
        );
        assert_eq!(out.recv().await, Some(secret));
    }
    let sent = wire.lock().unwrap().clone();
    assert!(sent.len() >= 40);
    for (_, frame) in &sent {
        let shown = String::from_utf8_lossy(frame);
        assert!(!shown.contains("launch") && !shown.contains("sink"));
    }
    // three hellos (the offer, the answer with an offer, the answer), then 49 bytes on top of each frame
    let hellos = sent.iter().filter(|(_, f)| f[0] == 1).count();
    assert_eq!(hellos, 3);
    // the first frame went before there was a key, and was sent again
    assert_eq!((sealed_a.not_sent(), sealed_a.rejected()), (1, 0));
    assert!(format!("{sealed_a:?}").contains("PublicIdentity("));
}

/// Whether a node "a" with `identity` gets a message through to a "b" that trusts `trusted` as "a".
async fn heard(
    identity: Identity,
    trusted: PublicIdentity,
) -> (Result<Confirmation, church_actor::RemoteError>, u64) {
    let (net, wire) = (MemoryNetwork::new(), Wire::default());
    let ib = Identity::generate();
    let pb = ib.public();
    let ((_b, sealed_b), _out, _keep) = receiver(&net, &wire, ib, &[("a", trusted)]);
    let (a, _) = node(&net, &wire, "a", identity, &[("b", pb)]);
    let _running = a.start();
    let sent = a
        .remote(&idb(), "sink", text())
        .send_confirmed(&"hi".to_string())
        .await;
    (sent, sealed_b.rejected())
}

#[tokio::test(start_paused = true)]
async fn speaking_as_a_node_needs_both_of_its_secrets_the_classical_and_the_post_quantum_one() {
    let seed = Identity::generate().secret_bytes();
    let real = || Identity::from_secret_bytes(&seed);
    assert_eq!(
        heard(real(), real().public()).await.0,
        Ok(Confirmation::Delivered)
    );

    // someone with the node's X25519 secret (say, a quantum computer worked it out from the public key) but not its ML-KEM secret
    let mut only_classical = seed;
    only_classical[40] ^= 1;
    let (sent, _) = heard(
        Identity::from_secret_bytes(&only_classical),
        real().public(),
    )
    .await;
    // A hello can be accepted with the classical secret. Without a valid confirmation, no application data follows.
    assert_eq!(sent, Ok(Confirmation::Undelivered));

    // someone with its ML-KEM secret (say, ML-KEM turned out to be flawed) but not its X25519 secret
    let mut only_post_quantum = seed;
    only_post_quantum[3] ^= 1;
    let (sent, rejected) = heard(
        Identity::from_secret_bytes(&only_post_quantum),
        real().public(),
    )
    .await;
    assert_eq!(sent, Ok(Confirmation::Undelivered));
    assert!(rejected > 0);

    // and a stranger
    let (sent, _) = heard(Identity::generate(), real().public()).await;
    assert_eq!(sent, Ok(Confirmation::Undelivered));
}

#[tokio::test(start_paused = true)]
async fn a_node_speaks_only_in_its_own_name_and_only_to_those_who_trust_it() {
    let (net, wire) = (MemoryNetwork::new(), Wire::default());
    let (ia, ib, ic) = (
        Identity::generate(),
        Identity::generate(),
        Identity::generate(),
    );
    let (pa, pb, pc) = (ia.public(), ib.public(), ic.public());
    // b trusts a and c, each under its own name
    let ((_b, sealed_b), mut out, _keep) =
        receiver(&net, &wire, ib, &[("a", pa), ("c", pc.clone())]);
    // c, a real member of the fleet, claims to be "a"
    let (impostor, _) = node(&net, &wire, "a", ic, &[("b", pb.clone())]);
    let _running = impostor.start();
    let to_b = impostor.remote(&idb(), "sink", text());
    assert_eq!(
        to_b.send_confirmed(&"I am a".to_string()).await,
        Ok(Confirmation::Undelivered)
    );
    assert!(out.try_recv().is_err());
    assert!(sealed_b.rejected() > 0);

    // a node b does not know at all is not sent to, and not heard
    assert!(sealed_b.distrust(&NodeId::new("c")));
    assert!(!sealed_b.distrust(&NodeId::new("c")));
    // its own name, or an identity that is not one, is not trusted
    assert!(!sealed_b.trust(&idb(), &pb));
    assert_eq!(PublicIdentity::from_bytes(&[0; 100]), None);
    let zero_point =
        PublicIdentity::from_bytes(&[vec![0; 32], pc.to_bytes()[32..].to_vec()].concat())
            .expect("the right length");
    assert!(
        !sealed_b.trust(&NodeId::new("z"), &zero_point),
        "a key of low order"
    );
}

#[tokio::test(start_paused = true)]
async fn a_forged_hello_in_a_nodes_name_does_not_cut_the_real_node_off() {
    let (net, wire) = (MemoryNetwork::new(), Wire::default());
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let (_b, mut out, _keep) = receiver(&net, &wire, ib, &[("a", pa)]);
    let (a, _) = node(&net, &wire, "a", ia, &[("b", pb)]);
    let _running = a.start();
    let to_b = a.remote(&idb(), "sink", text());
    assert_eq!(
        to_b.send_confirmed(&"before".to_string()).await,
        Ok(Confirmation::Delivered)
    );

    // five hellos "from a" with made-up contents, and some junk, straight onto the network
    for i in 0..5u8 {
        let forged = [vec![1u8], vec![i; 1088 + 32 + 1184 + 17 + 40]].concat();
        net.inject(&NodeId::new("a"), &idb(), forged);
        net.inject(&NodeId::new("a"), &idb(), vec![2, i, i, i]);
        net.inject(&NodeId::new("a"), &idb(), Vec::new());
    }
    tokio::time::sleep(Duration::from_millis(5)).await;
    for n in 0..5 {
        let m = format!("after {n}");
        assert_eq!(to_b.send_confirmed(&m).await, Ok(Confirmation::Delivered));
    }
    let mut got = Vec::new();
    while let Ok(m) = out.try_recv() {
        got.push(m);
    }
    assert_eq!(got.len(), 6, "the real node was heard throughout");
}

#[tokio::test(start_paused = true)]
async fn after_a_restart_the_pair_agrees_on_a_new_key_and_what_was_recorded_before_is_worthless() {
    let (net, wire) = (MemoryNetwork::new(), Wire::default());
    let (seed_a, seed_b) = (
        Identity::generate().secret_bytes(),
        Identity::generate().secret_bytes(),
    );
    let (pa, pb) = (
        Identity::from_secret_bytes(&seed_a).public(),
        Identity::from_secret_bytes(&seed_b).public(),
    );
    let (a, _) = node(
        &net,
        &wire,
        "a",
        Identity::from_secret_bytes(&seed_a),
        &[("b", pb)],
    );
    let _running = a.start();
    let to_b = a.remote(&idb(), "sink", text());

    let first_life = receiver(
        &net,
        &wire,
        Identity::from_secret_bytes(&seed_b),
        &[("a", pa.clone())],
    );
    let (_, mut out, keep) = first_life;
    assert_eq!(
        to_b.send_confirmed(&"to the first life".to_string()).await,
        Ok(Confirmation::Delivered)
    );
    assert_eq!(out.recv().await.as_deref(), Some("to the first life"));
    // everything a sent to b so far, as an eavesdropper has it
    let recorded: Vec<Vec<u8>> = wire
        .lock()
        .unwrap()
        .iter()
        .filter(|(to, _)| *to == idb())
        .map(|(_, f)| f.clone())
        .collect();
    drop(keep);

    // b restarts: the same identity, nothing remembered
    let ((_b, sealed_b), mut out, _keep) = receiver(
        &net,
        &wire,
        Identity::from_secret_bytes(&seed_b),
        &[("a", pa)],
    );
    // the eavesdropper plays the recording to the new life, hello and all
    for frame in &recorded {
        net.inject(&NodeId::new("a"), &idb(), frame.clone());
    }
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(
        out.try_recv().is_err(),
        "an old frame was taken for a new one"
    );
    assert!(sealed_b.rejected() > 0);

    // the real node gets through again, without being told anything: one resend later there is a new key
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        to_b.send_confirmed(&"to the second life".to_string()).await,
        Ok(Confirmation::Delivered)
    );
    assert_eq!(out.recv().await.as_deref(), Some("to the second life"));
}

#[tokio::test(start_paused = true)]
async fn a_node_that_restarts_is_reached_again_with_nobody_doing_anything() {
    let (net, wire) = (MemoryNetwork::new(), Wire::default());
    let (ia, seed_b) = (Identity::generate(), Identity::generate().secret_bytes());
    let (pa, pb) = (ia.public(), Identity::from_secret_bytes(&seed_b).public());
    let (a, _) = node(&net, &wire, "a", ia, &[("b", pb)]);
    let _running = a.start();
    let to_b = a.remote(&idb(), "sink", text());
    for life in 0..3 {
        let (_b, mut out, _keep) = receiver(
            &net,
            &wire,
            Identity::from_secret_bytes(&seed_b),
            &[("a", pa.clone())],
        );
        let m = format!("to life {life}");
        assert_eq!(to_b.send_confirmed(&m).await, Ok(Confirmation::Delivered));
        assert_eq!(out.recv().await, Some(m));
        // long enough that the next life's first unreadable frame is answered with a hello again
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[tokio::test]
async fn a_changed_byte_is_refused_and_an_identity_survives_being_stored() {
    let (net, wire) = (MemoryNetwork::new(), Wire::default());
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let endpoint = |name: &str, identity, peer: (&str, &PublicIdentity)| {
        let id = NodeId::new(name);
        let sealed = Sealed::new(
            Tap {
                inner: net.endpoint(&id),
                wire: Arc::clone(&wire),
            },
            &id,
            identity,
        );
        assert!(sealed.trust(&NodeId::new(peer.0), peer.1));
        sealed
    };
    let (a, b) = (endpoint("a", ia, ("b", &pb)), endpoint("b", ib, ("a", &pa)));
    // to a node not trusted: not sent at all
    a.send(&NodeId::new("nobody"), vec![1]).await.unwrap();
    assert_eq!((a.not_sent(), wire.lock().unwrap().len()), (1, 0));

    // a says hello; b answers; then frames flow. Each side is driven by hand here
    a.send(&idb(), b"dropped: no key yet".to_vec())
        .await
        .unwrap();
    let b = Arc::new(b);
    let b_receiving = {
        let b = Arc::clone(&b);
        tokio::spawn(async move { b.receive().await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await; // b takes the hello and answers
    let a = Arc::new(a);
    let a_receiving = {
        let a = Arc::clone(&a);
        tokio::spawn(async move { a.receive().await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    a.send(&idb(), b"hello b".to_vec()).await.unwrap();
    assert_eq!(
        b_receiving.await.unwrap().unwrap(),
        Some((NodeId::new("a"), b"hello b".to_vec()))
    );
    a_receiving.abort();

    // the same frame with one byte changed, anywhere: refused
    let sealed = wire.lock().unwrap().last().unwrap().1.clone();
    assert_eq!(sealed.len(), b"hello b".len() + 49);
    let before = b.rejected();
    for at in [1, 10, 20, 40, sealed.len() - 1] {
        let mut changed = sealed.clone();
        changed[at] ^= 1;
        net.inject(&NodeId::new("a"), &idb(), changed);
    }
    // and the frame itself, a second time: a repeat is refused here already
    net.inject(&NodeId::new("a"), &idb(), sealed);
    a.send(&idb(), b"next".to_vec()).await.unwrap();
    assert_eq!(
        b.receive().await.unwrap(),
        Some((NodeId::new("a"), b"next".to_vec()))
    );
    assert_eq!(b.rejected() - before, 6);

    // an identity is its 96 bytes; the public half is 1 216 and has a fingerprint; neither prints a secret
    let id = Identity::generate();
    let again = Identity::from_secret_bytes(&id.secret_bytes());
    assert_eq!(id.public(), again.public());
    let public = PublicIdentity::from_bytes(&id.public().to_bytes()).unwrap();
    assert_eq!(public.to_bytes().len(), 1216);
    assert_eq!(public.fingerprint(), id.public().fingerprint());
    assert_ne!(public, Identity::generate().public());
    let shown = format!("{id:?} {public:?}");
    assert!(shown.contains("PublicIdentity(") && shown.len() < 120);
}

#[tokio::test(start_paused = true)]
async fn nodes_can_change_keys_while_talking_and_use_a_pre_shared_key() {
    use church_actor::{Channel, SealSettings};
    let net = MemoryNetwork::new();
    let wire = Wire::default();
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let psk = [9u8; 32];
    // b on its own channel: no hellos in answer to unreadable frames (as on UDP), and a pre-shared key
    let quiet = SealSettings {
        answer_unknown_keys: false,
        ..SealSettings::default()
    };
    let ida = NodeId::new("a");
    let sealed_b = Arc::new(Sealed::with_channel(
        Tap {
            inner: net.endpoint(&idb()),
            wire: Arc::clone(&wire),
        },
        Channel::with_settings("b", ib, quiet),
    ));
    assert!(sealed_b.trust_with_psk(&ida, &pa, psk));
    let b = Node::new(idb(), Arc::clone(&sealed_b), quick());
    let (tx, mut out) = mpsc::unbounded_channel();
    let actor = spawn(Sink(tx), 64);
    b.expose("sink", &actor.addr(), text());
    let _b_running = b.start();

    let sealed_a = Arc::new(Sealed::new(
        Tap {
            inner: net.endpoint(&ida),
            wire: Arc::clone(&wire),
        },
        &ida,
        ia,
    ));
    assert!(sealed_a.trust_with_psk(&idb(), &pb, psk));
    let a = Node::new(ida.clone(), Arc::clone(&sealed_a), quick());
    let _a_running = a.start();
    let to_b = a.remote(&idb(), "sink", text());

    assert_eq!(
        to_b.send_confirmed(&"one".to_string()).await,
        Ok(Confirmation::Delivered)
    );
    tokio::time::sleep(Duration::from_secs(60)).await;
    let age = sealed_a.key_age(&idb()).expect("keys");
    assert!(age >= Duration::from_secs(60), "{age:?}");

    // new keys, while messages keep flowing
    sealed_a.rekey(&idb()).await.expect("sent");
    for n in 0..5 {
        let m = format!("during {n}");
        assert_eq!(to_b.send_confirmed(&m).await, Ok(Confirmation::Delivered));
    }
    let mut got = Vec::new();
    while let Ok(m) = out.try_recv() {
        got.push(m);
    }
    assert_eq!(got.len(), 6, "each once: {got:?}");
    assert!(
        sealed_a.key_age(&idb()).expect("keys") < Duration::from_secs(60),
        "the new keys are in use"
    );
    assert_eq!(sealed_a.key_age(&NodeId::new("nobody")), None);
    let seen = sealed_b
        .hellos_seen_from(&ida)
        .expect("hellos taken from a");
    assert!(
        sealed_b.remember_hellos_from(&ida, seen)
            && !sealed_b.remember_hellos_from(&NodeId::new("nobody"), 1)
    );
}

#[tokio::test(start_paused = true)]
async fn the_accessors_of_a_sealed_transport_say_what_the_channel_under_it_holds() {
    let (net, wire) = (MemoryNetwork::new(), Wire::default());
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let (b, mut out, _keep) = receiver(&net, &wire, ib, &[("a", pa)]);
    let (a, sealed_a) = node(&net, &wire, "a", ia, &[("b", pb)]);
    let _running = a.start();
    let sealed_b = Arc::clone(&b.1);
    let (ida, idb) = (NodeId::new("a"), idb());

    // nothing yet: no keys, no hello taken, nothing dropped or shed
    assert_eq!(sealed_a.key_age(&idb), None);
    assert_eq!(sealed_b.hellos_seen_from(&ida), None);
    assert_eq!(
        (
            sealed_a.rejected(),
            sealed_a.hellos_shed(),
            sealed_a.not_sent()
        ),
        (0, 0, 0)
    );

    // a message makes the handshake: b takes a's hellos, both have keys, and a's first frame was not sealed
    let to_b = a.remote(&idb, "sink", text());
    assert_eq!(
        to_b.send_confirmed(&"hello".to_string()).await,
        Ok(Confirmation::Delivered)
    );
    assert_eq!(out.recv().await, Some("hello".to_string()));
    let seen = sealed_b
        .hellos_seen_from(&ida)
        .expect("b has taken a hello of a");
    assert!(seen > 0);
    assert_eq!(
        sealed_a.not_sent(),
        1,
        "exactly the first frame, which went before there was a key"
    );
    assert!(sealed_a.key_age(&idb).is_some() && sealed_b.key_age(&ida).is_some());
    tokio::time::sleep(Duration::from_millis(3_000)).await;
    assert!(
        sealed_a.key_age(&idb).expect("keys") >= Duration::from_millis(3_000),
        "the age counts from when the keys were made"
    );

    // remembering hello numbers: a peer that is trusted takes it, one that is not does not; and it is what hellos_seen_from then says
    assert!(sealed_b.remember_hellos_from(&ida, seen + 1_000));
    assert_eq!(sealed_b.hellos_seen_from(&ida), Some(seen + 1_000));
    assert!(!sealed_b.remember_hellos_from(&NodeId::new("nobody"), 5));
    assert_eq!(sealed_b.hellos_seen_from(&NodeId::new("nobody")), None);

    // dropping the keys: the age is gone, and a stranger is refused
    assert!(sealed_a.expire_keys(&idb));
    assert_eq!(sealed_a.key_age(&idb), None);
    assert!(
        !sealed_a.expire_keys(&NodeId::new("nobody")),
        "only a node that is trusted has keys to drop"
    );
    assert!(sealed_a.distrust(&idb));
    assert!(!sealed_a.distrust(&idb), "already not trusted");
    assert!(
        !sealed_a.trust(&NodeId::new("a"), &Identity::generate().public()),
        "not oneself"
    );
}

#[tokio::test(start_paused = true)]
async fn the_hello_budget_of_a_channel_is_visible_through_the_sealed_transport() {
    let (net, wire) = (MemoryNetwork::new(), Wire::default());
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    // b has a budget of two hellos a second; a makes many
    let idb_node = NodeId::new("b");
    let tap = Tap {
        inner: net.endpoint(&idb_node),
        wire: Arc::clone(&wire),
    };
    let mut channel = church_actor::Channel::with_settings(
        "b",
        ib,
        church_actor::SealSettings {
            max_hellos_per_window: 2,
            hello_window_ms: 1_000,
            ..church_actor::SealSettings::default()
        },
    );
    assert!(channel.trust("a", &pa));
    let sealed_b = Arc::new(Sealed::with_channel(tap, channel));
    let (a, sealed_a) = node(&net, &wire, "a", ia, &[("b", pb)]);
    let ida = NodeId::new("a");
    let _ = a;
    assert_eq!(sealed_b.hellos_shed(), 0);
    for _ in 0..5 {
        sealed_a.rekey(&idb_node).await.expect("sent");
    }
    // drain what reached b through its transport: the budget lets two hellos in and sheds the rest
    for _ in 0..5 {
        let got = tokio::time::timeout(Duration::from_millis(50), sealed_b.receive()).await;
        assert!(got.is_err() || matches!(got, Ok(Ok(None | Some(_)))));
    }
    assert_eq!(
        sealed_b.hellos_shed(),
        3,
        "five fresh hellos, a budget of two"
    );
    assert_eq!(sealed_b.rejected(), 3, "the shed ones are also refused");
    let _ = ida;
}

/// A store in memory that can be told to fail.
#[derive(Default)]
struct MemStore {
    bytes: Mutex<Option<Vec<u8>>>,
    fail_load: std::sync::atomic::AtomicBool,
    fail_save: std::sync::atomic::AtomicBool,
    saves: std::sync::atomic::AtomicU32,
}

impl church_actor::StateStore for MemStore {
    fn load(&self) -> Result<Option<Vec<u8>>, String> {
        if self.fail_load.load(std::sync::atomic::Ordering::SeqCst) {
            return Err("unreadable".into());
        }
        Ok(self.bytes.lock().expect("a store").clone())
    }
    fn save(&self, state: &[u8]) -> Result<(), String> {
        if self.fail_save.load(std::sync::atomic::Ordering::SeqCst) {
            return Err("full".into());
        }
        self.saves.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        *self.bytes.lock().expect("a store") = Some(state.to_vec());
        Ok(())
    }
}

/// A recorded hello of "a" to "b", and how many of "b"'s frames a replay of it draws, with b's state kept in `store` (or not).
async fn replay_after_restart(store: Option<Arc<MemStore>>) -> (usize, u64) {
    let net = MemoryNetwork::new();
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let b_secret = ib.secret_bytes();
    // the recording: a hello a makes for b
    let mut channel_a = church_actor::Channel::new("a", ia);
    assert!(channel_a.trust("b", &pb));
    let recorded = channel_a.seal("b", b"x").frames.remove(0);
    let raw_a = net.endpoint(&NodeId::new("a"));
    let make_b = |identity: Identity| {
        let b = Sealed::new(net.endpoint(&idb()), &idb(), identity);
        assert!(b.trust(&NodeId::new("a"), &pa));
        match &store {
            Some(s) => b.with_store(s.clone()),
            None => b,
        }
    };
    // life one takes the hello
    let first = make_b(Identity::from_secret_bytes(&b_secret));
    raw_a.send(&idb(), recorded.clone()).await.expect("sent");
    let _ = tokio::time::timeout(Duration::from_millis(50), first.receive()).await;
    assert!(
        raw_a.receive().await.expect("b answered").is_some(),
        "the hello is answered once, in the first life"
    );
    drop(first);
    // life two: the attacker plays the recording again
    let second = make_b(Identity::from_secret_bytes(&b_secret));
    raw_a.send(&idb(), recorded).await.expect("sent");
    let _ = tokio::time::timeout(Duration::from_millis(50), second.receive()).await;
    let mut answers = 0;
    while let Ok(Ok(Some(_))) =
        tokio::time::timeout(Duration::from_millis(50), raw_a.receive()).await
    {
        answers += 1;
    }
    (answers, second.rejected())
}

#[tokio::test(start_paused = true)]
async fn a_node_with_a_store_refuses_a_recorded_hello_after_a_restart_and_one_without_answers_it() {
    let (without, rejected_without) = replay_after_restart(None).await;
    assert_eq!(
        (without, rejected_without),
        (1, 0),
        "forgotten: the recording is answered once, with a 3 kB reply"
    );
    let store = Arc::new(MemStore::default());
    let (with, rejected_with) = replay_after_restart(Some(Arc::clone(&store))).await;
    assert_eq!(
        (with, rejected_with),
        (0, 1),
        "kept: refused unread, nothing sent back"
    );
    assert!(store.saves.load(std::sync::atomic::Ordering::SeqCst) >= 1);
}

#[tokio::test(start_paused = true)]
async fn a_store_that_fails_to_load_holds_damage_or_cannot_be_written_is_counted_and_the_node_goes_on()
 {
    let net = MemoryNetwork::new();
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let pb = ib.public();
    // damaged state: ignored, counted
    let damaged = Arc::new(MemStore::default());
    *damaged.bytes.lock().expect("a store") = Some(b"not state at all".to_vec());
    let s = Sealed::new(
        net.endpoint(&NodeId::new("a")),
        &NodeId::new("a"),
        Identity::from_secret_bytes(&ia.secret_bytes()),
    )
    .with_store(damaged);
    assert_eq!(s.state_errors(), 1);
    // unreadable
    let unreadable = Arc::new(MemStore::default());
    unreadable
        .fail_load
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let s = Sealed::new(
        net.endpoint(&NodeId::new("a2")),
        &NodeId::new("a2"),
        Identity::from_secret_bytes(&ia.secret_bytes()),
    )
    .with_store(unreadable);
    assert_eq!(s.state_errors(), 1);
    // unwritable: the node still talks, the failures are counted
    let full = Arc::new(MemStore::default());
    full.fail_save
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let s = Sealed::new(net.endpoint(&NodeId::new("a3")), &NodeId::new("a3"), ia).with_store(full);
    assert!(
        s.state_errors() >= 1,
        "the first save, at construction, failed"
    );
    assert!(s.trust(&NodeId::new("b"), &pb));
    let before = s.state_errors();
    let _ = s.send(&NodeId::new("b"), b"x".to_vec()).await;
    assert!(
        s.state_errors() > before,
        "and so did the one after the hello was made"
    );
    assert_eq!(
        s.not_sent(),
        1,
        "the frame went as a hello: the node carries on"
    );
}

#[tokio::test(start_paused = true)]
async fn a_strict_checkpoint_withholds_control_frames_and_retries_unconfirmed_writes() {
    use church_actor::StateStore;
    use std::sync::atomic::Ordering::SeqCst;
    let net = MemoryNetwork::new();
    let wire = Wire::default();
    let store = Arc::new(MemStore::default());
    let transport = Tap {
        inner: net.endpoint(&NodeId::new("a")),
        wire: Arc::clone(&wire),
    };
    let sealed = Sealed::new(transport, &NodeId::new("a"), Identity::generate())
        .with_checkpoint_store(store.clone())
        .expect("initial checkpoint");
    assert!(sealed.trust(&idb(), &Identity::generate().public()));
    let initial = store.load().expect("read checkpoint");
    store.fail_save.store(true, SeqCst);
    sealed.rekey(&idb()).await.expect("transport available");
    assert!(wire.lock().expect("wire").is_empty());
    assert_eq!(sealed.state_errors(), 1);
    assert_eq!(store.load().expect("read checkpoint"), initial);
    store.fail_save.store(false, SeqCst);
    sealed
        .checkpoint_now()
        .expect("retry without a new mutation");
    assert_ne!(store.load().expect("read checkpoint"), initial);
    sealed.rekey(&idb()).await.expect("persist and send");
    assert_eq!(wire.lock().expect("wire").len(), 1);
}

/// A node "name" whose channel has resumption on and whose roots are in `sessions`.
fn resuming_node(
    net: &MemoryNetwork,
    wire: &Wire,
    name: &str,
    identity: Identity,
    peer: (&str, &PublicIdentity),
    sessions: &Arc<MemStore>,
) -> SealedNode {
    let id = NodeId::new(name);
    let tap = Tap {
        inner: net.endpoint(&id),
        wire: Arc::clone(wire),
    };
    let mut channel = church_actor::Channel::with_settings(
        name,
        identity,
        church_actor::SealSettings {
            resume: true,
            ..church_actor::SealSettings::default()
        },
    );
    assert!(channel.trust(peer.0, peer.1));
    let sealed = Arc::new(Sealed::with_channel(tap, channel).with_session_store(sessions.clone()));
    (Node::new(id, Arc::clone(&sealed), quick()), sealed)
}

fn bytes_on(wire: &Wire) -> usize {
    wire.lock()
        .expect("the tap")
        .iter()
        .map(|(_, f)| f.len())
        .sum()
}

#[tokio::test(start_paused = true)]
async fn nodes_that_keep_their_sessions_resume_after_a_restart_with_a_tenth_of_the_bytes() {
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (sa, sb, pa, pb) = (
        ia.secret_bytes(),
        ib.secret_bytes(),
        ia.public(),
        ib.public(),
    );
    let (store_a, store_b) = (Arc::new(MemStore::default()), Arc::new(MemStore::default()));
    // first life: the full handshake, then a message
    let first_bytes;
    {
        let (net, wire) = (MemoryNetwork::new(), Wire::default());
        let a = resuming_node(
            &net,
            &wire,
            "a",
            Identity::from_secret_bytes(&sa),
            ("b", &pb),
            &store_a,
        );
        let (tx, mut out) = mpsc::unbounded_channel();
        let b = resuming_node(
            &net,
            &wire,
            "b",
            Identity::from_secret_bytes(&sb),
            ("a", &pa),
            &store_b,
        );
        let actor = spawn(Sink(tx), 8);
        b.0.expose("sink", &actor.addr(), text());
        let (_ra, _rb) = (a.0.start(), b.0.start());
        let to_b = a.0.remote(&idb(), "sink", text());
        assert_eq!(
            to_b.send_confirmed(&"first life".to_string()).await,
            Ok(Confirmation::Delivered)
        );
        assert_eq!(out.recv().await.as_deref(), Some("first life"));
        // the roots were saved as they were proven
        assert!(store_a.saves.load(std::sync::atomic::Ordering::SeqCst) >= 1);
        first_bytes = bytes_on(&wire);
    }
    assert!(first_bytes > 8_000, "the full handshake: {first_bytes}");
    // second life: both nodes start again, from their identities and their stores
    let (net, wire) = (MemoryNetwork::new(), Wire::default());
    let a = resuming_node(
        &net,
        &wire,
        "a",
        Identity::from_secret_bytes(&sa),
        ("b", &pb),
        &store_a,
    );
    let (tx, mut out) = mpsc::unbounded_channel();
    let b = resuming_node(
        &net,
        &wire,
        "b",
        Identity::from_secret_bytes(&sb),
        ("a", &pa),
        &store_b,
    );
    let actor = spawn(Sink(tx), 8);
    b.0.expose("sink", &actor.addr(), text());
    let (_ra, _rb) = (a.0.start(), b.0.start());
    let to_b = a.0.remote(&idb(), "sink", text());
    assert_eq!(
        to_b.send_confirmed(&"second life".to_string()).await,
        Ok(Confirmation::Delivered)
    );
    assert_eq!(out.recv().await.as_deref(), Some("second life"));
    let second_bytes = bytes_on(&wire);
    assert!(
        second_bytes * 10 < first_bytes,
        "a resumption costs a tenth of the handshake: {second_bytes} against {first_bytes}"
    );
    assert_eq!(a.1.state_errors() + b.1.state_errors(), 0);
}

// ---- the stores of a sealed transport, at their edges ----

/// A store in memory that can be told to fail what it is asked.
#[derive(Default)]
struct Cell {
    bytes: Mutex<Option<Vec<u8>>>,
    fail_load: std::sync::atomic::AtomicBool,
    fail_save: std::sync::atomic::AtomicBool,
}

impl church_actor::StateStore for Cell {
    fn load(&self) -> Result<Option<Vec<u8>>, String> {
        if self.fail_load.load(std::sync::atomic::Ordering::SeqCst) {
            return Err("unreadable".into());
        }
        Ok(self.bytes.lock().expect("cell").clone())
    }
    fn save(&self, state: &[u8]) -> Result<(), String> {
        if self.fail_save.load(std::sync::atomic::Ordering::SeqCst) {
            return Err("full".into());
        }
        *self.bytes.lock().expect("cell") = Some(state.to_vec());
        Ok(())
    }
}

fn sealed_alone() -> Sealed<MemoryTransport> {
    let net = MemoryNetwork::new();
    Sealed::new(
        net.endpoint(&NodeId::new("a")),
        &NodeId::new("a"),
        Identity::generate(),
    )
}

#[test]
fn a_store_that_cannot_be_read_or_holds_damage_is_counted_and_the_node_starts_without_it() {
    let unreadable = Arc::new(Cell::default());
    unreadable
        .fail_load
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        sealed_alone().with_store(unreadable.clone()).state_errors(),
        1
    );
    assert_eq!(
        sealed_alone().with_session_store(unreadable).state_errors(),
        1
    );

    let damaged = Arc::new(Cell::default());
    *damaged.bytes.lock().expect("cell") = Some(b"not a state".to_vec());
    assert_eq!(sealed_alone().with_store(damaged.clone()).state_errors(), 1);
    assert_eq!(sealed_alone().with_session_store(damaged).state_errors(), 1);

    // a store that cannot be written is counted when the first state is saved
    let full = Arc::new(Cell::default());
    full.fail_save
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(sealed_alone().with_store(full.clone()).state_errors(), 1);
    assert_eq!(sealed_alone().with_session_store(full).state_errors(), 1);

    // a good one is not an error
    assert_eq!(
        sealed_alone()
            .with_store(Arc::new(Cell::default()))
            .state_errors(),
        0
    );
}

#[test]
fn once_a_checkpoint_store_is_set_the_split_stores_are_ignored_and_a_second_checkpoint_is_refused()
{
    let checkpoint = Arc::new(Cell::default());
    let sealed = sealed_alone()
        .with_checkpoint_store(checkpoint)
        .expect("first checkpoint");
    let split = Arc::new(Cell::default());
    let sealed = sealed
        .with_store(split.clone())
        .with_session_store(split.clone());
    assert!(
        split.bytes.lock().expect("cell").is_none(),
        "nothing was saved in a legacy store"
    );
    assert_eq!(sealed.state_errors(), 0);
    assert!(sealed.checkpoint_now().is_ok());
    let refused = sealed.with_checkpoint_store(Arc::new(Cell::default()));
    assert_eq!(
        refused.err().as_deref(),
        Some("a channel store is already configured")
    );
    // and the other way: a legacy store is there already
    let legacy = sealed_alone().with_store(Arc::new(Cell::default()));
    assert!(
        legacy
            .with_checkpoint_store(Arc::new(Cell::default()))
            .is_err()
    );
}

#[test]
fn a_checkpoint_that_cannot_be_read_restored_or_committed_refuses_the_node() {
    let unreadable = Arc::new(Cell::default());
    unreadable
        .fail_load
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        sealed_alone()
            .with_checkpoint_store(unreadable)
            .err()
            .as_deref(),
        Some("unreadable")
    );
    let damaged = Arc::new(Cell::default());
    *damaged.bytes.lock().expect("cell") = Some(b"not a checkpoint".to_vec());
    assert!(sealed_alone().with_checkpoint_store(damaged).is_err());
    let full = Arc::new(Cell::default());
    full.fail_save
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        sealed_alone().with_checkpoint_store(full).err().as_deref(),
        Some("full")
    );
}
