//! A rolling upgrade: 0.13 and 0.14 negotiate, rekey and resume each other's sessions.

use std::collections::VecDeque;

trait Endpoint {
    fn seal(&mut self, peer: &str, message: &[u8]) -> Vec<Vec<u8>>;
    fn open(&mut self, peer: &str, frame: &[u8]) -> (Vec<Vec<u8>>, Option<Vec<u8>>);
    fn rekey(&mut self, peer: &str) -> Vec<Vec<u8>>;
}

macro_rules! endpoint {
    ($channel:ty) => {
        impl Endpoint for $channel {
            fn seal(&mut self, peer: &str, message: &[u8]) -> Vec<Vec<u8>> {
                self.seal(peer, message).frames
            }
            fn open(&mut self, peer: &str, frame: &[u8]) -> (Vec<Vec<u8>>, Option<Vec<u8>>) {
                let opened = self.open(peer, frame, 0);
                assert!(!opened.rejected, "valid mixed-version frame rejected");
                (opened.reply, opened.message)
            }
            fn rekey(&mut self, peer: &str) -> Vec<Vec<u8>> {
                self.rekey(peer)
            }
        }
    };
}
endpoint!(church_seal_v013::Channel);
endpoint!(church_seal::Channel);

// Deliver each reply in the other direction, including confirmation frames.
fn pump(a: &mut impl Endpoint, b: &mut impl Endpoint, from_a: bool, frames: Vec<Vec<u8>>) {
    assert!(!frames.is_empty(), "expected a handshake frame");
    let mut queue: VecDeque<_> = frames.into_iter().map(|f| (from_a, f)).collect();
    let mut count = 0;
    while let Some((from_a, frame)) = queue.pop_front() {
        count += 1;
        assert!(count <= 20, "handshake did not terminate");
        let (reply, message) = if from_a {
            b.open("alice", &frame)
        } else {
            a.open("bob", &frame)
        };
        assert!(message.is_none(), "handshake produced unexpected data");
        queue.extend(reply.into_iter().map(|f| (!from_a, f)));
    }
}

fn exchange(a: &mut impl Endpoint, b: &mut impl Endpoint) {
    let data = a.seal("bob", b"to bob");
    assert_eq!(data.len(), 1);
    let (reply, message) = b.open("alice", &data[0]);
    assert!(reply.is_empty());
    assert_eq!(message.as_deref(), Some(&b"to bob"[..]));
    let data = b.seal("alice", b"to alice");
    assert_eq!(data.len(), 1);
    let (reply, message) = a.open("bob", &data[0]);
    assert!(reply.is_empty());
    assert_eq!(message.as_deref(), Some(&b"to alice"[..]));
}

#[test]
fn mixed_versions_handshake_rekey_and_resume_after_swapping_versions() {
    use church_seal as new;
    use church_seal_v013 as old;
    let alice_secret = old::Identity::generate().secret_bytes();
    let bob_secret = new::Identity::generate().secret_bytes();
    let alice_old = old::Identity::from_secret_bytes(&alice_secret);
    let bob_new = new::Identity::from_secret_bytes(&bob_secret);
    let alice_public = alice_old.public().to_bytes();
    let bob_public = bob_new.public().to_bytes();
    let old_settings = old::Settings {
        resume: true,
        ..old::Settings::default()
    };
    let new_settings = new::Settings {
        resume: true,
        ..new::Settings::default()
    };
    let mut alice = old::Channel::with_settings("alice", alice_old, old_settings);
    let mut bob = new::Channel::with_settings("bob", bob_new, new_settings);
    assert!(alice.trust(
        "bob",
        &old::PublicIdentity::from_bytes(&bob_public).unwrap()
    ));
    assert!(bob.trust(
        "alice",
        &new::PublicIdentity::from_bytes(&alice_public).unwrap()
    ));
    let hello = Endpoint::seal(&mut alice, "bob", b"start");
    pump(&mut alice, &mut bob, true, hello);
    exchange(&mut alice, &mut bob);
    let rekey = Endpoint::rekey(&mut bob, "alice");
    pump(&mut alice, &mut bob, false, rekey);
    exchange(&mut alice, &mut bob);

    let (a_sessions, b_sessions) = (alice.export_sessions(), bob.export_sessions());
    let (a_state, b_state) = (alice.export_state(), bob.export_state());
    // Both nodes restart on the opposite version, preserving identities, replay state and roots.
    let mut alice = new::Channel::with_settings(
        "alice",
        new::Identity::from_secret_bytes(&alice_secret),
        new_settings,
    );
    let mut bob = old::Channel::with_settings(
        "bob",
        old::Identity::from_secret_bytes(&bob_secret),
        old_settings,
    );
    alice.import_state(&a_state).unwrap();
    bob.import_state(&b_state).unwrap();
    alice.import_sessions(&a_sessions).unwrap();
    bob.import_sessions(&b_sessions).unwrap();
    assert!(alice.trust(
        "bob",
        &new::PublicIdentity::from_bytes(&bob_public).unwrap()
    ));
    assert!(bob.trust(
        "alice",
        &old::PublicIdentity::from_bytes(&alice_public).unwrap()
    ));
    let resume = Endpoint::seal(&mut alice, "bob", b"resume");
    assert_eq!(resume.len(), 1);
    assert_eq!(resume[0].len(), 49, "session resumption, not a full hello");
    pump(&mut alice, &mut bob, true, resume);
    exchange(&mut alice, &mut bob);
}

#[tokio::test]
async fn mixed_actor_versions_exchange_sealed_asks_over_udp() {
    use church_actor as new;
    use church_actor_v013 as old;
    use std::sync::Arc;
    use std::time::Duration;

    struct OldEcho;
    impl old::Actor for OldEcho {
        type Message = (String, old::Reply<String>);
        async fn handle(&mut self, (text, reply): Self::Message, _: &old::Context<Self::Message>) {
            reply.send(text);
        }
    }
    struct NewEcho;
    impl new::Actor for NewEcho {
        type Message = (String, new::Reply<String>);
        async fn handle(&mut self, (text, reply): Self::Message, _: &new::Context<Self::Message>) {
            reply.send(text);
        }
    }
    fn old_codec() -> impl old::Codec<String> {
        old::FnCodec::new(
            |s: &String| s.as_bytes().to_vec(),
            |b: &[u8]| String::from_utf8(b.to_vec()).map_err(|e| old::CodecError(e.to_string())),
        )
    }
    fn new_codec() -> impl new::Codec<String> {
        new::FnCodec::new(
            |s: &String| s.as_bytes().to_vec(),
            |b: &[u8]| String::from_utf8(b.to_vec()).map_err(|e| new::CodecError(e.to_string())),
        )
    }
    let (old_id, new_id) = (old::NodeId::new("old"), new::NodeId::new("new"));
    let old_udp = Arc::new(
        old::UdpTransport::bind(old_id.clone(), "127.0.0.1:0")
            .await
            .unwrap(),
    );
    let new_udp = Arc::new(
        new::UdpTransport::bind(new_id.clone(), "127.0.0.1:0")
            .await
            .unwrap(),
    );
    old_udp.add_peer(old::NodeId::new("new"), new_udp.local_addr().unwrap());
    new_udp.add_peer(new::NodeId::new("old"), old_udp.local_addr().unwrap());
    let (old_identity, new_identity) = (old::Identity::generate(), new::Identity::generate());
    let old_public = old_identity.public().to_bytes();
    let new_public = new_identity.public().to_bytes();
    let old_wire = Arc::new(old::Sealed::new(
        old::Segmented::new(old_udp, 1200),
        &old_id,
        old_identity,
    ));
    let new_wire = Arc::new(new::Sealed::new(
        new::Segmented::new(new_udp, 1200),
        &new_id,
        new_identity,
    ));
    assert!(old_wire.trust(
        &old::NodeId::new("new"),
        &old::PublicIdentity::from_bytes(&new_public).unwrap()
    ));
    assert!(new_wire.trust(
        &new::NodeId::new("old"),
        &new::PublicIdentity::from_bytes(&old_public).unwrap()
    ));
    let old_node = old::Node::new(old_id, old_wire, old::NodeConfig::default());
    let new_node = new::Node::new(new_id, new_wire, new::NodeConfig::default());
    let old_actor = old::spawn(OldEcho, 8);
    let new_actor = new::spawn(NewEcho, 8);
    old_node.expose_ask(
        "echo",
        &old_actor.addr(),
        old_codec(),
        old_codec(),
        |s, r| (s, r),
    );
    new_node.expose_ask(
        "echo",
        &new_actor.addr(),
        new_codec(),
        new_codec(),
        |s, r| (s, r),
    );
    let (_old_handle, _new_handle) = (old_node.start(), new_node.start());
    let wait = Duration::from_secs(10);
    let old_ask = old_node.remote_ask(&old::NodeId::new("new"), "echo", old_codec(), old_codec());
    assert_eq!(
        old_ask.ask(&"old to new".to_string(), wait).await.unwrap(),
        "old to new"
    );
    let new_ask = new_node.remote_ask(&new::NodeId::new("old"), "echo", new_codec(), new_codec());
    assert_eq!(
        new_ask.ask(&"new to old".to_string(), wait).await.unwrap(),
        "new to old"
    );
}
