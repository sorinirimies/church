//! `church-seal` over real UDP sockets, as a VPN or a game would use it: the sender is read from the frame (its address may change), a frame from
//! a forged address draws no reply when the channel is told not to answer unknown keys, and a peer that restarts is reached again by a rekey.

use church_seal::{Channel, Identity, PublicIdentity, Settings};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, mpsc};

/// A peer on a UDP socket: every datagram is opened by the channel; replies go back to where the datagram came from; messages come out of `got`.
struct Peer {
    name: &'static str,
    channel: Arc<Mutex<Channel>>,
    socket: Arc<UdpSocket>,
    got: mpsc::UnboundedReceiver<(String, Vec<u8>)>,
    /// Where each peer was last seen: the fallback when a frame does not say who sent it (a peer that has keys never needs it).
    seen_at: Arc<Mutex<std::collections::HashMap<SocketAddr, String>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn peer(name: &'static str, channel: Channel) -> Peer {
    let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("a socket"));
    let channel = Arc::new(Mutex::new(channel));
    let (tx, got) = mpsc::unbounded_channel();
    let started = Instant::now();
    let seen_at: Arc<Mutex<std::collections::HashMap<SocketAddr, String>>> = Arc::default();
    let (s, c, book) = (
        Arc::clone(&socket),
        Arc::clone(&channel),
        Arc::clone(&seen_at),
    );
    let task = tokio::spawn(async move {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            let Ok((n, from)) = s.recv_from(&mut buf).await else {
                return;
            };
            let frame = &buf[..n];
            let now_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            let (who, opened) = {
                let mut c = c.lock().await;
                // who sent it is read from the frame; failing that, from the address it was last seen at
                let known = c.identify(frame).map(str::to_string);
                let Some(who) = known.or(book.lock().await.get(&from).cloned()) else {
                    continue;
                };
                let opened = c.open(&who, frame, now_ms);
                (who, opened)
            };
            for reply in opened.reply {
                let _ = s.send_to(&reply, from).await;
            }
            if let Some(message) = opened.message {
                book.lock().await.insert(from, who.clone());
                let _ = tx.send((who, message));
            }
        }
    });
    Peer {
        name,
        channel,
        socket,
        got,
        seen_at,
        task,
    }
}

impl Peer {
    fn addr(&self) -> SocketAddr {
        self.socket.local_addr().expect("an address")
    }

    /// Seal `message` for `to` and send it from `via` (this peer's own socket, or another: a peer whose address changed).
    async fn send(&self, to: &str, addr: SocketAddr, message: &[u8], via: &UdpSocket) -> bool {
        let sealing = self.channel.lock().await.seal(to, message);
        for frame in &sealing.frames {
            via.send_to(frame, addr).await.expect("sent");
        }
        sealing.sealed
    }

    /// Send `message` to `to` until it arrives, every 50 ms, as any sender on UDP must: the first tries start the handshake, and a message sealed
    /// under keys the other side no longer has (it restarted, and the new keys are not confirmed yet) is lost.
    async fn deliver(&self, to: &mut Peer, message: &[u8]) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            assert!(Instant::now() < deadline, "not delivered in 10 s");
            self.send(to.name, to.addr(), message, &self.socket).await;
            if let Ok(Some((who, got))) =
                tokio::time::timeout(Duration::from_millis(50), to.got.recv()).await
            {
                assert_eq!((who.as_str(), got.as_slice()), (self.name, message));
                return;
            }
        }
    }
}

fn pair_of(a: Identity, b: Identity) -> (Channel, Channel, PublicIdentity, PublicIdentity) {
    let (pa, pb) = (a.public(), b.public());
    (Channel::new("alice", a), Channel::new("bob", b), pa, pb)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_peers_talk_over_udp_and_a_peer_whose_address_changed_is_still_known() {
    let (mut ca, mut cb, pa, pb) = pair_of(Identity::generate(), Identity::generate());
    assert!(ca.trust("bob", &pb) && cb.trust("alice", &pa));
    let (alice, mut bob) = (peer("alice", ca).await, peer("bob", cb).await);
    for n in 0..20u8 {
        alice.deliver(&mut bob, &[n; 100]).await;
    }
    // alice moves: a new socket, a new port. Bob knows her by the keys her frames name
    let moved = UdpSocket::bind("127.0.0.1:0").await.expect("a socket");
    assert!(
        alice
            .send("bob", bob.addr(), b"from a new address", &moved)
            .await
    );
    let (who, got) = tokio::time::timeout(Duration::from_secs(5), bob.got.recv())
        .await
        .expect("in time")
        .expect("open");
    assert_eq!(
        (who.as_str(), got.as_slice()),
        ("alice", &b"from a new address"[..])
    );
}

/// How many bytes reach `victim` within `wait`.
async fn bytes_reaching(victim: &UdpSocket, wait: Duration) -> usize {
    let mut total = 0;
    let mut buf = vec![0u8; 16 * 1024];
    while let Ok(Ok((n, _))) = tokio::time::timeout(wait, victim.recv_from(&mut buf)).await {
        total += n;
    }
    total
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_frames_from_a_forged_address_draw_no_large_reply_when_unknown_keys_go_unanswered() {
    // the attack: a peer finds senders by address when a frame does not say (here bob, through `seen_at`). An attacker sends small frames under keys
    // bob does not have, with alice's address forged as the source; if bob answers each with a 3.4 kB hello, it floods alice for the attacker. On
    // loopback the source cannot be forged, so the frames are sent from a "victim" socket that bob has seen alice at
    for answer_unknown_keys in [true, false] {
        let (a, b) = (Identity::generate(), Identity::generate());
        let (pa, pb) = (a.public(), b.public());
        let mut ca = Channel::new("alice", a);
        let settings = Settings {
            answer_unknown_keys,
            hello_again_ms: 0,
            ..Settings::default()
        };
        let mut cb = Channel::with_settings("bob", b, settings);
        assert!(ca.trust("bob", &pb) && cb.trust("alice", &pa));
        let (alice, mut bob) = (peer("alice", ca).await, peer("bob", cb).await);
        alice.deliver(&mut bob, b"keys agreed").await;
        let victim = UdpSocket::bind("127.0.0.1:0").await.expect("a socket");
        bob.seen_at.lock().await.insert(
            victim.local_addr().expect("an address"),
            "alice".to_string(),
        );

        let mut frame = alice
            .channel
            .lock()
            .await
            .seal("bob", b"x")
            .frames
            .remove(0);
        frame[2] ^= 0xFF;
        let sent = frame.len() * 10;
        for _ in 0..10 {
            victim.send_to(&frame, bob.addr()).await.expect("sent");
        }
        let reflected = bytes_reaching(&victim, Duration::from_millis(300)).await;
        if answer_unknown_keys {
            assert!(
                reflected > 20 * sent,
                "the default answers: {sent} bytes in, {reflected} out"
            );
        } else {
            assert_eq!(reflected, 0, "answered with unknown keys turned off");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restarted_peer_is_reached_again_by_a_rekey_without_answering_strangers() {
    let quiet = Settings {
        answer_unknown_keys: false,
        ..Settings::default()
    };
    let (a, b) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (a.public(), b.public());
    let bob_seed = b.secret_bytes();
    let mut ca = Channel::with_settings("alice", a, quiet);
    let mut cb = Channel::with_settings("bob", b, quiet);
    assert!(ca.trust("bob", &pb) && cb.trust("alice", &pa));
    let alice = peer("alice", ca).await;
    let mut bob = peer("bob", cb).await;
    alice.deliver(&mut bob, b"first life").await;

    // bob restarts: same identity, nothing remembered, a new port
    drop(bob);
    let mut cb = Channel::with_settings("bob", Identity::from_secret_bytes(&bob_seed), quiet);
    assert!(cb.trust("alice", &pa));
    let mut bob = peer("bob", cb).await;
    // alice's frames under the old keys are dropped unanswered (bob answers no unknown keys)...
    assert!(alice.send("bob", bob.addr(), b"lost", &alice.socket).await);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), bob.got.recv())
            .await
            .is_err()
    );
    // ...until alice is told bob is back (here: by whatever noticed the restart) and starts a rekey
    let hellos = alice.channel.lock().await.rekey("bob");
    for h in hellos {
        alice.socket.send_to(&h, bob.addr()).await.expect("sent");
    }
    alice.deliver(&mut bob, b"second life").await;
}
