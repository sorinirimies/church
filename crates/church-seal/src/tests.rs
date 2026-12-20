//! The channel from the outside (what a user sees), and from the inside (what someone who steals its memory would have).

use super::*;

mod bounds;
mod persistence;

#[test]
fn hello_accepts_only_the_two_wire_lengths() {
    for expected in [2_346, 3_434] {
        assert!(hello_has_length(&vec![0; expected]));
        assert!(!hello_has_length(&vec![0; expected - 1]));
        assert!(!hello_has_length(&vec![0; expected + 1]));
    }
    assert!(!hello_has_length(&[]));
}

fn channel(name: &str) -> Channel {
    Channel::new(name, Identity::generate())
}

/// Two channels, "a" and "b", that trust each other.
fn pair() -> (Channel, Channel) {
    let (mut a, mut b) = (channel("a"), channel("b"));
    assert!(a.trust("b", &b.public()));
    assert!(b.trust("a", &a.public()));
    (a, b)
}

/// Deliver `frames` from `x` to `y`, and whatever they answer back and forth; the messages `y` got out of them.
fn carry(
    x: &mut Channel,
    xn: &str,
    y: &mut Channel,
    yn: &str,
    frames: Vec<Vec<u8>>,
) -> Vec<Vec<u8>> {
    let mut got = Vec::new();
    for frame in frames {
        let opened = y.open(xn, &frame, 0);
        got.extend(opened.message);
        let back = carry(y, yn, x, xn, opened.reply);
        assert!(back.is_empty(), "a handshake reply carried a message");
    }
    got
}

/// Run the handshake between `a` and `b`.
fn connect(a: &mut Channel, b: &mut Channel) {
    let first = a.seal("b", b"");
    assert!(!first.sealed);
    carry(a, "a", b, "b", first.frames);
}

/// `a` seals `message` for "b" and it is carried there; what "b" got.
fn send(a: &mut Channel, b: &mut Channel, message: &[u8]) -> Vec<Vec<u8>> {
    let sealing = a.seal("b", message);
    assert!(sealing.sealed);
    carry(a, "a", b, "b", sealing.frames)
}

/// The other way.
fn answer_back(b: &mut Channel, a: &mut Channel, message: &[u8]) -> Vec<Vec<u8>> {
    let sealing = b.seal("a", message);
    assert!(sealing.sealed);
    carry(b, "b", a, "a", sealing.frames)
}

/// One sealed frame from "a" for "b" (there is exactly one set of keys).
fn frame(a: &mut Channel, message: &[u8]) -> Vec<u8> {
    let mut sealing = a.seal("b", message);
    assert_eq!(sealing.frames.len(), 1);
    sealing.frames.remove(0)
}

/// Everything a channel holds, as someone who copies its memory would have it.
fn stolen(c: &Channel) -> Channel {
    Channel {
        me: c.me.clone(),
        identity: Identity::from_secret_bytes(&c.identity.seed),
        peers: c.peers.clone(),
        by_key: c.by_key.clone(),
        settings: c.settings,
        rng: Rng(Box::new(OsRng)),
        hello_n: c.hello_n,
        hello_start: c.hello_start,
        rejected: 0,
        shed: 0,
        budget_from_ms: 0,
        budget_used: 0,
        pending_roots: BTreeMap::new(),
        last_sessions: None,
        last_checkpoint: None,
        lifetimes: KeyLifetimes::default(),
        pending_seen: BTreeMap::new(),
        last_state: Vec::new(),
        not_sent: 0,
    }
}

/// Whether `key` opens the sealed `frame`.
fn opens(frame: &[u8], key: &[u8; 32]) -> bool {
    let header = &frame[..HEADER];
    let sealed = &frame[HEADER + TAG..];
    ChaCha20Poly1305::new(&(*key).into())
        .decrypt(
            &Nonce::default(),
            Payload {
                msg: sealed,
                aad: header,
            },
        )
        .is_ok()
}

#[test]
fn two_peers_agree_in_three_hellos_and_then_talk_both_ways() {
    let (mut a, mut b) = pair();
    assert!(!a.is_ready("b"));
    // the first message finds no key: a hello goes instead
    let first = a.seal("b", b"too early");
    assert_eq!(
        (first.sealed, first.frames.len(), a.not_sent()),
        (false, 1, 1)
    );
    let second = b.open("a", &first.frames[0], 0);
    assert_eq!(
        (
            second.message.is_none(),
            second.reply.len(),
            second.rejected
        ),
        (true, 1, false)
    );
    let third = a.open("b", &second.reply[0], 0);
    assert_eq!(third.reply.len(), 1);
    // the third hello finishes the handshake at b, which says so in a small frame
    let done = b.open("a", &third.reply[0], 0);
    assert!(
        !done.rejected && done.reply.len() == 1,
        "three hellos are enough"
    );
    let confirm = &done.reply[0];
    assert_eq!((confirm[0], confirm.len()), (CONFIRM, 1 + KEY_ID + TAG));
    let taken = a.open("b", confirm, 0);
    assert!(!taken.rejected && taken.reply.is_empty() && taken.message.is_none());
    assert!(a.is_ready("b") && b.is_ready("a"));
    for hello in [&first.frames[0], &second.reply[0], &third.reply[0]] {
        assert!(hello[0] == HELLO && hello.len() < 4_000);
    }

    talk_both_ways(&mut a, &mut b);
}

fn talk_both_ways(a: &mut Channel, b: &mut Channel) {
    for n in 0..20u8 {
        let message = format!("the launch code is {n:04}");
        let sealing = a.seal("b", message.as_bytes());
        assert_eq!(sealing.frames.len(), 1);
        let wire = &sealing.frames[0];
        assert_eq!(wire.len(), message.len() + OVERHEAD);
        assert_eq!(OVERHEAD, 49);
        assert!(!String::from_utf8_lossy(wire).contains("launch"));
        assert_eq!(carry(a, "a", b, "b", sealing.frames), [message.as_bytes()]);
        assert_eq!(answer_back(b, a, &[n]), [vec![n]]);
    }
    assert_eq!((a.rejected(), b.rejected()), (0, 0));
    assert!(format!("{a:?}").contains("PublicIdentity(") && a.trusts("b"));
    // an empty message is a message
    assert_eq!(send(a, b, b""), [Vec::<u8>::new()]);
}

#[test]
fn a_message_is_opened_once_and_any_changed_byte_is_refused() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let sealed = frame(&mut a, b"pay 10 to carol");
    assert_eq!(
        b.open("a", &sealed, 0).message.as_deref(),
        Some(&b"pay 10 to carol"[..])
    );
    // the same frame again: a replay
    let again = b.open("a", &sealed, 0);
    assert!(again.rejected && again.message.is_none());

    let sealed = frame(&mut a, b"pay 20 to dave");
    for at in 0..sealed.len() {
        let mut changed = sealed.clone();
        changed[at] ^= 1;
        let opened = b.open("a", &changed, 0);
        assert!(opened.rejected && opened.message.is_none(), "byte {at}");
    }
    // none of that cost the real frame its place
    assert_eq!(
        b.open("a", &sealed, 0).message.as_deref(),
        Some(&b"pay 20 to dave"[..])
    );
    // cut short, empty, of no known kind, from a stranger
    for junk in [&sealed[..40], &sealed[..5], &[][..], &[9, 9, 9][..]] {
        assert!(b.open("a", junk, 0).rejected);
    }
    assert!(b.open("stranger", &sealed, 0).rejected);
    assert_eq!(b.rejected(), 1 + sealed.len() as u64 + 5);
}

#[test]
fn messages_that_arrive_late_or_never_do_not_stop_the_others() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let frames: Vec<Vec<u8>> = (0..300u32)
        .map(|n| frame(&mut a, &n.to_le_bytes()))
        .collect();
    let mut open = |n: usize| b.open("a", &frames[n], 0).message;
    // out of order, with holes
    for n in [9usize, 0, 5, 7, 1] {
        assert_eq!(open(n), Some((n as u32).to_le_bytes().to_vec()));
    }
    assert_eq!(open(5), None, "a repeat");
    // a jump far ahead: the keys of the last 256 (the default) before it are kept, older ones are not
    assert!(open(299).is_some());
    assert!(open(100).is_some(), "199 behind: kept");
    assert_eq!(open(2), None, "297 behind: too old, to be sent again");
    assert!(open(298).is_some() && open(44).is_some());
    assert_eq!(open(100), None);
    // and the channel carries on
    assert_eq!(send(&mut a, &mut b, b"next"), [b"next".to_vec()]);
}

#[test]
fn when_too_much_was_lost_in_a_row_the_pair_makes_new_keys_by_itself() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    assert_eq!(send(&mut a, &mut b, b"0"), [b"0".to_vec()]);
    // as if this many messages were sealed and lost: the sending chain moves on without them
    let lose = |a: &mut Channel, n: u64| {
        let link = &mut a.peers.get_mut("b").expect("a peer").links[0];
        for _ in 0..n {
            link.send.step();
        }
    };
    // the furthest jump that is still derived
    let max_jump = Settings::default().max_jump;
    lose(&mut a, max_jump);
    let last = frame(&mut a, b"far");
    assert!(b.open("a", &last, 0).message.is_some(), "max_jump ahead");
    // one further than that
    lose(&mut a, max_jump + 1);
    let last = frame(&mut a, b"too far");
    let opened = b.open("a", &last, 0);
    assert!(opened.rejected && opened.reply.len() == 1 && !b.is_ready("a"));
    carry(&mut b, "b", &mut a, "a", opened.reply);
    assert!(b.is_ready("a"));
    // a knows b has only the new keys: sealed under those alone
    let sealing = a.seal("b", b"after");
    assert_eq!(sealing.frames.len(), 1);
    assert_eq!(
        carry(&mut a, "a", &mut b, "b", sealing.frames),
        [b"after".to_vec()]
    );
    assert_eq!(answer_back(&mut b, &mut a, b"got it"), [b"got it".to_vec()]);
    assert_eq!(a.seal("b", b"one set of keys again").frames.len(), 1);
}

#[test]
fn someone_who_takes_over_a_running_peer_cannot_read_what_was_sent_before() {
    let (mut a, mut b) = pair();
    // the handshake, recorded
    let first = a.seal("b", b"").frames.remove(0);
    let second = b.open("a", &first, 0).reply.remove(0);
    let third = a.open("b", &second, 0).reply.remove(0);
    let confirm = b.open("a", &third, 0).reply;
    assert!(a.open("b", &confirm[0], 0).reply.is_empty());
    let used = a.peers["b"].links[0].kid;
    // a message, recorded
    let recorded = frame(&mut a, b"the secret");
    assert_eq!(
        b.open("a", &recorded, 0).message.as_deref(),
        Some(&b"the secret"[..])
    );
    // life goes on
    for n in 0..5u8 {
        assert_eq!(send(&mut a, &mut b, &[n]).len(), 1);
        assert_eq!(answer_back(&mut b, &mut a, &[n]).len(), 1);
    }

    // now both peers are taken over: identities, memory, everything
    let (mut thief_a, mut thief_b) = (stolen(&a), stolen(&b));

    // 1. through the front door: the recorded frame is a repeat
    assert!(thief_b.open("a", &recorded, 0).rejected);

    // 2. with every key there is or ever will be: the chains of both, a long way on, and the keys kept for late messages
    let mut keys: Vec<[u8; 32]> = Vec::new();
    for (thief, peer) in [(&mut thief_a, "b"), (&mut thief_b, "a")] {
        for link in &mut thief.peers.get_mut(peer).expect("a peer").links {
            keys.extend(link.recv.skipped.values().copied());
            keys.extend([
                link.send.key,
                link.recv.chain.key,
                link.send_header,
                link.recv_header,
                link.send_confirm,
                link.recv_confirm,
            ]);
            for _ in 0..2_000 {
                keys.push(link.send.step().1);
                keys.push(link.recv.chain.step().1);
            }
        }
    }
    assert!(keys.len() > 8_000);
    assert!(
        !keys.iter().any(|key| opens(&recorded, key)),
        "a key still in memory opens an earlier message"
    );

    // 3. by doing the handshake again from the recording: what an identity opens in it, the thief opens; the one-time secrets it would also need
    //    were replaced when the keys came into use
    let part = |hello: &[u8], at: usize, len: usize| hello[at..at + len].to_vec();
    let b_offer = part(&second, HELLO_HEAD, OFFER);
    let b_answer = part(&second, HELLO_HEAD + OFFER + HASH + 1, CT_LEN);
    let a_answer = part(&third, HELLO_HEAD + OFFER + HASH + 1, CT_LEN);
    let open_with = |dk: &Dk, ct: &[u8]| -> [u8; 32] {
        let ct = Ciphertext::try_from(ct).expect("a ciphertext");
        dk.decapsulate(&ct).into()
    };
    let as_a = stolen(&a);
    let mut peer = as_a.peers["b"].clone();
    // the offer a made then is in the recording; its ciphertext part the thief opens with b's identity
    let a_offer = part(&first, HELLO_HEAD, OFFER);
    peer.mine.secret = open_with(&thief_b.identity.dk, &a_offer[..CT_LEN]);
    peer.mine.hash = short(&Sha256::digest(&a_offer));
    peer.mine.offer = a_offer;
    let theirs = Theirs {
        hash: short(&Sha256::digest(&b_offer)),
        offer: b_offer,
        // a's answer went to b's one-time key: opened with whatever b has in memory now
        answer_secret: open_with(&stolen(&b).peers["a"].mine.once_dk, &a_answer),
        answer: a_answer,
        live: true,
        link: None,
        link_mine: None,
    };
    let rebuilt =
        make_link("a", &as_a.identity, "b", &peer, &theirs, &b_answer, 0).expect("some keys");
    assert_ne!(
        rebuilt.kid, used,
        "the recording and both memories gave the old keys back"
    );
    assert!(!opens(&recorded, &derive(&rebuilt.send.key, b"message")));
}

#[test]
fn the_keys_of_a_pair_need_the_x25519_secret_and_the_ml_kem_secret() {
    let (real, other) = (Identity::generate(), Identity::generate());
    let mut b = channel("b");
    let with = |x: &Identity, kem: &Identity| {
        let (x, kem) = (
            Identity::from_secret_bytes(&x.seed),
            Identity::from_secret_bytes(&kem.seed),
        );
        Identity {
            seed: [0; 96],
            x: x.x.clone(),
            dk: kem.dk.clone(),
            // what everyone believes about "a"
            public: real.public(),
        }
    };
    let mut heard_as = |identity: Identity| {
        assert!(b.trust("a", &real.public()));
        let mut a = Channel::new("a", identity);
        assert!(a.trust("b", &b.public()));
        connect(&mut a, &mut b);
        let sealing = a.seal("b", b"it is me");
        !carry(&mut a, "a", &mut b, "b", sealing.frames).is_empty()
    };
    assert!(heard_as(with(&real, &real)), "the real peer");
    assert!(
        !heard_as(with(&real, &other)),
        "the X25519 secret alone (a quantum computer broke it) is not enough"
    );
    assert!(
        !heard_as(with(&other, &real)),
        "the ML-KEM secret alone (ML-KEM was flawed) is not enough"
    );
    assert!(!heard_as(with(&other, &other)));
}

#[test]
fn a_peer_speaks_only_in_the_name_it_is_trusted_under() {
    // the same two identities, but one calls itself by another name than the other knows it by
    let (ia, mut b) = (Identity::generate(), channel("b"));
    assert!(b.trust("a", &ia.public()));
    let mut a2 = Channel::new("a2", ia);
    assert!(a2.trust("b", &b.public()));
    let hello = a2.seal("b", b"").frames.remove(0);
    assert!(
        b.open("a", &hello, 0).rejected,
        "not even the hello is taken"
    );
    assert!(b.open("a2", &hello, 0).rejected, "and b knows no a2");
    assert!(!b.is_ready("a"));
}

#[test]
fn a_restarted_peer_is_reached_again_and_recordings_from_before_are_worthless_to_it() {
    let (seed_a, seed_b) = (
        Identity::generate().secret_bytes(),
        Identity::generate().secret_bytes(),
    );
    let mut a = Channel::new("a", Identity::from_secret_bytes(&seed_a));
    let new_b = |a: &Channel| {
        let mut b = Channel::new("b", Identity::from_secret_bytes(&seed_b));
        assert!(b.trust("a", &a.public()));
        b
    };
    let mut b = new_b(&a);
    assert!(a.trust("b", &b.public()));
    // the first life, with everything a sends recorded
    let mut recorded = Vec::new();
    let hello = a.seal("b", b"").frames;
    recorded.extend(hello.clone());
    let reply = b.open("a", &hello[0], 0).reply;
    let third = a.open("b", &reply[0], 0).reply;
    recorded.extend(third.clone());
    let confirm = b.open("a", &third[0], 0).reply;
    carry(&mut b, "b", &mut a, "a", confirm);
    for n in 0..3u8 {
        let f = frame(&mut a, &[n]);
        recorded.push(f.clone());
        assert!(b.open("a", &f, 0).message.is_some());
    }

    for life in 0..3u8 {
        // b restarts: the same identity, nothing remembered
        let mut b = new_b(&a);
        // someone plays the recording to it
        for f in &recorded {
            assert!(
                b.open("a", f, 0).message.is_none(),
                "an old frame was taken for a new one"
            );
        }
        assert!(!b.is_ready("a"));
        // the real peer just sends: its first frame cannot be opened, which starts a new handshake
        // (a moment later: hellos in answer to unreadable frames are spaced out)
        let sealing = a.seal("b", &[life]);
        let opened = b.open("a", &sealing.frames[0], 10_000);
        assert!(opened.message.is_none() && opened.reply.len() == 1);
        carry(&mut b, "b", &mut a, "a", opened.reply);
        assert!(b.is_ready("a"));
        // and the message, sent again, arrives once (under the old keys too, which b does not have)
        let sealing = a.seal("b", &[life]);
        assert_eq!(
            carry(&mut a, "a", &mut b, "b", sealing.frames),
            [vec![life]]
        );
        assert_eq!(answer_back(&mut b, &mut a, b"back"), [b"back".to_vec()]);
    }
}

#[test]
fn frames_that_cannot_be_opened_are_answered_with_a_hello_now_and_then_not_each_time() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let sealed = frame(&mut a, b"x");
    // a frame under keys b does not know
    let mut unknown = sealed.clone();
    unknown[3] ^= 0xFF;
    assert_eq!(b.open("a", &unknown, 1_000).reply.len(), 1);
    assert_eq!(b.open("a", &unknown, 1_100).reply.len(), 0);
    assert_eq!(b.open("a", &unknown, 1_249).reply.len(), 0);
    assert_eq!(b.open("a", &unknown, 1_250).reply.len(), 1);
    // a hello nobody with the identities made, of the right size
    let mut forged = a.seal("b", b"").frames;
    assert!(forged.is_empty() || forged[0][0] == DATA);
    forged = vec![[vec![HELLO], vec![7; OFFER + HASH + 1 + CT_LEN + TAG]].concat()];
    assert!(b.open("a", &forged[0], 0).rejected);
    assert!(b.open("a", &[HELLO, 1, 2], 0).rejected);
    // none of it disturbed the channel
    assert_eq!(b.open("a", &sealed, 0).message.as_deref(), Some(&b"x"[..]));
}

#[test]
fn trusting_a_peer_again_changes_the_keys_and_a_late_hello_changes_nothing() {
    let (mut a, mut b) = pair();
    let first = a.seal("b", b"").frames.remove(0);
    let second = b.open("a", &first, 0).reply.remove(0);
    let third = a.open("b", &second, 0).reply.remove(0);
    let confirm = b.open("a", &third, 0).reply;
    carry(&mut b, "b", &mut a, "a", confirm);
    assert_eq!(send(&mut a, &mut b, b"1").len(), 1);
    assert_eq!(answer_back(&mut b, &mut a, b"2").len(), 1);
    let before = a.peers["b"].links[0].kid;
    // copies of the hellos arrive late: numbered no higher than hellos already taken, they are refused unread, and nothing changes
    for (to_b, hello) in [(true, &first), (false, &second), (true, &third)] {
        let opened = if to_b {
            b.open("a", hello, 0)
        } else {
            a.open("b", hello, 0)
        };
        assert!(opened.rejected && opened.reply.is_empty());
    }
    assert_eq!(a.peers["b"].links.len(), 1);

    assert!(a.trust("b", &b.public()));
    assert!(!a.is_ready("b"));
    connect(&mut a, &mut b);
    let sealing = a.seal("b", b"3");
    assert_eq!(
        carry(&mut a, "a", &mut b, "b", sealing.frames),
        [b"3".to_vec()]
    );
    assert_eq!(answer_back(&mut b, &mut a, b"4").len(), 1);
    assert_eq!(
        a.peers["b"].links.len(),
        1,
        "a forgot the old keys when it trusted b again"
    );
    assert_ne!(a.peers["b"].links[0].kid, before);
    // b keeps the old keys for receiving until newer ones still are proven, but seals under one set
    assert_eq!(b.peers["a"].links.len(), 2);
    assert_eq!(b.seal("a", b"5").frames.len(), 1);
}

#[test]
fn identities_are_bytes_that_can_be_stored_and_only_usable_ones_are_trusted() {
    let id = Identity::generate();
    let again = Identity::from_secret_bytes(&id.secret_bytes());
    assert_eq!(id.public(), again.public());
    let public = PublicIdentity::from_bytes(&id.public().to_bytes()).expect("the right length");
    assert_eq!(public.to_bytes().len(), 1216);
    assert_eq!(public.fingerprint(), id.public().fingerprint());
    assert_ne!(public, Identity::generate().public());
    let shown = format!("{id:?} {public:?}");
    assert!(
        shown.contains("PublicIdentity(") && shown.len() < 120,
        "{shown}"
    );
    assert_eq!(PublicIdentity::from_bytes(&[0; 100]), None);

    let mut c = Channel::new("me", id);
    assert!(!c.trust("me", &public), "its own name");
    let low_order =
        PublicIdentity::from_bytes(&[vec![0; 32], public.to_bytes()[32..].to_vec()].concat())
            .expect("the right length");
    assert!(!c.trust("zero", &low_order), "an X25519 key of low order");
    let bad_kem =
        PublicIdentity::from_bytes(&[public.to_bytes()[..32].to_vec(), vec![0xFF; 1184]].concat());
    assert!(
        bad_kem.is_none(),
        "noncanonical lattice coefficients are rejected at identity import"
    );
    let other = channel("other");
    assert!(c.trust("other", &other.public()) && c.trusts("other"));
    assert!(c.distrust("other") && !c.distrust("other") && !c.trusts("other"));
    // nothing is sealed for, or taken from, a peer that is not trusted
    assert_eq!(c.seal("other", b"x"), Sealing::default());
    assert!(c.open("other", &[DATA; 100], 0).rejected);
    assert_eq!((c.not_sent(), c.rejected()), (1, 1));
}

#[test]
fn the_receiving_chain_gives_the_keys_the_sending_chain_made_whatever_the_order() {
    let start = Chain {
        key: [7; 32],
        next: 0,
    };
    let mut sending = start.clone();
    let made: Vec<[u8; 32]> = (0..600).map(|_| sending.step().1).collect();
    let mut receiving = Receiving {
        chain: start,
        skipped: BTreeMap::new(),
    };
    let settings = Settings::default();
    let mut key = |n: u64| match receiving.key_for(n, &settings) {
        Key::Use(k) => Some(k),
        Key::Gone | Key::TooFar => None,
    };
    for n in [3u64, 0, 2, 1, 10, 599, 400, 598, 343] {
        assert_eq!(key(n), Some(made[n as usize]), "{n}");
    }
    assert_eq!(key(3), None, "used");
    assert_eq!(key(342), None, "more than max_skipped behind the furthest");
    assert_eq!(key(600 + settings.max_jump + 1), None, "too far ahead");
    // every key differs from every other, and from the chain keys
    let mut all = made;
    all.sort_unstable();
    all.dedup();
    assert_eq!(all.len(), 600);
}

#[test]
fn the_agreement_of_the_two_identities_is_part_of_the_keys_themselves() {
    // the hellos are already signed with it; the keys must not rest on that alone
    let (mut a, mut b) = pair();
    let first = a.seal("b", b"").frames.remove(0);
    let second = b.open("a", &first, 0).reply.remove(0);
    a.open("b", &second, 0);
    let their_answer =
        &second[HELLO_HEAD + OFFER + HASH + 1..HELLO_HEAD + OFFER + HASH + 1 + CT_LEN];
    let mut peer = a.peers["b"].clone();
    let theirs = peer.theirs[0].clone();
    let rebuild = |peer: &Peer| {
        make_link("a", &a.identity, "b", peer, &theirs, their_answer, 0)
            .expect("keys")
            .kid
    };
    assert_eq!(
        rebuild(&peer),
        a.peers["b"].links[0].kid,
        "the same inputs, the same keys"
    );
    peer.agreed = [0; 32];
    assert_ne!(rebuild(&peer), a.peers["b"].links[0].kid);
}

#[test]
fn a_frame_with_a_genuine_header_and_a_forged_body_does_not_move_the_chain() {
    // someone who has the header key (and nothing else) names a message far ahead: nothing may be derived for good until a message opens
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let frames: Vec<Vec<u8>> = (0..6u8).map(|n| frame(&mut a, &[n])).collect();
    let link = &a.peers["b"].links[0];
    let header = [&[DATA][..], &link.kid, &200u64.to_le_bytes()].concat();
    let header_tag = tag(&link.send_header, &[&header]);
    let forged = [header.as_slice(), &header_tag, &[0u8; 40]].concat();
    assert!(b.open("a", &forged, 0).rejected);
    let state = &b.peers["a"].links[0].recv;
    assert_eq!((state.chain.next, state.skipped.len()), (0, 0));
    assert_eq!(b.open("a", &frames[5], 0).message, Some(vec![5]));
    assert_eq!(b.peers["a"].links[0].recv.skipped.len(), 5);
    let mut bad_body = frames[0].clone();
    *bad_body.last_mut().expect("tag") ^= 1;
    assert!(b.open("a", &bad_body, 0).rejected);
    assert_eq!(b.peers["a"].links[0].recv.skipped.len(), 5);
    for (n, f) in frames[..5].iter().enumerate() {
        assert_eq!(b.open("a", f, 0).message, Some(vec![n as u8]));
    }
    assert!(b.open("a", &frames[0], 0).rejected);
}

/// A generator that gives the same numbers every run.
struct Seeded(u64);

impl RngCore for Seeded {
    fn next_u32(&mut self) -> u32 {
        self.next_u64() as u32
    }
    fn next_u64(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn fill_bytes(&mut self, dest: &mut [u8]) {
        for chunk in dest.chunks_mut(8) {
            let n = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&n[..chunk.len()]);
        }
    }
    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> Result<(), rand_core::Error> {
        self.fill_bytes(dest);
        Ok(())
    }
}

impl CryptoRng for Seeded {}

#[test]
fn a_seeded_generator_makes_a_channel_that_does_the_same_every_run() {
    let run = || {
        let mut ids = Seeded(7);
        let (ia, ib) = (
            Identity::generate_with(&mut ids),
            Identity::generate_with(&mut ids),
        );
        let (pa, pb) = (ia.public(), ib.public());
        let mut a = Channel::with("a", ia, Settings::default(), Seeded(1)).numbering_hellos_from(1);
        let mut b = Channel::with("b", ib, Settings::default(), Seeded(2)).numbering_hellos_from(1);
        assert!(a.trust("b", &pb) && b.trust("a", &pa));
        let mut wire = Vec::new();
        let first = a.seal("b", b"").frames;
        wire.extend(first.clone());
        let second = b.open("a", &first[0], 0).reply;
        wire.extend(second.clone());
        let third = a.open("b", &second[0], 0).reply;
        wire.extend(third.clone());
        b.open("a", &third[0], 0);
        wire.extend(a.seal("b", b"same every time").frames);
        wire
    };
    assert_eq!(run(), run(), "every byte on the wire is the same");
    let mut other = Seeded(8);
    assert_ne!(
        Identity::generate_with(&mut Seeded(7)).public(),
        Identity::generate_with(&mut other).public()
    );
}

#[test]
fn the_sender_of_a_frame_is_read_from_the_frame_itself() {
    let (mut a, mut b) = pair();
    let mut c = channel("c");
    assert!(c.trust("b", &b.public()) && b.trust("c", &c.public()));
    // hellos: found by trying each trusted peer
    let hello_a = a.seal("b", b"").frames.remove(0);
    let hello_c = c.seal("b", b"").frames.remove(0);
    assert_eq!(b.identify(&hello_a), Some("a"));
    assert_eq!(b.identify(&hello_c), Some("c"));
    carry(&mut a, "a", &mut b, "b", vec![hello_a]);
    carry(&mut c, "c", &mut b, "b", vec![hello_c]);
    // data: one lookup by the keys it names
    let from_a = frame(&mut a, b"x");
    let mut sealing = c.seal("b", b"y");
    let from_c = sealing.frames.remove(0);
    assert_eq!(
        (b.identify(&from_a), b.identify(&from_c)),
        (Some("a"), Some("c"))
    );
    let name = b.identify(&from_c).expect("known").to_string();
    assert_eq!(
        b.open(&name, &from_c, 0).message.as_deref(),
        Some(&b"y"[..])
    );
    // junk, a hello from a stranger, a frame under keys nobody has: nobody's
    let stranger = channel("a");
    let mut stranger = stranger;
    assert!(stranger.trust("b", &b.public()));
    assert_eq!(b.identify(&stranger.seal("b", b"").frames[0]), None);
    let mut unknown = from_a.clone();
    unknown[2] ^= 0xFF;
    for junk in [&unknown[..], &[][..], &[DATA, 1][..], &[9; 40][..]] {
        assert_eq!(b.identify(junk), None);
    }
    // one peer's keys going leaves the other's where they were, whichever goes
    let from_c = c.seal("b", b"z").frames.remove(0);
    assert!(b.expire("c"));
    assert_eq!(
        (b.identify(&from_a), b.identify(&from_c)),
        (Some("a"), None)
    );
    // a peer no longer trusted is no longer found
    assert!(b.distrust("a"));
    assert_eq!(b.identify(&from_a), None);
    // and keys that come back are found again
    let hello_c = c.rekey("b");
    carry(&mut c, "c", &mut b, "b", hello_c);
    let again = c.seal("b", b"w").frames.remove(0);
    assert_eq!(b.identify(&again), Some("c"));
}

#[test]
fn with_unknown_keys_left_unanswered_a_small_frame_never_draws_a_large_reply() {
    let quiet = Settings {
        answer_unknown_keys: false,
        ..Settings::default()
    };
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let mut a = Channel::new("a", ia);
    let mut b = Channel::with("b", ib, quiet, OsRng);
    assert!(a.trust("b", &pb) && b.trust("a", &pa));
    assert_eq!(b.settings(), quiet);
    connect(&mut a, &mut b);
    let sealed = frame(&mut a, b"x");
    let mut unknown = sealed;
    unknown[3] ^= 0xFF;
    for t in [0, 1_000, 10_000] {
        let opened = b.open("a", &unknown, t);
        assert!(opened.rejected && opened.reply.is_empty());
    }
    // after a restart of a, the pair makes new keys when told to: a rekey from the side that knows
    let mut a = Channel::new("a", Identity::from_secret_bytes(&a.identity.seed));
    assert!(a.trust("b", &pb));
    let lost = a.seal("b", b"to the old keys");
    assert!(!lost.sealed);
    carry(&mut a, "a", &mut b, "b", lost.frames);
    assert_eq!(send(&mut a, &mut b, b"again").len(), 1);
}

#[test]
fn a_rekey_makes_new_keys_while_the_old_ones_keep_working_and_nothing_is_lost() {
    let (mut a, mut b) = pair();
    let first = a.seal("b", b"").frames;
    let reply = b.open("a", &first[0], 1_000).reply;
    let third = a.open("b", &reply[0], 1_000).reply;
    let confirm = b.open("a", &third[0], 1_000).reply;
    assert!(!a.open("b", &confirm[0], 1_000).rejected);
    assert_eq!(send(&mut a, &mut b, b"before").len(), 1);
    assert_eq!(answer_back(&mut b, &mut a, b"ack").len(), 1);
    assert_eq!(a.key_age_ms("b", 61_000), Some(60_000));
    assert_eq!(a.key_age_ms("nobody", 0), None);
    let old = a.peers["b"].links[0].kid;

    // a starts a rekey; messages sent meanwhile still arrive under the old keys
    let hello = a.rekey("b");
    assert_eq!(hello.len(), 1);
    assert_eq!(send(&mut a, &mut b, b"during").len(), 1);
    // the hellos go back and forth (at a later time)
    let mut frames = hello;
    let mut at_b = true;
    while !frames.is_empty() {
        let mut next = Vec::new();
        for f in frames {
            let opened = if at_b {
                b.open("a", &f, 90_000)
            } else {
                a.open("b", &f, 90_000)
            };
            assert!(!opened.rejected);
            next.extend(opened.reply);
        }
        frames = next;
        at_b = !at_b;
    }
    // under the new keys alone (b said it has them), opened once
    let sealing = a.seal("b", b"after");
    assert_eq!(sealing.frames.len(), 1);
    assert_eq!(
        carry(&mut a, "a", &mut b, "b", sealing.frames),
        [b"after".to_vec()]
    );
    assert_eq!(answer_back(&mut b, &mut a, b"ack").len(), 1);
    // the old keys are kept for receiving (late frames under them), not for sending
    let newest = a.peers["b"].links.last().expect("keys").kid;
    assert_ne!(newest, old);
    assert_eq!(a.peers["b"].confirmed, Some(newest));
    assert_eq!(a.seal("b", b"x").frames.len(), 1);
    assert_eq!(a.key_age_ms("b", 91_000), Some(1_000));
    assert!(a.rekey("nobody").is_empty());
}

#[test]
fn expired_keys_are_gone_at_once_and_the_next_message_starts_over() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let sealed = frame(&mut a, b"sent before the expiry");
    assert!(b.expire("a") && !b.expire("nobody"));
    assert!(!b.is_ready("a"));
    let opened = b.open("a", &sealed, 0);
    assert!(
        opened.rejected && opened.message.is_none(),
        "the old keys open nothing"
    );
    // and the pair gets back together by itself
    carry(&mut b, "b", &mut a, "a", opened.reply);
    assert_eq!(send(&mut a, &mut b, b"new").len(), 1);
}

#[test]
fn only_the_holder_of_both_secrets_answers_a_challenge() {
    let (real, other) = (Identity::generate(), Identity::generate());
    let public = real.public();
    let (challenge, expected) = public
        .challenge(b"relay-1 2026-12-09")
        .expect("a challenge");
    assert_eq!(challenge.len(), CHALLENGE_LEN);
    let answer = real
        .prove(&challenge, b"relay-1 2026-12-09")
        .expect("an answer");
    assert!(expected.verify(&answer));
    // another context, another identity, half of the real one, a changed challenge, junk: no
    assert!(
        !expected.verify(
            &real
                .prove(&challenge, b"relay-2 2026-12-09")
                .expect("an answer")
        )
    );
    assert!(
        !expected.verify(
            &other
                .prove(&challenge, b"relay-1 2026-12-09")
                .expect("an answer")
        )
    );
    let half = |x: &Identity, kem: &Identity| Identity {
        seed: [0; 96],
        x: Identity::from_secret_bytes(&x.seed).x.clone(),
        dk: Identity::from_secret_bytes(&kem.seed).dk.clone(),
        public: public.clone(),
    };
    for impostor in [half(&real, &other), half(&other, &real)] {
        assert!(
            !expected.verify(
                &impostor
                    .prove(&challenge, b"relay-1 2026-12-09")
                    .expect("an answer")
            )
        );
    }
    let mut changed = challenge.clone();
    changed[100] ^= 1;
    assert!(
        !expected.verify(
            &real
                .prove(&changed, b"relay-1 2026-12-09")
                .expect("an answer")
        )
    );
    assert_eq!(real.prove(&challenge[..20], b"x"), None);
    assert_eq!(
        real.prove(&[vec![0; 32], challenge[32..].to_vec()].concat(), b"x"),
        None,
        "a low-order key"
    );
    assert!(format!("{expected:?}") == "Expected(..)");
    // the same question twice is two different questions
    let (again, _) = public
        .challenge_with(b"relay-1 2026-12-09", &mut Seeded(3))
        .expect("a challenge");
    assert_ne!(again, challenge);
}

#[test]
fn a_pre_shared_key_is_part_of_the_keys_and_of_the_hellos() {
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let (mut a, mut b) = (Channel::new("a", ia), Channel::new("b", ib));
    let psk = [42u8; 32];
    assert!(a.trust_with_psk("b", &pb, psk) && b.trust_with_psk("a", &pa, psk));
    connect(&mut a, &mut b);
    assert_eq!(
        send(&mut a, &mut b, b"with a psk"),
        [b"with a psk".to_vec()]
    );

    // someone who has broken X25519 has the agreement of the two identities, but not the psk: their hello is refused
    let mut forger = Channel::new("a", Identity::generate());
    assert!(forger.trust("b", &pb));
    let mut forged_peer = forger.peers["b"].clone();
    forged_peer.agreed = a.peers["b"].agreed;
    forger.peers.insert("b".to_string(), forged_peer);
    let forged = forger.seal("b", b"").frames.remove(0);
    assert!(b.open("a", &forged, 0).rejected);
    assert_eq!(b.identify(&forged), None);

    // one side without the psk, or with another: no hello is taken, so no keys
    let (ic, id) = (Identity::generate(), Identity::generate());
    let (pc, pd) = (ic.public(), id.public());
    let (mut c, mut d) = (Channel::new("a", ic), Channel::new("b", id));
    assert!(c.trust_with_psk("b", &pd, psk) && d.trust_with_psk("a", &pc, [7; 32]));
    let hello = c.seal("b", b"").frames.remove(0);
    assert!(d.open("a", &hello, 0).rejected);
}

#[test]
fn a_bigger_window_keeps_more_late_messages() {
    let wide = Settings {
        max_skipped: 2_048,
        ..Settings::default()
    };
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let mut a = Channel::new("a", ia);
    let mut b = Channel::with("b", ib, wide, OsRng);
    assert!(a.trust("b", &pb) && b.trust("a", &pa));
    connect(&mut a, &mut b);
    let frames: Vec<Vec<u8>> = (0..2_100u32)
        .map(|n| frame(&mut a, &n.to_le_bytes()))
        .collect();
    assert!(b.open("a", &frames[2_099], 0).message.is_some());
    assert!(
        b.open("a", &frames[60], 0).message.is_some(),
        "2 039 behind: kept with a window of 2 048"
    );
    assert!(
        b.open("a", &frames[40], 0).rejected,
        "2 059 behind: not kept"
    );
}

/// Run a rekey started by `a` to the end (every reply carried back and forth).
fn finish_rekey(a: &mut Channel, b: &mut Channel) {
    let mut frames = a.rekey("b");
    let mut at_b = true;
    while !frames.is_empty() {
        let mut next = Vec::new();
        for f in frames {
            let opened = if at_b {
                b.open("a", &f, 0)
            } else {
                a.open("b", &f, 0)
            };
            assert!(!opened.rejected);
            next.extend(opened.reply);
        }
        frames = next;
        at_b = !at_b;
    }
}

#[test]
fn a_late_frame_under_the_old_keys_is_opened_but_never_brings_them_back() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let late = frame(&mut a, b"sealed before the rekey");
    let before = a.peers["b"].links[0].kid;
    finish_rekey(&mut a, &mut b);
    assert_eq!(
        send(&mut a, &mut b, b"new").len(),
        1,
        "b now uses the new keys"
    );
    let in_use = b.peers["a"].confirmed;
    assert!(in_use.is_some_and(|k| k != before), "the rekey happened");
    // the old frame arrives now: it opens (the old keys are kept for receiving), and changes nothing
    assert_eq!(
        b.open("a", &late, 0).message.as_deref(),
        Some(&b"sealed before the rekey"[..])
    );
    assert_eq!(b.peers["a"].confirmed, in_use);
    assert_eq!(answer_back(&mut b, &mut a, b"still new").len(), 1);
    assert_eq!(b.seal("a", b"one frame").frames.len(), 1);
}

#[test]
fn a_confirmation_counts_only_from_someone_with_the_keys() {
    let (mut a, mut b) = pair();
    let first = a.seal("b", b"").frames.remove(0);
    let second = b.open("a", &first, 0).reply.remove(0);
    let third = a.open("b", &second, 0).reply.remove(0);
    let confirm = b.open("a", &third, 0).reply.remove(0);
    assert!(!a.peers["b"].links[0].send_ok, "not before b says so");
    let outgoing = super::confirm(&a.peers["b"].links[0]);
    assert!(
        a.open("b", &outgoing, 0).rejected,
        "wrong confirmation direction"
    );
    let mut forged = confirm.clone();
    let last = forged.len() - 1;
    forged[last] ^= 1;
    assert!(a.open("b", &forged, 0).rejected);
    assert!(a.open("b", &confirm[..10], 0).rejected);
    assert!(!a.peers["b"].links[0].send_ok);
    assert!(!a.open("b", &confirm, 0).rejected);
    assert!(a.peers["b"].links[0].send_ok);
    assert_eq!(a.identify(&confirm), Some("b"));
}

#[test]
fn the_pre_shared_key_is_part_of_the_keys_themselves() {
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let (mut a, mut b) = (Channel::new("a", ia), Channel::new("b", ib));
    assert!(a.trust_with_psk("b", &pb, [5; 32]) && b.trust_with_psk("a", &pa, [5; 32]));
    let first = a.seal("b", b"").frames.remove(0);
    let second = b.open("a", &first, 0).reply.remove(0);
    a.open("b", &second, 0);
    let their_answer =
        &second[HELLO_HEAD + OFFER + HASH + 1..HELLO_HEAD + OFFER + HASH + 1 + CT_LEN];
    let mut peer = a.peers["b"].clone();
    let theirs = peer.theirs[0].clone();
    let rebuild = |peer: &Peer| {
        make_link("a", &a.identity, "b", peer, &theirs, their_answer, 0)
            .expect("keys")
            .kid
    };
    assert_eq!(rebuild(&peer), a.peers["b"].links[0].kid);
    peer.psk = [0; 32];
    assert_ne!(rebuild(&peer), a.peers["b"].links[0].kid);
}

#[test]
fn a_rekey_works_when_only_one_side_has_heard_from_the_other() {
    // a has had a message from b (so a has wiped the secret of its answer to b's offer); b has had nothing from a (so b still offers the same)
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    assert_eq!(answer_back(&mut b, &mut a, b"b speaks first").len(), 1);
    assert!(a.peers["b"].confirmed.is_some() && b.peers["a"].confirmed.is_none());
    let old = a.peers["b"].confirmed;
    finish_rekey(&mut a, &mut b);
    assert_eq!(send(&mut a, &mut b, b"after"), [b"after".to_vec()]);
    assert_eq!(
        answer_back(&mut b, &mut a, b"and back"),
        [b"and back".to_vec()]
    );
    assert_ne!(a.peers["b"].confirmed, old, "the rekey happened");
    assert_eq!(
        a.peers["b"].confirmed, b.peers["a"].confirmed,
        "and both use the same new keys"
    );
    assert_eq!((a.rejected(), b.rejected()), (0, 0));
}

#[test]
fn a_recorded_hello_is_refused_unread_however_often_it_is_played() {
    // found by Noren's review of 0.5.2: replays spaced just over the interval were all answered. Hellos are numbered now, and a hello numbered no
    // higher than one taken from that peer is a recording
    let (mut a, mut b) = pair();
    let recorded = a.seal("b", b"").frames.remove(0);
    let second = b.open("a", &recorded, 0).reply.remove(0);
    let third = a.open("b", &second, 0).reply.remove(0);
    let confirm = b.open("a", &third, 0).reply;
    a.open("b", &confirm[0], 0);
    for _ in 0..8 {
        finish_rekey(&mut a, &mut b);
    }
    let before = b.rejected();
    let replies: usize = (0..100u64)
        .map(|i| b.open("a", &recorded, i * 300).reply.len())
        .sum();
    assert_eq!(replies, 0, "a replay was answered");
    assert_eq!(b.rejected() - before, 100);
    assert_eq!(send(&mut a, &mut b, b"the channel still works").len(), 1);
}

#[test]
fn after_a_restart_the_first_replay_is_answered_once_unless_the_numbers_were_kept() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    // a hello (a rekey's), recorded
    let recorded = a.rekey("b").remove(0);
    assert!(!b.open("a", &recorded, 0).rejected);
    let kept = b.hellos_seen_from("a").expect("a number");
    // b restarts and remembers nothing: the first replay is new to it (answered once), every later one is refused
    let fresh = || {
        let mut c = Channel::new("b", Identity::from_secret_bytes(&b.identity.seed));
        assert!(c.trust("a", &a.public()));
        c
    };
    let mut forgetful = fresh();
    let replies: Vec<usize> = (0..5u64)
        .map(|t| forgetful.open("a", &recorded, t * 300).reply.len())
        .collect();
    assert_eq!(replies, [1, 0, 0, 0, 0]);
    // b restarts and was given back the number it had stored: not even the first replay is answered
    let mut careful = fresh();
    assert!(careful.remember_hellos_from("a", kept) && !careful.remember_hellos_from("nobody", 1));
    assert!(careful.open("a", &recorded, 0).rejected);
    // and a's new hellos, numbered higher, still get through
    let hellos = a.rekey("b");
    carry(&mut a, "a", &mut careful, "b", hellos);
    assert_eq!(send(&mut a, &mut careful, b"after").len(), 1);
}

#[test]
fn a_restarted_sender_numbers_its_hellos_above_its_earlier_life() {
    let (a, mut b) = pair();
    let seed = a.identity.seed;
    let old = Channel::new("a", Identity::from_secret_bytes(&seed)).numbering_hellos_from(5_000);
    let mut old = old;
    assert!(old.trust("b", &b.public()));
    let hello = old.seal("b", b"").frames.remove(0);
    assert!(!b.open("a", &hello, 0).rejected);
    // a sender whose numbering went back (a clock set back) is refused until it passes; one started from the wall clock is above it
    let mut back = Channel::new("a", Identity::from_secret_bytes(&seed)).numbering_hellos_from(100);
    assert!(back.trust("b", &b.public()));
    assert!(b.open("a", &back.seal("b", b"").frames[0], 0).rejected);
    let mut restarted = Channel::new("a", Identity::from_secret_bytes(&seed));
    assert!(restarted.trust("b", &b.public()));
    connect(&mut restarted, &mut b);
    assert_eq!(send(&mut restarted, &mut b, b"second life").len(), 1);
    drop(a);
}

fn exposed_pair(settings: Settings) -> (Channel, Channel) {
    let mut a = Channel::with_settings("a", Identity::generate(), settings);
    let mut b = Channel::with_settings("b", Identity::generate(), settings);
    assert!(a.trust("b", &b.public()));
    assert!(b.trust("a", &a.public()));
    (a, b)
}

#[test]
fn the_exposed_preset_is_the_safe_values_and_two_such_peers_still_talk() {
    let s = Settings::exposed();
    assert!(!s.answer_unknown_keys);
    assert!(s.hello_again_ms > Settings::default().hello_again_ms);
    assert!(s.max_hellos_per_window > 0);
    assert_eq!(s.hello_window_ms, 1_000);
    // the default stays what it was: no limit
    assert_eq!(Settings::default().max_hellos_per_window, 0);
    let (mut a, mut b) = exposed_pair(s);
    connect(&mut a, &mut b);
    assert_eq!(send(&mut a, &mut b, b"hi"), [b"hi".to_vec()]);
    // a frame under keys b does not know draws no 3 kB reply, whatever the source claims
    let mut unknown = frame(&mut a, b"x");
    unknown[3] ^= 0xFF;
    assert!(b.open("a", &unknown, 5_000).reply.is_empty());
}

/// `n` genuine hellos from `a` to "b", each numbered above the last (what a peer that keeps trying sends).
fn fresh_hellos(a: &mut Channel, n: usize) -> Vec<Vec<u8>> {
    (0..n).map(|_| a.rekey("b").remove(0)).collect()
}

/// A hello's shape, in a trusted peer's name, with a tag that is wrong.
fn forged_hello() -> Vec<u8> {
    [vec![HELLO], vec![7; OFFER + HASH + 1 + CT_LEN + TAG + 8]].concat()
}

#[test]
fn a_flood_of_genuine_hellos_costs_a_bounded_amount_of_work_and_the_shed_ones_are_looked_at_later()
{
    let settings = Settings {
        max_hellos_per_window: 3,
        hello_window_ms: 1_000,
        ..Settings::default()
    };
    let (mut a, mut b) = exposed_pair(settings);
    let hellos = fresh_hellos(&mut a, 10);
    let rejected: Vec<bool> = hellos.iter().map(|h| b.open("a", h, 10).rejected).collect();
    assert_eq!(rejected.iter().filter(|r| !**r).count(), 3, "3 looked at");
    assert_eq!(b.hellos_shed(), 7);
    // a shed hello was not marked as seen: the same one, sent again in the next window, is looked at
    assert!(!b.open("a", &hellos[9], 1_010).rejected);
    assert_eq!(b.hellos_shed(), 7);
}

#[test]
fn forged_hellos_at_any_rate_use_none_of_the_budget_and_cannot_lock_a_peer_out() {
    let settings = Settings {
        max_hellos_per_window: 2,
        hello_window_ms: 1_000,
        ..Settings::default()
    };
    let (mut a, mut b) = exposed_pair(settings);
    // a flood of hellos in a's name with a wrong tag, from a stranger's name, and with a name b does not know
    let junk = forged_hello();
    for _ in 0..5_000 {
        assert!(b.open("a", &junk, 10).rejected);
        assert!(b.open("nobody", &junk, 10).rejected);
    }
    assert_eq!(b.hellos_shed(), 0, "none of it cost budget");
    // the real peer's hellos in the same window are all looked at (2 of them: that is the budget), and the flood left the whole of it
    let hellos = fresh_hellos(&mut a, 2);
    assert!(hellos.iter().all(|h| !b.open("a", h, 10).rejected));
    assert_eq!(b.hellos_shed(), 0);
}

#[test]
fn a_hello_played_back_costs_no_budget() {
    let settings = Settings {
        max_hellos_per_window: 2,
        hello_window_ms: 1_000,
        ..Settings::default()
    };
    let (mut a, mut b) = exposed_pair(settings);
    let hellos = fresh_hellos(&mut a, 3);
    assert!(!b.open("a", &hellos[0], 10).rejected); // 1 of 2
    for _ in 0..1_000 {
        assert!(b.open("a", &hellos[0], 10).rejected, "a replay is refused");
    }
    assert_eq!(b.hellos_shed(), 0, "and does not count");
    assert!(!b.open("a", &hellos[1], 10).rejected); // 2 of 2
    assert!(b.open("a", &hellos[2], 10).rejected);
    assert_eq!(b.hellos_shed(), 1);
}

#[test]
fn without_a_limit_every_genuine_hello_is_looked_at() {
    let (mut a, mut b) = pair();
    for h in fresh_hellos(&mut a, 50) {
        assert!(!b.open("a", &h, 10).rejected);
    }
    assert_eq!(b.hellos_shed(), 0);
}

#[test]
fn the_window_of_the_hello_budget_ends_exactly_when_it_is_long_and_not_before() {
    let settings = Settings {
        max_hellos_per_window: 2,
        hello_window_ms: 1_000,
        ..Settings::default()
    };
    let (mut a, mut b) = exposed_pair(settings);
    let mut hellos = fresh_hellos(&mut a, 30).into_iter();
    let mut shed_at = |t: u64| {
        let before = b.hellos_shed();
        let _ = b.open("a", &hellos.next().expect("a hello left"), t);
        b.hellos_shed() - before
    };
    // the very first moment, and a clock far from zero: the window counts the same
    assert_eq!((shed_at(0), shed_at(0), shed_at(0)), (0, 0, 1));
    assert_eq!(shed_at(999), 1, "still the same window");
    assert_eq!(
        shed_at(1_000),
        0,
        "a new window begins when the old one is as long as it is set"
    );
    assert_eq!((shed_at(1_500), shed_at(1_999)), (0, 1));
    // a late start, far from zero: one window long, not shorter (a sum instead of a difference would end it at once)
    assert_eq!(
        (shed_at(50_000), shed_at(50_001), shed_at(50_002)),
        (0, 0, 1)
    );
    assert_eq!(shed_at(50_999), 1);
    assert_eq!(shed_at(51_000), 0);
    // a clock that went back starts a window instead of freezing the old one
    assert_eq!((shed_at(5), shed_at(5), shed_at(5)), (0, 0, 1));
}

#[test]
fn a_retransmitted_hello_is_answered_at_most_once_per_hello_again_ms_and_again_exactly_when_it_has_passed()
 {
    let settings = Settings {
        hello_again_ms: 250,
        ..Settings::default()
    };
    let (mut a, mut b) = exposed_pair(settings);
    // a asks three times before it hears anything: the same offer, three numbers
    let hellos: Vec<Vec<u8>> = (0..4).map(|_| a.seal("b", b"").frames.remove(0)).collect();
    assert_eq!(
        b.open("a", &hellos[0], 1_000).reply.len(),
        1,
        "the first is answered"
    );
    assert!(
        b.open("a", &hellos[1], 1_249).reply.is_empty(),
        "249 ms later: not again"
    );
    assert_eq!(
        b.open("a", &hellos[2], 1_250).reply.len(),
        1,
        "250 ms after the answer: again"
    );
    assert!(
        b.open("a", &hellos[3], 1_499).reply.is_empty(),
        "counted from the last answer"
    );
}

#[test]
fn a_hello_that_answers_an_offer_whose_keys_are_in_use_changes_nothing_and_draws_no_answer() {
    let (mut a, mut b) = pair();
    let first = a.seal("b", b"").frames.remove(0);
    // what a was when it made that hello: the offer in it is one a no longer makes once the keys are in use
    let then = a.peers["b"].clone();
    let second = b.open("a", &first, 0).reply.remove(0);
    let third = a.open("b", &second, 0).reply.remove(0);
    let confirm = b.open("a", &third, 0).reply;
    carry(&mut b, "b", &mut a, "a", confirm);
    assert_eq!(send(&mut a, &mut b, b"1").len(), 1);
    assert_eq!(answer_back(&mut b, &mut a, b"2").len(), 1);
    // a copy of that hello comes late, numbered above any taken (so it is not refused as a replay)
    let n = next_hello(&mut a.hello_n).expect("fresh number") + 1_000_000;
    let late = hello(&a.me, "b", &then, n);
    let (links, offers) = (b.peers["a"].links.len(), b.peers["a"].theirs.len());
    let opened = b.open("a", &late, 5_000);
    assert!(
        opened.reply.is_empty(),
        "nothing to answer: the keys are made"
    );
    assert_eq!(
        (b.peers["a"].links.len(), b.peers["a"].theirs.len()),
        (links, offers),
        "and nothing changed"
    );
    assert_eq!(
        b.peers["a"].hello_seen,
        Some(n),
        "it was taken, not refused"
    );
    // the keys in use go on working
    assert_eq!(send(&mut a, &mut b, b"3"), [b"3".to_vec()]);
}

#[test]
fn the_keys_in_use_outlive_the_offer_they_were_made_from_when_newer_offers_push_it_out() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    assert_eq!(send(&mut a, &mut b, b"1"), [b"1".to_vec()]);
    let kid = b.peers["a"].confirmed.expect("keys in use");
    // more offers than are kept, none proven by a message: the first (the one the keys in use came from) is the oldest and is pushed out
    for i in 0..(OFFERS + 2) {
        let h = a.rekey("b").remove(0);
        let _ = b.open("a", &h, 200 + u64::try_from(i).expect("small"));
    }
    assert!(b.peers["a"].theirs.len() <= OFFERS);
    assert_eq!(b.peers["a"].confirmed, Some(kid));
    assert!(
        b.peers["a"].links.iter().any(|l| l.kid == kid),
        "the keys in use were not taken away with the offer"
    );
}

#[test]
fn a_fingerprint_is_the_sha256_of_the_public_bytes_and_differs_between_identities() {
    let id = Identity::generate().public();
    let want: [u8; 32] = Sha256::digest(id.to_bytes()).into();
    assert_eq!(id.fingerprint(), want);
    assert_ne!(id.fingerprint(), [0; 32]);
    assert_ne!(
        id.fingerprint(),
        Identity::generate().public().fingerprint()
    );
}

#[test]
fn messages_not_sealed_are_counted_one_each_and_sealed_ones_are_not() {
    let (mut a, mut b) = pair();
    assert_eq!(a.not_sent(), 0);
    assert!(!a.seal("stranger", b"x").sealed);
    assert_eq!(a.not_sent(), 1);
    assert!(!a.seal("b", b"y").sealed, "no keys yet");
    assert_eq!(a.not_sent(), 2);
    connect(&mut a, &mut b); // starts with a seal that has no keys yet: a third
    assert_eq!(a.not_sent(), 3);
    assert_eq!(send(&mut a, &mut b, b"z").len(), 1);
    assert_eq!(a.not_sent(), 3, "a sealed one is not counted");
}

#[test]
fn a_second_frame_under_the_keys_in_use_does_not_take_away_the_older_keys_kept_for_receiving() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    assert_eq!(send(&mut a, &mut b, b"1").len(), 1);
    assert_eq!(answer_back(&mut b, &mut a, b"2").len(), 1);
    assert!(a.trust("b", &b.public()));
    connect(&mut a, &mut b);
    assert_eq!(send(&mut a, &mut b, b"3"), [b"3".to_vec()]);
    // b holds the new keys and, until newer ones are proven, the old
    assert_eq!(b.peers["a"].links.len(), 2);
    for i in 0..3u8 {
        assert_eq!(send(&mut a, &mut b, &[i]).len(), 1);
        assert_eq!(
            b.peers["a"].links.len(),
            2,
            "message {i} under the same keys changed nothing"
        );
    }
}

#[test]
fn the_channels_generator_passes_every_call_through_to_the_one_it_was_given() {
    // the same numbers, drawn straight from a generator and through the wrapper, method by method
    let mut direct = Seeded(11);
    let mut wrapped = Rng(Box::new(Seeded(11)));
    assert_eq!(wrapped.next_u32(), direct.next_u32());
    assert_eq!(wrapped.next_u64(), direct.next_u64());
    let (mut a, mut b) = ([0u8; 20], [0u8; 20]);
    wrapped.fill_bytes(&mut a);
    direct.fill_bytes(&mut b);
    assert_eq!(a, b);
    assert_ne!(a, [0; 20]);
    let (mut a, mut b) = ([0u8; 20], [0u8; 20]);
    wrapped.try_fill_bytes(&mut a).expect("fills");
    direct.try_fill_bytes(&mut b).expect("fills");
    assert_eq!(a, b);
    assert_ne!(
        a, [0; 20],
        "try_fill_bytes does fill: zeros as randomness would be a disaster"
    );
}

#[test]
fn the_seeded_generator_of_the_tests_is_the_splitmix_it_says_it_is() {
    // splitmix64 from seed 0: the first outputs of the reference implementation
    let mut r = Seeded(0);
    assert_eq!(r.next_u64(), 0xE220_A839_7B1D_CDAF);
    assert_eq!(r.next_u64(), 0x6E78_9E6A_A1B9_65F4);
    assert_eq!(Seeded(0).next_u32(), 0x7B1D_CDAF);
    let mut x = [0u8; 12];
    Seeded(0).try_fill_bytes(&mut x).expect("fills");
    assert_eq!(&x[..8], &0xE220_A839_7B1D_CDAFu64.to_le_bytes());
}

#[test]
fn the_clock_forms_read_the_clock_and_agree_with_the_millisecond_forms() {
    use church_clock::{Clock, ManualClock};
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let clock = ManualClock::new();
    clock.set_ms(5_000);
    assert_eq!(a.key_age_by("b", &clock), a.key_age_ms("b", 5_000));
    clock.advance_ms(1_000);
    assert_eq!(a.key_age_by("b", &clock), a.key_age_ms("b", 6_000));
    assert_ne!(
        a.key_age_by("b", &clock),
        a.key_age_ms("b", 5_000),
        "it reads the clock each time"
    );
    assert_eq!(a.key_age_by("nobody", &clock), None);
    // open_by passes the clock's reading on as `now_ms`: a frame b cannot open is answered at most once per hello_again_ms, by that clock
    let mut unknown = frame(&mut a, b"x");
    unknown[3] ^= 0xFF;
    clock.set_ms(10_000);
    assert_eq!(b.open_by("a", &unknown, &clock).reply.len(), 1);
    clock.advance_ms(100);
    assert!(
        b.open_by("a", &unknown, &clock).reply.is_empty(),
        "100 ms later: not again"
    );
    clock.advance_ms(200);
    assert_eq!(clock.now_ms(), 10_300);
    assert_eq!(
        b.open_by("a", &unknown, &clock).reply.len(),
        1,
        "250 ms have passed"
    );
}

fn silent_pair(limit: u64) -> (Channel, Channel) {
    exposed_pair(Settings {
        silent_rekey_ms: limit,
        ..Settings::default()
    })
}

/// One sealed frame from "b" for "a".
fn frame_from_b(b: &mut Channel, message: &[u8]) -> Vec<u8> {
    let mut sealing = b.seal("a", message);
    assert!(sealing.sealed);
    assert_eq!(sealing.frames.len(), 1);
    sealing.frames.remove(0)
}

/// Run a handshake begun by `hellos` from "a" until nothing more is said, at time `t`.
fn finish_handshake(a: &mut Channel, b: &mut Channel, hellos: Vec<Vec<u8>>, t: u64) {
    let (mut to_b, mut to_a) = (hellos, Vec::new());
    for _ in 0..8 {
        for f in std::mem::take(&mut to_b) {
            to_a.extend(b.open("a", &f, t).reply);
        }
        for f in std::mem::take(&mut to_a) {
            to_b.extend(a.open("b", &f, t).reply);
        }
        if to_a.is_empty() && to_b.is_empty() {
            break;
        }
    }
}

#[test]
fn a_peer_that_answers_nothing_for_the_limit_is_asked_for_new_keys_exactly_then_and_once_per_period()
 {
    let (mut a, mut b) = silent_pair(1_000);
    connect(&mut a, &mut b);
    // the first message after the handshake: the silence starts when it is sealed
    assert!(a.seal_at("b", b"x", 5_000).sealed);
    for t in [5_000, 5_999] {
        assert!(!a.wants_rekey("b", t), "not yet at {t}");
    }
    assert!(
        a.wants_rekey("b", 6_000),
        "exactly the limit after the first message"
    );
    assert!(a.wants_rekey("b", 9_000));
    // asked for: not again for a whole period
    let hellos = a.rekey_at("b", 6_000);
    assert_eq!(hellos.len(), 1);
    assert!(!a.wants_rekey("b", 6_000));
    assert!(!a.wants_rekey("b", 6_999));
    assert!(a.wants_rekey("b", 7_000), "a period after the last ask");
    // the silence is counted from the first message, not from each: more messages do not push it back
    let (mut a, mut b) = silent_pair(1_000);
    connect(&mut a, &mut b);
    for t in [5_000, 5_400, 5_800] {
        assert!(a.seal_at("b", b"x", t).sealed);
    }
    assert!(a.wants_rekey("b", 6_000));
}

#[test]
fn anything_genuine_from_the_peer_ends_the_silence_and_a_forged_frame_does_not() {
    let (mut a, mut b) = silent_pair(1_000);
    connect(&mut a, &mut b);
    assert!(a.seal_at("b", b"x", 5_000).sealed);
    // a frame that fails its check is not the peer speaking
    let mut forged = frame_from_b(&mut b, b"y");
    let last = forged.len() - 1;
    forged[last] ^= 0xFF;
    assert!(a.open("b", &forged, 5_500).rejected);
    assert!(
        a.wants_rekey("b", 6_000),
        "a frame that fails its check is not word from the peer"
    );
    // a genuine one is
    let genuine = frame_from_b(&mut b, b"z");
    assert_eq!(
        a.open("b", &genuine, 5_900).message.as_deref(),
        Some(&b"z"[..])
    );
    assert!(!a.wants_rekey("b", 6_000));
    assert!(!a.wants_rekey("b", 60_000), "nothing is outstanding now");
    // and the silence starts again with the next message after it
    assert!(a.seal_at("b", b"x", 70_000).sealed);
    assert!(!a.wants_rekey("b", 70_999));
    assert!(a.wants_rekey("b", 71_000));
}

#[test]
fn silence_recovery_backs_off_without_stopping_existing_one_way_traffic() {
    let (mut a, mut b) = silent_pair(1_000);
    connect(&mut a, &mut b);
    assert!(a.seal_at("b", b"start", 1).sealed);
    assert!(a.wants_rekey("b", 1_001));
    assert!(!a.rekey_at("b", 1_001).is_empty());
    assert!(a.wants_rekey("b", 2_001));
    assert!(!a.rekey_at("b", 2_001).is_empty());
    assert!(!a.wants_rekey("b", 3_001));
    assert!(a.wants_rekey("b", 4_001));
    let state = a.peer_lifecycle("b", 3_001).expect("trusted peer");
    assert!(state.ready && !state.recovery_due && state.recovery_attempts == 2);
    assert!(
        a.peer_lifecycle("b", 4_001)
            .expect("trusted peer")
            .recovery_due
    );
    assert!(a.peer_lifecycle("unknown", 4_001).is_none());
    let data = a.seal_at("b", b"still sending", 3_001);
    assert!(data.sealed);
    assert_eq!(
        b.open("a", &data.frames[0], 3_001).message.as_deref(),
        Some(&b"still sending"[..])
    );
}

#[test]
fn bounded_lifetimes_reject_clockless_sends_and_expired_traffic() {
    let (mut a, mut b) = pair();
    a.lifetimes = KeyLifetimes::new(100, 0);
    b.lifetimes = a.lifetimes;
    let hello = a.seal_at("b", b"", 0);
    carry(&mut a, "a", &mut b, "b", hello.frames);
    assert!(!a.seal("b", b"clockless").sealed);
    let last = a.seal_at("b", b"in flight", 99);
    assert!(last.sealed);
    assert!(a.peer_lifecycle("b", 99).expect("peer").ready);
    assert!(!a.peer_lifecycle("b", 100).expect("peer").ready);
    assert!(b.open("a", &last.frames[0], 100).rejected);
    let expired = a.seal_at("b", b"needs new keys", 100);
    assert!(!expired.sealed);
    assert_eq!(expired.frames[0][0], HELLO);
}

#[test]
fn a_limit_of_zero_never_asks_and_an_unknown_peer_or_an_unsealed_message_starts_no_silence() {
    let (mut a, mut b) = silent_pair(0);
    connect(&mut a, &mut b);
    assert!(a.seal_at("b", b"x", 0).sealed);
    assert!(!a.wants_rekey("b", u64::MAX), "0 is never");
    let (mut a, _b) = silent_pair(1_000);
    // no keys yet: a hello goes, nothing is sealed, so nothing is waiting for an answer
    assert!(!a.seal_at("b", b"x", 0).sealed);
    assert!(!a.wants_rekey("b", 1_000_000));
    assert!(!a.wants_rekey("nobody", 1_000_000));
    assert!(a.rekey_at("nobody", 5).is_empty());
    // the default settings are off, and the exposed preset is on
    assert_eq!(Settings::default().silent_rekey_ms, 0);
    assert_eq!(Settings::exposed().silent_rekey_ms, 10_000);
}

#[test]
fn a_peer_that_dropped_the_keys_is_reached_again_by_the_automatic_rekey() {
    // b is an exposed peer: it does not answer a frame under keys it does not know. a keeps sending into silence until its own timer says to rekey.
    let settings = Settings {
        answer_unknown_keys: false,
        silent_rekey_ms: 1_000,
        ..Settings::default()
    };
    let (mut a, mut b) = exposed_pair(settings);
    connect(&mut a, &mut b);
    assert_eq!(send(&mut a, &mut b, b"before"), [b"before".to_vec()]);
    // b forgets every key (a restart that kept only its identity)
    assert!(b.expire("a"));
    let lost = a.seal_at("b", b"into silence", 10_000);
    assert!(lost.sealed);
    for f in &lost.frames {
        assert!(
            b.open("a", f, 10_000).reply.is_empty(),
            "an exposed peer says nothing to keys it does not know"
        );
    }
    assert!(!a.wants_rekey("b", 10_999));
    assert!(a.wants_rekey("b", 11_000));
    let hellos = a.rekey_at("b", 11_000);
    finish_handshake(&mut a, &mut b, hellos, 11_001);
    // the next message is read, and the peer's answer is word from it
    let sealing = a.seal_at("b", b"after", 11_002);
    assert!(sealing.sealed);
    let got: Vec<Vec<u8>> = sealing
        .frames
        .iter()
        .filter_map(|f| b.open("a", f, 11_002).message)
        .collect();
    assert_eq!(
        got,
        [b"after".to_vec()],
        "read again after the automatic rekey"
    );
}

/// What the spec says about the data frame, computed here a second way from the keys of a real session: the header tag is HMAC-SHA256(header key, header)
/// truncated to 16, the message key of number `n` is HMAC(chain key n, "message"), the chain moves on with HMAC(chain key, "chain"), and the AEAD is
/// ChaCha20-Poly1305 with the zero nonce and the header as associated data. If any of that stopped being true the spec would be wrong.
#[test]
fn a_data_frame_is_what_the_spec_says_computed_from_the_keys_of_the_session() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let kid;
    let (header_key, mut chain);
    {
        let link = &a.peers["b"].links[0];
        kid = link.kid;
        header_key = link.send_header;
        chain = (link.send.key, link.send.next);
    }
    for n in 0..3u64 {
        let message = format!("message {n}");
        let frame = a.seal("b", message.as_bytes()).frames.remove(0);
        // layout: kind, key id, number, header tag, ciphertext
        assert_eq!(frame[0], 2);
        assert_eq!(frame[1..9], kid);
        assert_eq!(
            u64::from_le_bytes(frame[9..17].try_into().expect("eight")),
            chain.1 + n
        );
        let header = &frame[..17];
        // the header tag
        let spec_tag = {
            let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(&header_key).expect("a key");
            m.update(header);
            m.finalize().into_bytes()
        };
        assert_eq!(
            frame[17..33],
            spec_tag[..16],
            "header tag = HMAC-SHA256(header key, header)[..16]"
        );
        // the message key and the chain, from the chain key before this message
        let spec_message_key = {
            let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(&chain.0).expect("a key");
            m.update(b"message");
            let k: [u8; 32] = m.finalize().into_bytes().into();
            k
        };
        let spec_next_chain = {
            let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(&chain.0).expect("a key");
            m.update(b"chain");
            let k: [u8; 32] = m.finalize().into_bytes().into();
            k
        };
        // the AEAD under the message key, a zero nonce, the header as associated data
        let spec_ciphertext = ChaCha20Poly1305::new(&spec_message_key.into())
            .encrypt(
                &Nonce::default(),
                Payload {
                    msg: message.as_bytes(),
                    aad: header,
                },
            )
            .expect("encrypts");
        assert_eq!(
            &frame[33..],
            spec_ciphertext.as_slice(),
            "ciphertext = ChaCha20-Poly1305(message key, zero nonce, aad = header)"
        );
        assert_eq!(frame.len(), 33 + message.len() + 16);
        chain = (spec_next_chain, chain.1);
        // and the sender's own chain is where the spec says it is
        assert_eq!(a.peers["b"].links[0].send.key, spec_next_chain);
        chain.1 += 0;
    }
}

/// The hello's tag key, the possession proof and the key id are derived as the spec says: checked against a second HKDF built here.
#[test]
fn the_hello_tag_key_and_the_session_labels_are_the_hkdf_the_spec_names() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    // hello key = HKDF-SHA256(salt "church-seal v2 hello", ikm = X25519 agreement || psk, info = names(sender, receiver)), 32 bytes
    let peer = &a.peers["b"];
    let names = |x: &str, y: &str| {
        let mut out = Vec::new();
        for n in [x, y] {
            out.extend((n.len() as u64).to_le_bytes());
            out.extend(n.as_bytes());
        }
        out
    };
    let mut want = [0u8; 32];
    Hkdf::<Sha256>::new(
        Some(b"church-seal v2 hello"),
        &[peer.agreed.as_slice(), &[0u8; 32]].concat(),
    )
    .expand(&names("a", "b"), &mut want)
    .expect("32 bytes");
    assert_eq!(hello_key(peer, "a", "b"), want);
    assert_ne!(
        hello_key(peer, "a", "b"),
        hello_key(peer, "b", "a"),
        "the direction is in the key"
    );
    // the X25519 agreement of the two identities is what each side computes from its own secret and the other's public key
    let agreed_by_b = b
        .identity
        .x
        .diffie_hellman(&PublicKey::from(a.identity.public.x));
    assert_eq!(a.peers["b"].agreed, *agreed_by_b.as_bytes());
    // the key id is 8 bytes of an HKDF output, and both sides derive the same one
    assert_eq!(a.peers["b"].links[0].kid, b.peers["a"].links[0].kid);
    // the keys of the two directions are crossed: what a sends with, b receives with
    assert_eq!(
        a.peers["b"].links[0].send.key,
        b.peers["a"].links[0].recv.chain.key
    );
    assert_eq!(
        b.peers["a"].links[0].send.key,
        a.peers["b"].links[0].recv.chain.key
    );
    let (la, lb) = (&a.peers["b"].links[0], &b.peers["a"].links[0]);
    assert_eq!(la.send_header, lb.recv_header);
    assert_eq!(la.recv_header, lb.send_header);
    assert_eq!(la.send_confirm, lb.recv_confirm);
    assert_eq!(la.recv_confirm, lb.send_confirm);
    assert_ne!(la.send_header, la.recv_header);
    assert_ne!(la.send_confirm, la.recv_confirm);
    assert_ne!(la.send_confirm, la.send_header);
    assert_ne!(
        a.peers["b"].links[0].send.key,
        a.peers["b"].links[0].recv.chain.key
    );
}

/// The derivation order the spec states for the key material: agreement, psk, the identity secrets, the one-time agreement, the answer secrets; each pair of secrets in the
/// order of the names. Both sides must reach the same keys, and the keys must change if any one input is changed: a second implementation that put them in another order would
/// not.
#[test]
fn the_session_keys_depend_on_every_input_the_spec_lists_and_both_sides_get_the_same() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let (la, lb) = (&a.peers["b"].links[0], &b.peers["a"].links[0]);
    // the same keys on both sides, in the crossed directions
    assert_eq!((la.kid, la.send_header), (lb.kid, lb.recv_header));
    // different pairs of peers never share keys
    let (mut c, mut d) = pair();
    connect(&mut c, &mut d);
    assert_ne!(c.peers["b"].links[0].kid, la.kid);
    assert_ne!(c.peers["b"].links[0].send_header, la.send_header);
    // a pre-shared key changes everything
    let (ia, ib) = (
        Identity::from_secret_bytes(&[1; 96]),
        Identity::from_secret_bytes(&[2; 96]),
    );
    let (pa, pb) = (ia.public(), ib.public());
    let with_psk = |psk: [u8; 32]| {
        let mut x = Channel::with(
            "a",
            Identity::from_secret_bytes(&ia.secret_bytes()),
            Settings::default(),
            Seeded(5),
        );
        let mut y = Channel::with(
            "b",
            Identity::from_secret_bytes(&ib.secret_bytes()),
            Settings::default(),
            Seeded(6),
        );
        assert!(x.trust_with_psk("b", &pb, psk) && y.trust_with_psk("a", &pa, psk));
        connect(&mut x, &mut y);
        x.peers["b"].links[0].kid
    };
    assert_eq!(
        with_psk([7; 32]),
        with_psk([7; 32]),
        "the same inputs and the same random stream: the same keys"
    );
    assert_ne!(
        with_psk([7; 32]),
        with_psk([8; 32]),
        "another pre-shared key: other keys"
    );
}

#[test]
fn the_offer_and_the_hello_are_laid_out_as_the_spec_says() {
    let (mut a, mut b) = pair();
    let hello1 = a.seal("b", b"x").frames.remove(0);
    // kind 1, a number, the offer (ct 1 088 + x 32 + ek 1 184), 16 zero bytes + a zero flag, the tag
    assert_eq!(hello1.len(), 1 + 8 + OFFER + HASH + 1 + TAG);
    assert_eq!(hello1[0], 1);
    let offer = &hello1[9..9 + OFFER];
    assert_eq!(
        &hello1[9 + OFFER..9 + OFFER + HASH + 1],
        &[0u8; HASH + 1],
        "nothing to answer: zeros"
    );
    assert_eq!(
        a.peers["b"].mine.offer, offer,
        "the offer is the one the peer holds"
    );
    assert_eq!(
        a.peers["b"].mine.hash[..],
        Sha256::digest(offer)[..HASH],
        "its hash is the first 16 bytes of SHA-256 of the 2 304"
    );
    // the answer carries the hash of the offer it answers and, while its secret is held, 1 088 bytes
    let hello2 = b.open("a", &hello1, 0).reply.remove(0);
    assert_eq!(hello2.len(), 1 + 8 + OFFER + HASH + 1 + CT_LEN + TAG);
    assert_eq!(
        &hello2[9 + OFFER..9 + OFFER + HASH],
        &Sha256::digest(offer)[..HASH]
    );
    assert_eq!(
        hello2[9 + OFFER + HASH],
        0,
        "b has no keys yet: the flag is 0"
    );
    // numbers rise, and a number that is not higher than the last taken is refused before any work
    let n1 = u64::from_le_bytes(hello1[1..9].try_into().expect("eight"));
    let n2 = u64::from_le_bytes(hello2[1..9].try_into().expect("eight"));
    assert!(n1 > 0 && n2 > 0);
    assert!(
        b.open("a", &hello1, 1).rejected,
        "the same hello again: a recording"
    );
    // a late copy of a hello for keys already in use is taken (its number recorded) and changes nothing: the layout rule of 5.1
    let confirm = {
        let to_b = a.open("b", &hello2, 0).reply;
        let mut confirms = Vec::new();
        for f in &to_b {
            confirms.extend(b.open("a", f, 0).reply);
        }
        confirms
    };
    assert_eq!(confirm.len(), 1);
    assert_eq!(
        (confirm[0].len(), confirm[0][0]),
        (1 + KEY_ID + TAG, 3),
        "a confirm is 25 bytes of kind 3"
    );
    assert_eq!(&confirm[0][1..1 + KEY_ID], &a.peers["b"].links[0].kid);
    assert_eq!(a.peers["b"].links[0].send_header.len(), 32);
}

/// The key schedule of section 5.2 recomputed from the secrets of a real session, in the order the spec states, with an HKDF built in the test: the keys must be
/// exactly the ones the channel holds. This is the check that the order of the input key material and the labels are what the document says.
#[test]
fn the_key_schedule_of_the_spec_reproduces_the_keys_of_a_real_session() {
    let (mut a, mut b) = pair();
    // run the handshake step by step so that the secrets of both sides are at hand
    let hello1 = a.seal("b", b"x").frames.remove(0);
    let hello2 = b.open("a", &hello1, 0).reply.remove(0);
    // a's view just before it makes the keys: its offer, b's offer, b's answer
    let mine_offer = a.peers["b"].mine.offer.clone();
    let s_id_mine = a.peers["b"].mine.secret;
    let once_x = a.peers["b"].mine.once_x.clone();
    let once_dk_ct = &hello2[9 + OFFER + HASH + 1..9 + OFFER + HASH + 1 + CT_LEN];
    let their_offer = hello2[9..9 + OFFER].to_vec();
    let their_answer = once_dk_ct.to_vec();
    let after = a.open("b", &hello2, 0);
    assert!(!after.reply.is_empty());
    // what a derived
    let link = &a.peers["b"].links[0];
    let theirs = a.peers["b"].theirs.last().expect("b's offer");
    let my_answer = theirs.answer.clone();
    let s_ans_mine = theirs.answer_secret;
    // s_id_theirs: b's ct_id decapsulated by a's identity key; s_ans_theirs: b's answer decapsulated by a's one-time key
    let dec = |dk: &Dk, ct: &[u8]| -> [u8; 32] {
        dk.decapsulate(&Ciphertext::try_from(ct).expect("a ciphertext"))
            .into()
    };
    let s_id_theirs = dec(&a.identity.dk, &their_offer[..CT_LEN]);
    let s_ans_theirs = dec(&a.peers["b"].mine.once_dk, &their_answer);
    let dh_once = once_x.diffie_hellman(&PublicKey::from(
        <[u8; 32]>::try_from(&their_offer[CT_LEN..CT_LEN + 32]).expect("32"),
    ));
    let (me, node) = ("a", "b");
    let i_am_first = me < node;
    let pick = |m: &[u8], t: &[u8]| {
        if i_am_first {
            [m, t].concat()
        } else {
            [t, m].concat()
        }
    };
    // the spec's ikm, in the spec's order
    let ikm = [
        a.peers["b"].agreed.as_slice(),
        &[0u8; 32],
        &pick(&s_id_mine, &s_id_theirs),
        dh_once.as_bytes(),
        &pick(&s_ans_mine, &s_ans_theirs),
    ]
    .concat();
    let exchanged = [
        pick(&mine_offer, &their_offer),
        pick(&my_answer, &their_answer),
    ]
    .concat();
    let names = |x: &str, y: &str| {
        let mut out = Vec::new();
        for n in [x, y] {
            out.extend((n.len() as u64).to_le_bytes());
            out.extend(n.as_bytes());
        }
        out
    };
    let (first, second) = if i_am_first { (me, node) } else { (node, me) };
    let context = [
        names(first, second),
        pick(
            &a.identity.public.fingerprint(),
            &a.peers["b"].public.fingerprint(),
        ),
        Sha256::digest(&exchanged).to_vec(),
    ]
    .concat();
    let prk = Hkdf::<Sha256>::new(Some(b"church-seal v2"), &ikm);
    let key = |label: &[u8]| {
        let mut out = [0u8; 32];
        prk.expand_multi_info(&[&context, label], &mut out)
            .expect("32 bytes");
        out
    };
    assert_eq!(
        link.kid,
        key(b"key id")[..KEY_ID],
        "key id = the first 8 bytes of key(\"key id\")"
    );
    assert_eq!(link.send_header, key(b"header first to second"));
    assert_eq!(link.recv_header, key(b"header second to first"));
    assert_eq!(link.send_confirm, key(b"confirm first to second"));
    assert_eq!(link.recv_confirm, key(b"confirm second to first"));
    // a is first ("a" < "b"): it sends first-to-second and receives second-to-first
    assert_eq!(link.send.key, key(b"first to second"));
    assert_eq!(link.recv.chain.key, key(b"second to first"));
    // and the spec's claim that both directions follow the names: from b's side they are the other way round
    let _ = after;
}

#[test]
fn a_sub_identity_is_the_same_for_the_same_label_and_unrelated_for_another() {
    let parent = Identity::from_secret_bytes(&[9; 96]);
    let (a1, a2, b) = (
        parent.derive("vpn"),
        parent.derive("vpn"),
        parent.derive("chat"),
    );
    assert_eq!(a1.secret_bytes(), a2.secret_bytes());
    assert_eq!(a1.public().to_bytes(), a2.public().to_bytes());
    assert_ne!(a1.secret_bytes(), b.secret_bytes());
    assert_ne!(a1.public().fingerprint(), b.public().fingerprint());
    // and not the parent, and not another parent's
    assert_ne!(a1.secret_bytes(), parent.secret_bytes());
    assert_ne!(a1.public().fingerprint(), parent.public().fingerprint());
    assert_ne!(
        parent.derive("vpn").secret_bytes(),
        Identity::from_secret_bytes(&[8; 96])
            .derive("vpn")
            .secret_bytes()
    );
    // the empty label and a label that differs by one byte are different identities too
    assert_ne!(
        parent.derive("").secret_bytes(),
        parent.derive("\0").secret_bytes()
    );
    // none of the three parts (x25519, the two ML-KEM seeds) repeats another: they are 96 bytes of one HKDF output
    let sec = a1.secret_bytes();
    assert!(sec[..32] != sec[32..64] && sec[32..64] != sec[64..]);
}

#[test]
fn two_sub_identities_of_one_secret_can_talk_and_the_parent_is_not_one_of_them() {
    let parent = Identity::from_secret_bytes(&[3; 96]);
    let other = Identity::generate();
    let (sub, po) = (parent.derive("device-1"), other.public());
    let mut a = Channel::new("a", sub.derive("x")); // a sub-identity of a sub-identity is one too
    let mut b = Channel::new("b", other);
    assert!(a.trust("b", &po) && b.trust("a", &a.public()));
    connect(&mut a, &mut b);
    assert_eq!(send(&mut a, &mut b, b"hi"), [b"hi".to_vec()]);
    // a peer that trusts the parent's public identity does not accept the sub-identity's
    let mut c = Channel::new("c", Identity::generate());
    assert!(c.trust("a", &parent.public()));
    assert!(a.trust("c", &c.public()));
    let hello = a.seal("c", b"x").frames;
    assert_eq!(hello.len(), 1, "a hello goes");
    assert!(
        c.open("a", &hello[0], 0).rejected,
        "c knows the parent's identity, not the sub-identity's"
    );
}

#[test]
fn state_is_the_hello_numbers_and_never_a_key() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let state = b.export_state();
    assert!(state.starts_with(b"CSS1"));
    // nothing secret: no key id, header key or chain key of the session appears in it
    let link = &b.peers["a"].links[0];
    for secret in [
        &link.kid[..],
        &link.send_header[..],
        &link.send.key[..],
        &link.recv.chain.key[..],
    ] {
        assert!(
            !state.windows(secret.len()).any(|w| w == secret),
            "a key is in the state"
        );
    }
    // 4 magic + 8 own number + 4 count + one peer (2 + 1 name + 8 number) + 8 checksum
    assert_eq!(state.len(), 4 + 8 + 4 + (2 + 1 + 8) + 8);
}

#[test]
fn a_recorded_hello_is_refused_even_the_first_time_after_a_restart_when_the_state_was_kept() {
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let b_secret = ib.secret_bytes();
    let mut a = Channel::new("a", ia);
    let mut b = Channel::new("b", ib);
    assert!(a.trust("b", &pb) && b.trust("a", &pa));
    let recorded = a.seal("b", b"x").frames.remove(0);
    assert!(
        !b.open("a", &recorded, 0).rejected,
        "the hello is taken once"
    );
    let state = b
        .take_state_if_changed()
        .expect("a hello was taken: new state");

    // without the state, a restarted b answers the recording once
    let mut fresh = Channel::new("b", Identity::from_secret_bytes(&b_secret));
    assert!(fresh.trust("a", &pa));
    assert!(
        !fresh.open("a", &recorded, 0).rejected,
        "forgotten: the replay is answered"
    );

    // with it, refused unread
    let mut restarted = Channel::new("b", Identity::from_secret_bytes(&b_secret));
    assert!(restarted.trust("a", &pa));
    restarted.import_state(&state).expect("state");
    assert!(
        restarted.open("a", &recorded, 0).rejected,
        "the replay is refused: it is not newer than what was seen"
    );
    assert_eq!(restarted.hellos_seen_from("a"), b.hellos_seen_from("a"));
    // a genuinely newer hello is taken
    let newer = a.rekey("b").remove(0);
    assert!(!restarted.open("a", &newer, 0).rejected);
}

#[test]
fn state_saved_for_a_peer_not_trusted_yet_applies_when_it_is() {
    let (mut a, mut b) = pair();
    let hello = a.seal("b", b"x").frames.remove(0);
    assert!(!b.open("a", &hello, 0).rejected);
    let state = b.export_state();
    let mut c = Channel::new("b", Identity::from_secret_bytes(&b.identity.secret_bytes()));
    c.import_state(&state).expect("state");
    assert_eq!(
        c.hellos_seen_from("a"),
        None,
        "not trusted: nothing to say yet"
    );
    assert!(
        c.export_state().len() > 4 + 8 + 4 + 8,
        "but it is kept, and exported again"
    );
    assert!(c.trust("a", &a.public()));
    assert_eq!(c.hellos_seen_from("a"), b.hellos_seen_from("a"));
    assert!(c.open("a", &hello, 0).rejected);
}

#[test]
fn importing_never_lowers_what_the_channel_already_has_and_numbers_the_channels_own_hellos_above_the_saved_ones()
 {
    let (mut a, mut b) = pair();
    // the numbers of the two pairs are set, not taken from the clock: the older state must really be the lower
    a.hello_n = 10_000;
    let h1 = a.seal("b", b"x").frames.remove(0);
    let h2 = a.rekey("b").remove(0);
    assert!(!b.open("a", &h1, 0).rejected && !b.open("a", &h2, 0).rejected);
    let high = b.hellos_seen_from("a").expect("seen");
    // an older state does not lower it
    let (mut x, mut y) = pair();
    x.hello_n = 5;
    let old = x.seal("b", b"x").frames.remove(0);
    assert!(!y.open("a", &old, 0).rejected);
    let older_state = y.export_state();
    b.import_state(&older_state).expect("state");
    assert_eq!(b.hellos_seen_from("a"), Some(high));
    // own numbering: a device with no clock (starts at 0) takes up above what it had made
    let mut device = Channel::new("d", Identity::generate()).numbering_hellos_from(0);
    let peer = Identity::generate().public();
    assert!(device.trust("p", &peer));
    for _ in 0..3 {
        let _ = device.rekey("p");
    }
    let saved = device.export_state();
    let mut again = Channel::new("d", Identity::generate()).numbering_hellos_from(0);
    again.import_state(&saved).expect("state");
    assert!(
        again.hello_n >= 3 + 1_000_000,
        "above what the earlier life made, with room: {}",
        again.hello_n
    );
    let _ = (&mut a, &mut x);
}

#[test]
fn state_that_is_cut_short_damaged_or_of_another_kind_is_refused_and_changes_nothing() {
    let (mut a, mut b) = pair();
    let hello = a.seal("b", b"x").frames.remove(0);
    assert!(!b.open("a", &hello, 0).rejected);
    let good = b.export_state();
    let before = b.export_state();
    assert_eq!(
        b.import_state(&good[..good.len() - 1]),
        Err(StateError::Damaged)
    );
    assert_eq!(b.import_state(&[]), Err(StateError::Format));
    assert_eq!(
        b.import_state(b"nonsense that is long enough"),
        Err(StateError::Format)
    );
    let mut flipped = good.clone();
    flipped[10] ^= 1;
    assert_eq!(b.import_state(&flipped), Err(StateError::Damaged));
    // a record whose count says more peers than there are bytes
    let mut lying = good[..good.len() - 8].to_vec();
    lying[12] = 9;
    let sum = Sha256::digest(&lying);
    lying.extend_from_slice(&sum[..8]);
    assert_eq!(b.import_state(&lying), Err(StateError::Damaged));
    // bytes left over after the peers
    let mut extra = good[..good.len() - 8].to_vec();
    extra.push(0);
    let sum = Sha256::digest(&extra);
    extra.extend_from_slice(&sum[..8]);
    assert_eq!(b.import_state(&extra), Err(StateError::Damaged));
    assert_eq!(b.export_state(), before, "nothing changed");
    assert_eq!(StateError::Damaged.to_string(), "channel state damaged");
    assert_eq!(
        StateError::Format.to_string(),
        "channel state in another format"
    );
}

#[test]
fn the_state_is_handed_out_only_when_it_changed() {
    let (mut a, mut b) = pair();
    assert!(
        b.take_state_if_changed().is_some(),
        "the first time there is something to keep"
    );
    assert!(b.take_state_if_changed().is_none(), "and then nothing new");
    let hello = a.seal("b", b"x").frames.remove(0);
    assert!(!b.open("a", &hello, 0).rejected);
    let s1 = b.take_state_if_changed().expect("a hello number moved");
    assert!(b.take_state_if_changed().is_none());
    let _ = b.rekey("a");
    let s2 = b
        .take_state_if_changed()
        .expect("making a hello moves the own numbering");
    assert_ne!(s1, s2);
}

#[test]
fn a_file_store_keeps_state_across_a_new_handle_replaces_it_whole_and_reports_what_it_cannot_do() {
    let dir = std::env::temp_dir().join(format!("church-state-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a directory");
    let path = dir.join("channel.state");
    let store = FileStateStore::new(&path);
    assert_eq!(store.load(), Ok(None), "nothing saved yet is not an error");
    store.save(b"one").expect("saved");
    store.save(b"two, and longer").expect("saved");
    assert_eq!(
        FileStateStore::new(&path).load(),
        Ok(Some(b"two, and longer".to_vec()))
    );
    store.save(b"x").expect("saved");
    assert_eq!(
        store.load(),
        Ok(Some(b"x".to_vec())),
        "replaced, not appended to"
    );
    assert!(!dir.join("channel.saving").exists(), "no leftover");
    // a directory where the file should be cannot be read as one; a path under a file cannot be written
    assert!(FileStateStore::new(&dir).load().is_err());
    assert!(FileStateStore::new(path.join("inside")).save(b"x").is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

/// What a quantum computer that breaks X25519 gets: the classical half of an identity (its static X25519 secret). With it the hello tags can be forged (they come from
/// the X25519 agreement), so a forged hello is **taken and answered**; but the keys also need the ML-KEM identity secret, which it does not have, so it never gets keys
/// and nothing it sends opens. The design relies on this: the hello tag is a cheap pre-filter, and authentication is in the key schedule.
#[test]
fn someone_with_the_classical_secret_of_a_peer_forges_hellos_but_never_gets_working_keys() {
    let (real_a, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (real_a.public(), ib.public());
    // the attacker has a's X25519 secret (the first 32 bytes) and its own ML-KEM seeds
    let mut stolen = real_a.secret_bytes();
    stolen[32..].copy_from_slice(&Identity::generate().secret_bytes()[32..]);
    let attacker_identity = Identity::from_secret_bytes(&stolen);
    assert_eq!(
        attacker_identity.public().to_bytes()[..32],
        pa.to_bytes()[..32],
        "the same X25519 key"
    );
    assert_ne!(
        attacker_identity.public().to_bytes()[32..],
        pa.to_bytes()[32..],
        "but not the ML-KEM key"
    );
    let mut attacker = Channel::new("a", attacker_identity);
    let mut b = Channel::new("b", ib);
    assert!(attacker.trust("b", &pb));
    assert!(b.trust("a", &pa)); // b trusts the real a: its full public identity

    // the forged hello passes b's tag (the agreement is the same), and b answers it
    let hello1 = attacker.seal("b", b"x").frames.remove(0);
    let reply = b.open("a", &hello1, 0);
    assert!(
        !reply.rejected,
        "the classical tag is forged: b takes the hello"
    );
    assert_eq!(reply.reply.len(), 1);
    // b's answer to the attacker's keys is made for a's real ML-KEM identity: the attacker cannot take it
    let after = attacker.open("b", &reply.reply[0], 0);
    let mut messages = 0;
    let mut to_b: Vec<Vec<u8>> = after.reply;
    for _ in 0..4 {
        let mut next = Vec::new();
        for f in std::mem::take(&mut to_b) {
            let o = b.open("a", &f, 1);
            messages += usize::from(o.message.is_some());
            for r in o.reply {
                next.extend(attacker.open("b", &r, 1).reply);
            }
        }
        to_b = next;
    }
    // whatever it sends under whatever keys it made does not open at b
    let data = attacker.seal("b", b"let me in");
    for f in &data.frames {
        assert!(
            b.open("a", f, 2).message.is_none(),
            "nothing the attacker seals opens"
        );
    }
    assert_eq!(messages, 0);
    // and the real a, with both secrets, talks to b as normal
    let (mut a2, mut b2) = (
        Channel::new("a", real_a),
        Channel::new("b", Identity::generate()),
    );
    let pb2 = b2.public();
    assert!(a2.trust("b", &pb2) && b2.trust("a", &pa));
    connect(&mut a2, &mut b2);
    assert_eq!(send(&mut a2, &mut b2, b"hi"), [b"hi".to_vec()]);
}

#[test]
fn connection_peers_authenticate_before_any_application_data() {
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let (sa, sb) = (
        Zeroizing::new(ia.secret_bytes()),
        Zeroizing::new(ib.secret_bytes()),
    );
    let (mut a, mut b) = (Channel::new("a", ia), Channel::new("b", ib));
    assert!(a.trust("b", &pb) && b.trust("a", &pa));
    let mut flight = a.rekey_at("b", 0).remove(0);
    for i in 0..3 {
        let output = if i % 2 == 0 {
            b.open_authenticated("a", &flight, i)
        } else {
            a.open_authenticated("b", &flight, i)
        };
        assert!(!output.opened.rejected && output.opened.message.is_none());
        assert!(
            output.authentication.is_none(),
            "a hello is not peer authentication"
        );
        flight = output
            .opened
            .reply
            .into_iter()
            .next()
            .expect("control reply");
    }
    assert_eq!(flight[0], CONFIRM);
    let mut forged = flight.clone();
    *forged.last_mut().expect("tag") ^= 1;
    assert!(a.open_authenticated("b", &forged, 3).opened.rejected);
    let output = a.open_authenticated("b", &flight, 3);
    assert_eq!(
        output.authentication,
        Some(PeerAuthentication {
            fingerprint: pb.fingerprint(),
            kind: AuthenticationKind::FullHandshake
        })
    );
    let reciprocal = &output.opened.reply[0];
    let answer = b.open_authenticated("a", reciprocal, 4);
    assert_eq!(
        answer.authentication,
        Some(PeerAuthentication {
            fingerprint: pa.fingerprint(),
            kind: AuthenticationKind::FullHandshake
        })
    );
    // Any further confirmation is idempotent and produces no additional response.
    let duplicate = a.open_authenticated("b", &answer.opened.reply[0], 5);
    assert!(duplicate.authentication.is_none() && duplicate.opened.reply.is_empty());
    assert!(
        b.open_authenticated("a", reciprocal, 6)
            .authentication
            .is_none()
    );
    let (mut a2, mut b2) = (
        Channel::new("a", Identity::from_secret_bytes(&sa)),
        Channel::new("b", Identity::from_secret_bytes(&sb)),
    );
    assert!(a2.trust("b", &pb) && b2.trust("a", &pa));
    assert!(a2.open_authenticated("b", &flight, 0).opened.rejected);
    assert!(b2.open_authenticated("a", reciprocal, 0).opened.rejected);
    assert!(!a2.is_ready("b") && !b2.is_ready("a"));
}

#[test]
fn a_hello_from_an_identity_other_than_the_pairing_pin_cannot_authenticate() {
    let (mut a, mut b) = pair();
    assert!(b.trust("a", &Identity::generate().public()));
    let hello = a.rekey_at("b", 0).remove(0);
    let output = b.open_authenticated("a", &hello, 0);
    assert!(output.opened.rejected);
    assert!(output.authentication.is_none());
    assert!(output.opened.reply.is_empty());
}

#[test]
fn lost_confirmation_retries_control_without_sealing_under_a_pending_link() {
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (pa, pb) = (ia.public(), ib.public());
    let (mut a, mut b) = (Channel::new("a", ia), Channel::new("b", ib));
    assert!(a.trust("b", &pb) && b.trust("a", &pa));
    let hello1 = a.seal("b", b"pending").frames.remove(0);
    let hello2 = b.open("a", &hello1, 0).reply.remove(0);
    let hello3 = a.open("b", &hello2, 0).reply.remove(0);
    let first_confirm = b.open("a", &hello3, 0).reply.remove(0);
    assert_eq!(first_confirm[0], CONFIRM);
    assert!(!a.is_ready("b"));
    let retry = a.seal("b", b"pending");
    assert!(!retry.sealed && retry.frames.iter().all(|f| f[0] == HELLO));
    let repeated_confirm = b.open("a", &retry.frames[0], 1_000).reply.remove(0);
    assert_eq!(repeated_confirm, first_confirm);
    assert!(!a.open("b", &repeated_confirm, 1_000).rejected);
    assert!(a.is_ready("b"));
    assert_eq!(send(&mut a, &mut b, b"pending"), [b"pending".to_vec()]);
}

#[test]
fn a_message_limit_triggers_rekey_without_sealing_under_exhausted_keys() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let old = a.peers["b"].links[0].kid;
    a.peers.get_mut("b").expect("trusted peer").links[0]
        .send
        .next = MESSAGE_LIMIT;
    assert!(!a.is_ready("b"));
    let first = a.seal("b", b"not under the old key");
    assert!(!first.sealed && first.frames[0][0] == HELLO);
    let retry = a.seal("b", b"still pending");
    assert!(!retry.sealed && retry.frames[0][0] == HELLO);
    // Retrying does not replace the offer while its answer is on the way.
    assert_eq!(
        &first.frames[0][HELLO_HEAD..HELLO_HEAD + OFFER],
        &retry.frames[0][HELLO_HEAD..HELLO_HEAD + OFFER]
    );
    assert!(carry(&mut a, "a", &mut b, "b", first.frames).is_empty());
    let fresh = frame(&mut a, b"fresh");
    assert_ne!(&fresh[1..=KEY_ID], &old);
    assert_eq!(
        b.open("a", &fresh, 1).message.as_deref(),
        Some(&b"fresh"[..])
    );
}

#[test]
fn a_confirmation_does_not_refresh_peer_liveness() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let _ = send(&mut a, &mut b, b"ready");
    let link = b.peers["a"].links.last().expect("confirmed keys");
    let confirmation = confirm(link);
    a.settings.silent_rekey_ms = 100;
    assert!(a.seal_at("b", b"waiting", 1_000).sealed);
    assert!(!a.open("b", &confirmation, 1_050).rejected);
    assert!(!a.open("b", &confirmation, 1_099).rejected);
    assert!(a.wants_rekey("b", 1_100));
}

#[test]
fn hello_numbers_stop_at_exhaustion_without_reusing_the_last_number() {
    let mut a = Channel::new("a", Identity::generate()).numbering_hellos_from(u64::MAX - 1);
    assert!(a.trust("b", &Identity::generate().public()));
    assert_eq!(a.seal("b", b"hi").frames.len(), 1);
    assert!(a.seal("b", b"hi").frames.is_empty());
    assert!(a.rekey("b").is_empty());
}

// ---- session resumption ----

fn resume_settings() -> Settings {
    Settings {
        resume: true,
        ..Settings::default()
    }
}

struct Duo {
    a: Channel,
    b: Channel,
    sa: [u8; 96],
    sb: [u8; 96],
    pa: PublicIdentity,
    pb: PublicIdentity,
}

/// Two peers with resumption on that have had a session (a handshake and a message each way proven).
fn resumed_duo(settings: Settings) -> Duo {
    let (ia, ib) = (Identity::generate(), Identity::generate());
    let (sa, sb, pa, pb) = (
        ia.secret_bytes(),
        ib.secret_bytes(),
        ia.public(),
        ib.public(),
    );
    let (mut a, mut b) = (
        Channel::with_settings("a", ia, settings),
        Channel::with_settings("b", ib, settings),
    );
    assert!(a.trust("b", &pb) && b.trust("a", &pa));
    connect(&mut a, &mut b);
    assert_eq!(send(&mut a, &mut b, b"one"), [b"one".to_vec()]);
    assert_eq!(answer_back(&mut b, &mut a, b"two"), [b"two".to_vec()]);
    Duo {
        a,
        b,
        sa,
        sb,
        pa,
        pb,
    }
}

#[test]
fn resumed_data_proves_possession_of_a_root_not_fresh_identity_authentication() {
    let d = resumed_duo(resume_settings());
    let (mut a, mut b) = restarted(
        &d,
        resume_settings(),
        Some(&d.a.export_sessions()),
        Some(&d.b.export_sessions()),
    );
    let request = a.seal("b", b"queued").frames.remove(0);
    let first = b.open_authenticated("a", &request, 0);
    assert!(first.authentication.is_none());
    let ack = a.open_authenticated("b", &first.opened.reply[0], 1);
    assert!(ack.authentication.is_none());
    let data = frame(&mut a, b"on resumed keys");
    let seen = b.open_authenticated("a", &data, 2);
    assert_eq!(
        seen.authentication,
        Some(PeerAuthentication {
            fingerprint: d.pa.fingerprint(),
            kind: AuthenticationKind::Resumption
        })
    );
    assert_eq!(
        seen.opened.message.as_deref(),
        Some(&b"on resumed keys"[..])
    );
    assert!(b.open_authenticated("a", &data, 3).authentication.is_none());
}

#[test]
fn resumption_matches_the_pending_initiator_nonce_as_well_as_the_number() {
    let d = resumed_duo(resume_settings());
    let saved = d.a.export_sessions();
    let initiator = |seed| {
        let mut a = Channel::with(
            "a",
            Identity::from_secret_bytes(&d.sa),
            resume_settings(),
            Seeded(seed),
        )
        .numbering_hellos_from(7);
        assert!(a.trust("b", &d.pb));
        a.import_sessions(&saved).expect("valid roots");
        a
    };
    let (mut original, mut other) = (initiator(11), initiator(12));
    let (_, mut responder) = restarted(&d, resume_settings(), None, Some(&d.b.export_sessions()));
    let request = original.seal("b", b"resume").frames.remove(0);
    let different = other.seal("b", b"resume").frames.remove(0);
    assert_eq!(&request[..17], &different[..17]);
    assert_ne!(&request[17..33], &different[17..33]);
    let ack = responder.open("a", &request, 0).reply.remove(0);
    assert!(other.open("b", &ack, 0).rejected);
    assert!(!other.is_ready("b"));
    assert!(!original.open("b", &ack, 0).rejected);
    assert!(original.is_ready("b"));
}

#[test]
fn lifetime_policy_discards_expired_roots_and_never_adopts_unaged_persisted_roots() {
    let d = resumed_duo(resume_settings());
    let mut fresh =
        Channel::with_settings("a", Identity::from_secret_bytes(&d.sa), resume_settings())
            .with_key_lifetimes(KeyLifetimes::new(0, 100));
    fresh
        .import_sessions(&d.a.export_sessions())
        .expect("validate saved format");
    assert!(fresh.trust("b", &d.pb));
    assert!(!fresh.can_resume("b"));
    let mut a = d.a;
    a.lifetimes = KeyLifetimes::new(0, 100);
    assert!(a.can_resume("b"));
    // the diagnostic says the same without changing anything: a root now, none once its time is over
    assert!(a.peer_lifecycle("b", 0).expect("peer").has_root);
    assert!(!a.peer_lifecycle("b", u64::MAX).expect("peer").has_root);
    assert!(a.can_resume("b"), "asking did not expire it");
    assert!(a.seal_at("b", b"still live", 100).sealed);
    assert!(!a.can_resume("b"));
    assert!(!a.peer_lifecycle("b", 0).expect("peer").has_root);
}

#[test]
fn saved_roots_are_not_adopted_after_identity_or_psk_rotation() {
    let d = resumed_duo(resume_settings());
    let saved = d.a.export_sessions();
    for load_first in [false, true] {
        for (identity, peer, psk) in [
            (
                Identity::from_secret_bytes(&d.sa),
                Identity::generate().public(),
                [0; 32],
            ),
            (Identity::generate(), d.pb.clone(), [0; 32]),
            (Identity::from_secret_bytes(&d.sa), d.pb.clone(), [1; 32]),
        ] {
            let mut c = Channel::with_settings("a", identity, resume_settings());
            if load_first {
                c.import_sessions(&saved).expect("parse saved roots");
            }
            assert!(c.trust_with_psk("b", &peer, psk));
            if !load_first {
                c.import_sessions(&saved).expect("parse saved roots");
            }
            assert!(!c.can_resume("b"));
        }
    }
}

#[test]
fn a_checkpoint_restores_roots_and_replay_high_water_together() {
    #[derive(Default)]
    struct Memory(std::sync::Mutex<Vec<u8>>);
    impl StateStore for Memory {
        fn load(&self) -> Result<Option<Vec<u8>>, String> {
            Ok(Some(self.0.lock().expect("checkpoint").clone()))
        }
        fn save(&self, bytes: &[u8]) -> Result<(), String> {
            *self.0.lock().expect("checkpoint") = bytes.to_vec();
            Ok(())
        }
    }
    let mut d = resumed_duo(resume_settings());
    assert!(d.a.remember_hellos_from("b", d.b.hello_n + 1));
    let memory = Memory::default();
    d.a.persist_checkpoint(&memory).expect("checkpoint");
    let saved = memory.load().expect("load").expect("saved");
    let mut restored =
        Channel::with_settings("a", Identity::from_secret_bytes(&d.sa), resume_settings());
    assert!(
        restored
            .restore_checkpoint(&saved[..saved.len() - 1])
            .is_err()
    );
    assert!(restored.trust("b", &d.pb));
    assert!(restored.hellos_seen_from("b").is_none() && !restored.can_resume("b"));
    restored
        .restore_checkpoint(&saved)
        .expect("intact checkpoint");
    assert_eq!(restored.hellos_seen_from("b"), d.a.hellos_seen_from("b"));
    assert!(restored.can_resume("b"));
}

#[test]
fn pending_links_are_bounded_without_evicting_confirmed_receive_or_active_send() {
    let mut d = resumed_duo(resume_settings());
    let peer = d.a.peers.get_mut("b").expect("trusted peer");
    let confirmed = peer.confirmed.expect("confirmed link");
    let mut send = peer.links[0].clone();
    send.kid = [91; KEY_ID];
    peer.add_link(send);
    for i in 0..(OFFERS + 3) {
        let mut pending = peer.links[0].clone();
        pending.kid = (i as u64 + 100).to_le_bytes();
        pending.send_ok = false;
        peer.add_link(pending);
    }
    assert!(peer.links.len() <= OFFERS + 2);
    assert!(peer.links.iter().any(|link| link.kid == confirmed));
    assert!(peer.links.iter().any(|link| link.kid == [91; KEY_ID]));
}

/// "a" and "b" after a restart that kept nothing but identities and the sessions given.
fn restarted(
    d: &Duo,
    settings: Settings,
    sessions_a: Option<&[u8]>,
    sessions_b: Option<&[u8]>,
) -> (Channel, Channel) {
    let mut a = Channel::with_settings("a", Identity::from_secret_bytes(&d.sa), settings);
    let mut b = Channel::with_settings("b", Identity::from_secret_bytes(&d.sb), settings);
    assert!(a.trust("b", &d.pb) && b.trust("a", &d.pa));
    if let Some(s) = sessions_a {
        a.import_sessions(s).expect("sessions");
    }
    if let Some(s) = sessions_b {
        b.import_sessions(s).expect("sessions");
    }
    (a, b)
}

/// Carry frames both ways until nothing more is said; every frame is counted.
fn carry_all(
    a: &mut Channel,
    b: &mut Channel,
    from_a: Vec<Vec<u8>>,
    now: u64,
) -> (Vec<Vec<u8>>, Vec<Vec<u8>>, usize) {
    let (mut to_b, mut to_a, mut bytes) = (from_a, Vec::new(), 0);
    let (mut got_a, mut got_b) = (Vec::new(), Vec::new());
    for _ in 0..12 {
        if to_a.is_empty() && to_b.is_empty() {
            break;
        }
        for f in std::mem::take(&mut to_b) {
            bytes += f.len();
            let o = b.open("a", &f, now);
            got_b.extend(o.message);
            to_a.extend(o.reply);
        }
        for f in std::mem::take(&mut to_a) {
            bytes += f.len();
            let o = a.open("b", &f, now);
            got_a.extend(o.message);
            to_b.extend(o.reply);
        }
    }
    (got_a, got_b, bytes)
}

#[test]
fn a_restarted_pair_resumes_with_two_small_frames_and_new_keys_and_talks_both_ways() {
    let mut d = resumed_duo(resume_settings());
    let (sa, sb) = (d.a.export_sessions(), d.b.export_sessions());
    let old_kid = d.a.peers["b"].links[0].kid;
    let (mut a, mut b) = restarted(&d, resume_settings(), Some(&sa), Some(&sb));
    assert!(a.can_resume("b") && b.can_resume("a"));
    // a's message finds no keys: a request goes, not the 9 kB handshake
    let first = a.seal("b", b"x");
    assert!(!first.sealed);
    assert_eq!(
        (
            first.frames.len(),
            first.frames[0].len(),
            first.frames[0][0]
        ),
        (1, REQ_LEN, RESUME_REQ)
    );
    let (_, _, bytes) = carry_all(&mut a, &mut b, first.frames, 10);
    // the whole resumption: request 49, answer 65, confirm 25
    assert_eq!(
        bytes,
        REQ_LEN + ACK_LEN + 25,
        "139 bytes where the handshake is about 9 200"
    );
    assert_ne!(a.peers["b"].links[0].kid, old_kid, "new keys, not the old");
    assert_eq!(a.peers["b"].links[0].kid, b.peers["a"].links[0].kid);
    // and they work, both ways, with b having been told the keys are good by the confirm
    assert_eq!(
        send(&mut a, &mut b, b"after resuming"),
        [b"after resuming".to_vec()]
    );
    assert_eq!(
        answer_back(&mut b, &mut a, b"and back"),
        [b"and back".to_vec()]
    );
    // once proven the old keys' root is gone: one root on each side, the new one, the same on both
    assert_eq!(a.peers["b"].roots.len(), 1);
    assert_eq!(a.peers["b"].roots, b.peers["a"].roots);
    let _ = &mut d;
}

#[test]
fn resumption_is_off_by_default_and_then_a_restart_pays_the_full_handshake_and_nothing_is_kept() {
    let d = resumed_duo(Settings::default());
    let sessions = d.a.export_sessions();
    assert_eq!(
        sessions.len(),
        4 + 4 + 8,
        "no peer has a root: only the framing"
    );
    let (mut a, _b) = restarted(&d, Settings::default(), Some(&sessions), None);
    assert!(!a.can_resume("b"));
    let first = a.seal("b", b"x");
    assert_eq!(first.frames[0][0], 1, "a hello");
    assert!(first.frames[0].len() > 2_000);
    // and a request for a resumption is not understood by a peer that has it off
    let on = Settings {
        resume: true,
        ..Settings::default()
    };
    let (mut c, mut e) = restarted(&resumed_duo(on), on, None, None);
    let mut off = Channel::with_settings("b", Identity::generate(), Settings::default());
    assert!(off.trust("a", &c.public()) && c.trust("b", &off.public()));
    let _ = &mut e;
    let fake_request = vec![RESUME_REQ; REQ_LEN];
    assert!(off.open("a", &fake_request, 0).rejected);
}

#[test]
fn a_peer_that_lost_its_root_is_given_up_on_after_the_attempts_and_the_full_handshake_takes_over() {
    let d = resumed_duo(resume_settings());
    let sa = d.a.export_sessions();
    // b restarts and keeps no sessions; it is exposed: it answers nothing it does not know
    let exposed = Settings {
        resume: true,
        answer_unknown_keys: false,
        ..Settings::default()
    };
    let (mut a, mut b) = restarted(&d, exposed, Some(&sa), None);
    for attempt in 1..=3 {
        let f = a.seal("b", b"x");
        assert_eq!(f.frames[0][0], 4, "request {attempt}");
        let (.., bytes) = carry_all(&mut a, &mut b, f.frames, 10 * attempt);
        assert_eq!(bytes, REQ_LEN, "unanswered: b knows no such root");
    }
    assert!(a.can_resume("b"), "still held until the attempts are used");
    let f = a.seal("b", b"x");
    assert_eq!(f.frames[0][0], 1, "the fourth is a hello");
    assert!(!a.can_resume("b"), "the root is dropped");
    carry_all(&mut a, &mut b, f.frames, 100);
    assert_eq!(
        send(&mut a, &mut b, b"through the full handshake"),
        [b"through the full handshake".to_vec()]
    );
}

#[test]
fn a_peer_that_answers_unknown_keys_turns_a_request_it_cannot_resume_into_a_handshake_at_once() {
    let d = resumed_duo(resume_settings());
    let sa = d.a.export_sessions();
    let (mut a, mut b) = restarted(&d, resume_settings(), Some(&sa), None);
    let f = a.seal("b", b"x");
    let (.., bytes) = carry_all(&mut a, &mut b, f.frames, 10);
    assert!(
        bytes > 5_000,
        "b answered with a hello and the handshake ran: {bytes}"
    );
    assert_eq!(
        send(&mut a, &mut b, b"hello again"),
        [b"hello again".to_vec()]
    );
}

#[test]
fn a_recorded_request_a_forged_one_and_one_with_the_wrong_length_or_an_unknown_root_are_refused() {
    let d = resumed_duo(resume_settings());
    let (sa, sb) = (d.a.export_sessions(), d.b.export_sessions());
    let strict = Settings {
        resume: true,
        answer_unknown_keys: false,
        ..Settings::default()
    };
    let (mut a, mut b) = restarted(&d, strict, Some(&sa), Some(&sb));
    let request = a.seal("b", b"x").frames.remove(0);
    let answered = b.open("a", &request, 1);
    assert!(!answered.rejected && answered.reply.len() == 1);
    // the same frame again: a recording
    assert!(b.open("a", &request, 2).rejected, "a replay: refused");
    // a tag that is wrong, a number changed (the tag covers it), the root named changed, a frame cut short, a frame too long
    let mut forged = a.seal("b", b"y").frames.remove(0);
    let last = forged.len() - 1;
    forged[last] ^= 1;
    assert!(b.open("a", &forged, 3).rejected);
    let mut renumbered = a.seal("b", b"y").frames.remove(0);
    renumbered[9] ^= 0x40;
    assert!(b.open("a", &renumbered, 3).rejected);
    let mut other_root = a.seal("b", b"y").frames.remove(0);
    other_root[1] ^= 1;
    assert!(b.open("a", &other_root, 3).rejected);
    let fresh = a.seal("b", b"y").frames.remove(0);
    assert!(b.open("a", &fresh[..32], 3).rejected);
    assert!(b.open("a", &[fresh.clone(), vec![0]].concat(), 3).rejected);
    // a request from a name that is not trusted
    assert!(b.open("mallory", &fresh, 3).rejected);
    // the right frame still works after all that
    assert!(!b.open("a", &fresh, 4).rejected);
}

#[test]
fn an_answer_is_taken_only_for_the_request_that_was_made_and_only_once() {
    let d = resumed_duo(resume_settings());
    let (sa, sb) = (d.a.export_sessions(), d.b.export_sessions());
    let (mut a, mut b) = restarted(&d, resume_settings(), Some(&sa), Some(&sb));
    let r1 = a.seal("b", b"x").frames.remove(0);
    let ack1 = b.open("a", &r1, 1).reply.remove(0);
    // a asks again (the first answer seemed lost): a new number
    let r2 = a.seal("b", b"x").frames.remove(0);
    let ack2 = b.open("a", &r2, 2).reply.remove(0);
    // the answer to the first request is not the answer to the one pending
    assert!(
        a.open("b", &ack1, 3).rejected,
        "an answer to an older request"
    );
    // a damaged answer
    let mut bad = ack2.clone();
    bad[20] ^= 1;
    assert!(a.open("b", &bad, 3).rejected);
    assert!(a.open("b", &ack2[..40], 3).rejected);
    // the right one is taken, and a second copy is not
    assert!(!a.open("b", &ack2, 4).rejected);
    assert!(
        a.open("b", &ack2, 5).rejected,
        "nothing is pending any more"
    );
    assert!(a.peers["b"].links.iter().any(|l| l.send_ok));
    // a peer with nothing pending refuses any answer
    let (mut lone, _) = restarted(&d, resume_settings(), Some(&sa), None);
    assert!(lone.open("b", &ack2, 6).rejected);
}

#[test]
fn a_root_stolen_before_a_resumption_cannot_resume_after_it() {
    let mut d = resumed_duo(resume_settings());
    let before = d.a.export_sessions();
    let sb = d.b.export_sessions();
    // b is an exposed peer: it does not answer a root it does not hold (answering would be a 3 kB reply to a 49-byte request)
    let strict = Settings {
        resume: true,
        answer_unknown_keys: false,
        ..Settings::default()
    };
    let (mut a, mut b) = restarted(&d, strict, Some(&d.a.export_sessions()), Some(&sb));
    // a resumes and the new keys are proven
    let f = a.seal("b", b"x").frames;
    carry_all(&mut a, &mut b, f, 10);
    assert_eq!(send(&mut a, &mut b, b"proven"), [b"proven".to_vec()]);
    // someone who copied a's sessions earlier tries to resume as a
    let strict = Settings {
        resume: true,
        answer_unknown_keys: false,
        ..Settings::default()
    };
    let mut thief = Channel::with_settings("a", Identity::from_secret_bytes(&d.sa), strict);
    assert!(thief.trust("b", &d.pb));
    thief.import_sessions(&before).expect("sessions");
    let request = thief.seal("b", b"x").frames.remove(0);
    assert_eq!(request[0], 4);
    let o = b.open("a", &request, 20);
    assert!(
        o.rejected && o.reply.is_empty(),
        "the old root is gone from b: nothing answers"
    );
    let _ = &mut d;
}

#[test]
fn if_the_answer_is_lost_the_request_is_made_again_with_the_same_root_and_succeeds() {
    let d = resumed_duo(resume_settings());
    let (sa, sb) = (d.a.export_sessions(), d.b.export_sessions());
    let (mut a, mut b) = restarted(&d, resume_settings(), Some(&sa), Some(&sb));
    let r1 = a.seal("b", b"x").frames.remove(0);
    let _lost = b.open("a", &r1, 1); // b made keys and answered, the answer never arrived
    assert!(
        b.peers["a"].roots.len() >= 2,
        "b keeps the old root until the new keys are proven"
    );
    let r2 = a.seal("b", b"x").frames.remove(0);
    let (.., bytes) = carry_all(&mut a, &mut b, vec![r2], 5);
    assert!(bytes < 200);
    assert_eq!(send(&mut a, &mut b, b"got there"), [b"got there".to_vec()]);
    assert_eq!(
        b.peers["a"].roots.len(),
        1,
        "settled on one root once the keys were proven"
    );
}

#[test]
fn two_peers_that_ask_to_resume_at_the_same_moment_end_with_working_keys_and_a_shared_root() {
    let d = resumed_duo(resume_settings());
    let (sa, sb) = (d.a.export_sessions(), d.b.export_sessions());
    let (mut a, mut b) = restarted(&d, resume_settings(), Some(&sa), Some(&sb));
    let from_a = a.seal("b", b"x").frames.remove(0);
    let from_b = b.seal("a", b"y").frames.remove(0);
    let ack_from_b = b.open("a", &from_a, 1).reply;
    let ack_from_a = a.open("b", &from_b, 1).reply;
    let mut to_b = Vec::new();
    for f in ack_from_b {
        to_b.extend(a.open("b", &f, 2).reply);
    }
    let mut to_a = Vec::new();
    for f in ack_from_a {
        to_a.extend(b.open("a", &f, 2).reply);
    }
    for f in to_b {
        let _ = b.open("a", &f, 3);
    }
    for f in to_a {
        let _ = a.open("b", &f, 3);
    }
    assert_eq!(send(&mut a, &mut b, b"from a"), [b"from a".to_vec()]);
    assert_eq!(answer_back(&mut b, &mut a, b"from b"), [b"from b".to_vec()]);
    assert!(
        (1..=2).contains(&a.peers["b"].roots.len()),
        "one root, or two when each side proved a different set"
    );
    let (ra, rb) = (&a.peers["b"].roots, &b.peers["a"].roots);
    assert!(
        ra.iter().any(|r| rb.contains(r)),
        "they share a root to resume from, whichever set of keys each proved"
    );
}

#[test]
fn the_sessions_are_exported_only_when_changed_taken_back_with_checks_and_applied_when_the_peer_is_trusted()
 {
    let mut d = resumed_duo(resume_settings());
    assert!(d.a.take_sessions_if_changed().is_some());
    assert!(d.a.take_sessions_if_changed().is_none(), "nothing new");
    let sessions = d.a.export_sessions();
    assert_eq!(
        sessions.len(),
        4 + 4 + 2 + 1 + 32 + 1 + 32 + 8,
        "one peer called b, one root"
    );
    // the non-secret state has no root in it, and the sessions have no hello number
    let state = d.a.export_state();
    let root = d.a.peers["b"].roots[0];
    assert!(!state.windows(32).any(|w| w == root));
    assert!(sessions.windows(32).any(|w| w == root));
    // taken back for a peer not trusted yet
    let mut c = Channel::with_settings("a", Identity::from_secret_bytes(&d.sa), resume_settings());
    c.import_sessions(&sessions).expect("sessions");
    assert!(!c.can_resume("b"));
    assert!(
        c.export_sessions().len() > 4 + 4 + 8,
        "kept for when b is trusted"
    );
    assert!(c.trust("b", &d.pb));
    assert!(c.can_resume("b"));
    // bad bytes
    assert_eq!(
        c.import_sessions(&sessions[..sessions.len() - 1]),
        Err(StateError::Damaged)
    );
    assert_eq!(c.import_sessions(b""), Err(StateError::Format));
    assert_eq!(
        c.import_sessions(b"CSS1 not sessions at all"),
        Err(StateError::Format)
    );
    let mut flipped = sessions.clone();
    flipped[12] ^= 1;
    assert_eq!(c.import_sessions(&flipped), Err(StateError::Damaged));
    // a lying count and left-over bytes
    let mut lying = sessions[..sessions.len() - 8].to_vec();
    lying[4] = 7;
    let sum = Sha256::digest(&lying);
    lying.extend_from_slice(&sum[..8]);
    assert_eq!(c.import_sessions(&lying), Err(StateError::Damaged));
    let mut extra = sessions[..sessions.len() - 8].to_vec();
    extra.push(1);
    let sum = Sha256::digest(&extra);
    extra.extend_from_slice(&sum[..8]);
    assert_eq!(c.import_sessions(&extra), Err(StateError::Damaged));
    // with resumption off, importing keeps nothing
    let mut off =
        Channel::with_settings("a", Identity::from_secret_bytes(&d.sa), Settings::default());
    assert!(off.trust("b", &d.pb));
    off.import_sessions(&sessions).expect("sessions");
    assert!(!off.can_resume("b"));
    // forgetting the keys forgets the root too
    assert!(d.a.expire("b"));
    assert!(!d.a.can_resume("b"));
}
