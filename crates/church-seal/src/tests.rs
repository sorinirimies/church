//! The channel from the outside (what a user sees), and from the inside (what someone who steals its memory would have).

use super::*;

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
        rejected: 0,
        not_sent: 0,
    }
}

/// Whether `key` opens the sealed `frame`.
fn opens(frame: &[u8], key: &[u8; 32]) -> bool {
    let header = &frame[..1 + KID + 8];
    let nonce = &frame[1 + KID + 8..1 + KID + 8 + NONCE];
    let sealed = &frame[1 + KID + 8 + NONCE + TAG..];
    XChaCha20Poly1305::new(&(*key).into())
        .decrypt(
            XNonce::from_slice(nonce),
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
    let done = b.open("a", &third.reply[0], 0);
    assert!(
        done.reply.is_empty() && !done.rejected,
        "three hellos are enough"
    );
    assert!(a.is_ready("b") && b.is_ready("a"));
    for hello in [&first.frames[0], &second.reply[0], &third.reply[0]] {
        assert!(hello[0] == HELLO && hello.len() < 4_000);
    }

    for n in 0..20u8 {
        let message = format!("the launch code is {n:04}");
        let sealing = a.seal("b", message.as_bytes());
        assert_eq!(sealing.frames.len(), 1);
        let wire = &sealing.frames[0];
        assert_eq!(wire.len(), message.len() + OVERHEAD);
        assert_eq!(OVERHEAD, 81);
        assert!(!String::from_utf8_lossy(wire).contains("launch"));
        assert_eq!(
            carry(&mut a, "a", &mut b, "b", sealing.frames),
            [message.as_bytes()]
        );
        assert_eq!(answer_back(&mut b, &mut a, &[n]), [vec![n]]);
    }
    assert_eq!((a.rejected(), b.rejected()), (0, 0));
    assert!(format!("{a:?}").contains("PublicIdentity(") && a.trusts("b"));
    // an empty message is a message
    assert_eq!(send(&mut a, &mut b, b""), [Vec::<u8>::new()]);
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
    // a jump far ahead: the keys of the last SKIPPED before it are kept, older ones are not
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
    lose(&mut a, MAX_JUMP);
    let last = frame(&mut a, b"far");
    assert!(b.open("a", &last, 0).message.is_some(), "MAX_JUMP ahead");
    // one further than that
    lose(&mut a, MAX_JUMP + 1);
    let last = frame(&mut a, b"too far");
    let opened = b.open("a", &last, 0);
    assert!(opened.rejected && opened.reply.len() == 1 && !b.is_ready("a"));
    carry(&mut b, "b", &mut a, "a", opened.reply);
    assert!(b.is_ready("a"));
    // sealed under the old keys and the new until b's first message shows which it has; b opens it once
    let sealing = a.seal("b", b"after");
    assert_eq!(sealing.frames.len(), 2);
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
    assert!(b.open("a", &third, 0).reply.is_empty());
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
            keys.extend([link.send.key, link.recv.chain.key, link.header]);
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
    let b_offer = part(&second, 1, OFFER);
    let b_answer = part(&second, 1 + OFFER + KID + 1, CT_LEN);
    let a_answer = part(&third, 1 + OFFER + KID + 1, CT_LEN);
    let open_with = |dk: &Dk, ct: &[u8]| -> [u8; 32] {
        let ct = Ciphertext::<MlKem768>::try_from(ct).expect("a ciphertext");
        dk.decapsulate(&ct).expect("decapsulated").into()
    };
    let as_a = stolen(&a);
    let mut peer = as_a.peers["b"].clone();
    // the offer a made then is in the recording; its ciphertext part the thief opens with b's identity
    let a_offer = part(&first, 1, OFFER);
    peer.mine.secret = open_with(&thief_b.identity.dk, &a_offer[..CT_LEN]);
    peer.mine.hash = short(&Sha256::digest(&a_offer));
    peer.mine.offer = a_offer;
    let theirs = Theirs {
        hash: short(&Sha256::digest(&b_offer)),
        offer: b_offer,
        // a's answer went to b's one-time key: opened with whatever b has in memory now
        answer_secret: open_with(&stolen(&b).peers["a"].mine.once_dk, &a_answer),
        answer: a_answer,
        link: None,
    };
    let rebuilt =
        make_link("a", &as_a.identity, "b", &peer, &theirs, &b_answer).expect("some keys");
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
    b.open("a", &third[0], 0);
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
    forged = vec![[vec![HELLO], vec![7; OFFER + KID + 1 + CT_LEN + NONCE + TAG]].concat()];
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
    b.open("a", &third, 0);
    assert_eq!(send(&mut a, &mut b, b"1").len(), 1);
    assert_eq!(answer_back(&mut b, &mut a, b"2").len(), 1);
    let before = a.peers["b"].links[0].kid;
    // copies of the hellos arrive late: the keys they led to are in use, so they are neither refused nor answered
    for (to_b, hello) in [(true, &first), (false, &second), (true, &third)] {
        let opened = if to_b {
            b.open("a", hello, 0)
        } else {
            a.open("b", hello, 0)
        };
        assert!(!opened.rejected && opened.reply.is_empty());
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
    assert_ne!(a.peers["b"].links[0].kid, before);
    assert_eq!((a.peers["b"].links.len(), b.peers["a"].links.len()), (1, 1));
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
    if let Some(bad) = bad_kem {
        // whatever the bytes, trusting it must not panic
        let _ = c.trust("odd", &bad);
    }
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
    let mut key = |n: u64| match receiving.key_for(n) {
        Key::Use(k) => Some(k),
        Key::Gone | Key::TooFar => None,
    };
    for n in [3u64, 0, 2, 1, 10, 599, 400, 598, 343] {
        assert_eq!(key(n), Some(made[n as usize]), "{n}");
    }
    assert_eq!(key(3), None, "used");
    assert_eq!(key(342), None, "more than SKIPPED behind the furthest");
    assert_eq!(key(600 + MAX_JUMP + 1), None, "too far ahead");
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
    let their_answer = &second[1 + OFFER + KID + 1..1 + OFFER + KID + 1 + CT_LEN];
    let mut peer = a.peers["b"].clone();
    let theirs = peer.theirs[0].clone();
    let rebuild = |peer: &Peer| {
        make_link("a", &a.identity, "b", peer, &theirs, their_answer)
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
    let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
    let header_tag = tag(
        &XChaCha20Poly1305::new(&link.header.into()),
        &nonce,
        &header,
    )
    .expect("a tag");
    let forged = [header.as_slice(), &nonce, &header_tag, &[0u8; 40]].concat();
    assert!(b.open("a", &forged, 0).rejected);
    let state = &b.peers["a"].links[0].recv;
    assert_eq!((state.chain.next, state.skipped.len()), (0, 0));
    for (n, f) in frames.iter().enumerate() {
        assert_eq!(b.open("a", f, 0).message, Some(vec![n as u8]));
    }
}
