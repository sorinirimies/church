//! Limits and counters, each checked at its edge: the ones a mutation test showed no other test would notice if they moved.

use super::*;

#[test]
fn the_exposed_preset_limits_the_jump_a_single_frame_may_make() {
    assert_eq!(Settings::exposed().max_jump, 4_096);
    assert!(Settings::exposed().max_jump < Settings::default().max_jump);
}

#[test]
fn a_peer_name_that_the_saved_state_could_not_hold_whole_is_refused() {
    let mut a = channel("a");
    let b = Identity::generate().public();
    let longest = "n".repeat(usize::from(u16::MAX));
    assert!(a.trust(&longest, &b), "the longest name that fits");
    // one byte more: the state would save it cut, and after a restart the hello numbers seen from it would belong to no one
    assert!(!a.trust(&(longest.clone() + "n"), &b));
    assert!(!a.trusts(&(longest.clone() + "n")));
    let saved = a.export_state();
    let mut again = channel("a");
    assert!(again.import_state(&saved).is_ok());
}

#[test]
fn the_roots_kept_for_a_peer_are_the_newest_four_and_one_seen_again_moves_to_the_front() {
    let (mut a, _b) = pair();
    let peer = a.peers.get_mut("b").expect("b");
    peer.roots.clear();
    for n in 1..=5u8 {
        resume::remember(peer, [n; 32]);
    }
    // the oldest is dropped, the newest is first
    assert_eq!(peer.roots, vec![[5; 32], [4; 32], [3; 32], [2; 32]]);
    resume::remember(peer, [3; 32]);
    assert_eq!(peer.roots, vec![[3; 32], [5; 32], [4; 32], [2; 32]]);
}

#[test]
fn every_kind_of_message_not_sealed_is_counted_once() {
    // a clockless seal while key lifetimes are configured
    let (mut a, _b) = pair();
    a.lifetimes = KeyLifetimes::new(1_000, 0);
    assert!(!a.seal("b", b"clockless").sealed);
    assert_eq!(a.not_sent(), 1);

    // keys that the peer has not proven yet: a hello goes again, never the message
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let before = a.not_sent();
    for link in &mut a.peers.get_mut("b").expect("b").links {
        link.send_ok = false;
    }
    let pending = a.seal("b", b"not yet");
    assert!(!pending.sealed && pending.frames[0][0] == HELLO);
    assert_eq!(a.not_sent(), before + 1);

    // the message limit of a set of keys: refused, and counted each time
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let before = a.not_sent();
    let peer = a.peers.get_mut("b").expect("b");
    let link = peer.links.iter_mut().rfind(|l| l.send_ok).expect("keys");
    link.send.next = MESSAGE_LIMIT;
    assert!(!a.seal("b", b"over").sealed);
    assert!(!a.seal("b", b"over again").sealed);
    assert_eq!(a.not_sent(), before + 2);
}

#[test]
fn a_link_at_its_message_limit_or_its_age_is_not_ready_and_a_root_at_its_age_is_gone() {
    let mut d = resumed_duo(resume_settings());
    d.a.lifetimes = KeyLifetimes::new(0, 1_000);
    let peer = d.a.peers.get_mut("b").expect("b");
    peer.roots_since = Some(0);
    let state = |c: &Channel, now| c.peer_lifecycle("b", now).expect("trusted");
    assert!(state(&d.a, 999).ready && state(&d.a, 999).has_root);
    assert!(
        !state(&d.a, 1_000).has_root,
        "a root exactly its lifetime old is expired"
    );
    for link in &mut d.a.peers.get_mut("b").expect("b").links {
        link.send.next = MESSAGE_LIMIT - 1;
    }
    assert!(state(&d.a, 0).ready, "one message left");
    for link in &mut d.a.peers.get_mut("b").expect("b").links {
        link.send.next = MESSAGE_LIMIT;
    }
    assert!(!state(&d.a, 0).ready, "none left");
}

#[test]
fn an_expired_link_takes_its_confirmation_with_it_even_when_a_younger_link_stays() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    assert_eq!(answer_back(&mut b, &mut a, b"proof"), [b"proof".to_vec()]);
    a.lifetimes = KeyLifetimes::new(100, 0);
    let peer = a.peers.get_mut("b").expect("b");
    let confirmed = peer.confirmed.expect("proven keys");
    let mut younger = peer.links[0].clone();
    younger.kid = [7; KEY_ID];
    younger.made_ms = 60;
    younger.send_ok = false;
    peer.links.push(younger);
    a.expire_due("b", 100);
    let peer = &a.peers["b"];
    assert_eq!(peer.links.len(), 1, "only the younger link is left");
    assert_eq!(peer.links[0].kid, [7; KEY_ID]);
    assert_ne!(peer.confirmed, Some(confirmed));
    assert_eq!(peer.confirmed, None, "the younger link was never proven");
    // nothing expired: nothing changes
    let before = a.peers["b"].links.len();
    a.expire_due("b", 101);
    assert_eq!(a.peers["b"].links.len(), before);
}

#[test]
fn pending_links_are_capped_at_the_offers_plus_two_and_the_oldest_pending_goes_first() {
    let mut d = resumed_duo(resume_settings());
    let peer = d.a.peers.get_mut("b").expect("trusted peer");
    let confirmed = peer.confirmed.expect("confirmed link");
    let template = peer.links[0].clone();
    let kid = |i: u64| (i + 100).to_le_bytes();
    // an offer that led to the first pending link, and one that led to a link that stays
    let offer = |link: [u8; KEY_ID]| {
        let mut theirs = Theirs {
            offer: Vec::new(),
            hash: [0; HASH],
            answer: Vec::new(),
            answer_secret: [0; 32],
            live: false,
            link: Some(link),
            link_mine: Some([1; HASH]),
        };
        theirs.live = false;
        theirs
    };
    peer.theirs = vec![offer(kid(0)), offer(kid(5))];
    let total = OFFERS + 4;
    for i in 0..total as u64 {
        let mut pending = template.clone();
        pending.kid = kid(i);
        pending.send_ok = false;
        peer.add_link(pending);
        assert!(peer.links.len() <= OFFERS + 2);
    }
    assert_eq!(peer.links.len(), OFFERS + 2, "full, not fewer");
    assert!(peer.links.iter().any(|link| link.kid == confirmed));
    // the oldest pending links went, the newest stayed
    let kept: Vec<_> = peer
        .links
        .iter()
        .map(|l| l.kid)
        .filter(|k| *k != confirmed)
        .collect();
    let newest: Vec<_> = ((total - (OFFERS + 1)) as u64..total as u64)
        .map(kid)
        .collect();
    assert_eq!(kept, newest);
    // the offer whose link was dropped forgets it; the other keeps its own
    assert_eq!(
        (peer.theirs[0].link, peer.theirs[0].link_mine),
        (None, None)
    );
    assert_eq!(peer.theirs[1].link, Some(kid(5)));
    assert!(peer.theirs[1].link_mine.is_some());
}

/// Sessions in the saved format, with \`counts\` roots for one peer each: checksum and all, so only the count can be wrong.
fn sessions_with_roots(count: u8) -> Vec<u8> {
    let mut out = b"CSR2".to_vec();
    out.extend_from_slice(&1u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(b"b");
    out.extend_from_slice(&[0; 32]);
    out.push(count);
    for i in 0..count {
        out.extend_from_slice(&[i + 1; 32]);
    }
    let sum = Sha256::digest(&out);
    out.extend_from_slice(&sum[..8]);
    out
}

#[test]
fn saved_sessions_hold_one_to_four_roots_a_peer_and_any_other_count_is_damage() {
    let mut c = Channel::with_settings("a", Identity::generate(), resume_settings());
    for good in 1..=4 {
        assert_eq!(
            c.import_sessions(&sessions_with_roots(good)),
            Ok(()),
            "{good} roots"
        );
    }
    for bad in [0, 5, 255] {
        assert_eq!(
            c.import_sessions(&sessions_with_roots(bad)),
            Err(StateError::Damaged),
            "{bad} roots"
        );
    }
}

#[test]
fn a_peer_with_resumption_off_refuses_a_request_and_draws_no_hello() {
    let d = resumed_duo(resume_settings());
    let (mut a, _) = restarted(&d, resume_settings(), Some(&d.a.export_sessions()), None);
    let (_, mut b) = restarted(&d, Settings::default(), None, None);
    let request = a.seal("b", b"x").frames.remove(0);
    assert_eq!(request[0], RESUME_REQ);
    let opened = b.open("a", &request, 0);
    assert!(opened.rejected && opened.reply.is_empty(), "{opened:?}");
}

#[test]
fn a_request_for_a_root_not_held_is_answered_with_a_hello_at_most_once_per_hello_again_ms() {
    let d = resumed_duo(resume_settings());
    let (mut a, mut b) = restarted(&d, resume_settings(), Some(&d.a.export_sessions()), None);
    let request = a.seal("b", b"x").frames.remove(0);
    let again = resume_settings().hello_again_ms;
    let first = b.open("a", &request, 1_000);
    assert!(first.rejected, "the request itself is refused");
    assert_eq!(first.reply.len(), 1);
    assert_eq!(first.reply[0][0], HELLO, "the full handshake instead");
    assert!(
        b.open("a", &request, 1_000 + again - 1).reply.is_empty(),
        "too soon"
    );
    assert_eq!(
        b.open("a", &request, 1_000 + again).reply.len(),
        1,
        "exactly when it has passed"
    );
}

#[test]
fn a_resumption_request_over_the_hello_budget_is_shed_and_counted() {
    let d = resumed_duo(resume_settings());
    let (mut a, mut b) = restarted(
        &d,
        resume_settings(),
        Some(&d.a.export_sessions()),
        Some(&d.b.export_sessions()),
    );
    b.settings.max_hellos_per_window = 1;
    let first = a.seal("b", b"x").frames.remove(0);
    let second = a.seal("b", b"y").frames.remove(0);
    assert_eq!((first[0], second[0]), (RESUME_REQ, RESUME_REQ));
    assert_eq!(
        b.open("a", &first, 0).reply.len(),
        1,
        "the first is answered"
    );
    assert_eq!(b.hellos_shed(), 0);
    assert!(
        b.open("a", &second, 0).rejected,
        "the second is over the budget"
    );
    assert_eq!(b.hellos_shed(), 1);
}

#[test]
fn an_answer_to_a_resumption_after_resuming_was_switched_off_is_refused() {
    let d = resumed_duo(resume_settings());
    let (mut a, mut b) = restarted(
        &d,
        resume_settings(),
        Some(&d.a.export_sessions()),
        Some(&d.b.export_sessions()),
    );
    let request = a.seal("b", b"x").frames.remove(0);
    let ack = b.open("a", &request, 0).reply.remove(0);
    assert_eq!(ack[0], RESUME_ACK);
    let mut off = stolen(&a);
    off.settings.resume = false;
    assert!(off.open("b", &ack, 0).rejected);
    // with it on, the same answer makes keys, numbered after every set before them
    let order = a.peers["b"].next_order;
    assert!(!a.open("b", &ack, 0).rejected);
    let peer = &a.peers["b"];
    assert_eq!(peer.links.last().expect("resumed keys").order, order);
    assert_eq!(peer.next_order, order + 1);
}

#[test]
fn proven_keys_with_nothing_proven_before_keep_the_set_just_older_and_drop_the_rest() {
    let (mut a, mut b) = pair();
    connect(&mut a, &mut b);
    let peer = a.peers.get_mut("b").expect("b");
    let mut older = peer.links[0].clone();
    older.kid = [1; KEY_ID];
    older.order = 0;
    let mut just_older = peer.links[0].clone();
    just_older.kid = [2; KEY_ID];
    just_older.order = 1;
    peer.links[0].order = 2;
    let current = peer.links[0].kid;
    peer.links.insert(0, just_older);
    peer.links.insert(0, older);
    peer.confirmed = None;
    let data = frame_from_b(&mut b, b"proof");
    assert_eq!(
        a.open("b", &data, 0).message.as_deref(),
        Some(&b"proof"[..])
    );
    let kids: Vec<_> = a.peers["b"].links.iter().map(|l| l.kid).collect();
    assert_eq!(kids, [[2; KEY_ID], current]);
    assert_eq!(a.peers["b"].confirmed, Some(current));
}

#[test]
fn roots_are_kept_when_the_keys_are_proven_one_millisecond_inside_their_lifetime_and_not_at_it() {
    for (proven_at, kept) in [(999, true), (1_000, false)] {
        let lifetimes = KeyLifetimes::new(0, 1_000);
        let mut a = Channel::with_settings("a", Identity::generate(), resume_settings())
            .with_key_lifetimes(lifetimes);
        let mut b = Channel::with_settings("b", Identity::generate(), resume_settings())
            .with_key_lifetimes(lifetimes);
        assert!(a.trust("b", &b.public()) && b.trust("a", &a.public()));
        let hellos = a.seal_at("b", b"", 0).frames;
        finish_handshake(&mut a, &mut b, hellos, 0);
        let sealing = b.seal_at("a", b"proof", 0);
        assert!(sealing.sealed);
        let opened = a.open("b", &sealing.frames[0], proven_at);
        assert_eq!(opened.message.as_deref(), Some(&b"proof"[..]));
        assert_eq!(a.can_resume("b"), kept, "proven at {proven_at}");
    }
}
