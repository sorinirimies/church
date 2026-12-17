//! The delivery core, driven by hand: no runtime, no clock, no sockets. Two cores and a wire that loses, repeats and delays frames, a clock moved by the test,
//! and an inbox that can refuse. What `Node` promises is checked here on the state machine itself, to the millisecond.

use church_actor::delivery::{Core, CoreConfig, CoreStats, Event, Inbox, Verdict};
use church_actor::{Frame, NodeId};
use church_schedule::Schedule;
use proptest::prelude::*;
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

fn id(s: &str) -> NodeId {
    NodeId::new(s)
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// An inbox that records what it was given, and says what it is told to.
#[derive(Default)]
struct Mailbox {
    got: Vec<(String, String, Vec<u8>)>,
    verdict: Option<Verdict>,
    unknown: HashSet<String>,
    deliveries: usize,
}

impl Inbox for Mailbox {
    fn accepts(&self, actor: &str) -> bool {
        !self.unknown.contains(actor)
    }
    fn deliver(&mut self, from: &NodeId, actor: &str, payload: &[u8]) -> Verdict {
        self.deliveries += 1;
        let verdict = self.verdict.unwrap_or(Verdict::Delivered);
        if verdict == Verdict::Delivered {
            self.got
                .push((from.to_string(), actor.to_string(), payload.to_vec()));
        }
        verdict
    }
}

fn config(resend: Schedule<()>) -> CoreConfig {
    CoreConfig {
        resend,
        ..CoreConfig::default()
    }
}

/// Every frame the core wants sent, with where it goes.
fn drain(core: &mut Core) -> Vec<(NodeId, Frame)> {
    std::iter::from_fn(|| core.poll_transmit())
        .map(|t| (t.to, Frame::decode(&t.bytes).expect("a frame")))
        .collect()
}

fn events(core: &mut Core) -> Vec<Event> {
    std::iter::from_fn(|| core.poll_event()).collect()
}

/// Hand every frame in `frames` (sent by `from`) to `to`.
fn deliver_all(
    from: &str,
    to: &mut Core,
    inbox: &mut Mailbox,
    frames: &[(NodeId, Frame)],
    now: u64,
) {
    for (_, f) in frames {
        to.on_frame(now, &id(from), &f.encode(), inbox);
    }
}

fn pair(resend: Schedule<()>) -> (Core, Core) {
    (
        Core::new(id("a"), 10, config(resend.clone())),
        Core::new(id("b"), 20, config(resend)),
    )
}

#[test]
fn a_message_is_sent_at_once_acknowledged_and_reported_with_its_token() {
    let (mut a, mut b) = pair(Schedule::constant(ms(100)).take(3));
    let mut inbox = Mailbox::default();
    assert_eq!(a.send(0, &id("b"), "sink", b"hello".to_vec(), 77), 1);
    assert_eq!(a.outstanding(), 1);
    let out = drain(&mut a);
    assert_eq!(out.len(), 1);
    assert_eq!(
        (out[0].0.clone(), out[0].1.actor.as_str()),
        (id("b"), "sink")
    );
    assert_eq!((out[0].1.session, out[0].1.seq, out[0].1.low), (10, 1, 1));
    deliver_all("a", &mut b, &mut inbox, &out, 5);
    assert_eq!(inbox.got, [("a".into(), "sink".into(), b"hello".to_vec())]);
    let acks = drain(&mut b);
    assert_eq!(acks.len(), 1);
    deliver_all("b", &mut a, &mut Mailbox::default(), &acks, 8);
    assert_eq!(
        events(&mut a),
        [Event::Acked {
            token: 77,
            to: id("b"),
            seq: 1
        }]
    );
    assert_eq!(
        (a.outstanding(), a.next_deadline()),
        (0, None),
        "the resend timer is gone"
    );
    assert_eq!(
        (a.stats().sent, a.stats().acked, b.stats().received),
        (1, 1, 1)
    );
    assert_eq!((a.id(), a.session()), (&id("a"), 10));
    assert!(format!("{a:?}").contains("Core"));
}

#[test]
fn peer_session_tracks_only_routable_data_and_ignores_stale_frames() {
    let (mut core, _) = pair(Schedule::constant(ms(100)));
    let peer = id("peer");
    let other = id("other");
    let mut inbox = Mailbox::default();
    assert_eq!(core.peer_session(&peer), None);

    // ACK sessions name the receiver's life, not the sender's.
    core.on_frame(0, &peer, &Frame::ack(10, 1).encode(), &mut inbox);
    assert_eq!(core.peer_session(&peer), None);
    inbox.unknown.insert("missing".into());
    core.on_frame(
        0,
        &peer,
        &Frame::data(20, 1, "missing", vec![]).encode(),
        &mut inbox,
    );
    assert_eq!(core.peer_session(&peer), None);

    let data = |session| Frame::data(session, 1, "sink", vec![1]).encode();
    core.on_frame(0, &peer, &data(20), &mut inbox);
    core.on_frame(0, &other, &data(90), &mut inbox);
    assert_eq!(core.peer_session(&peer), Some(20));
    assert_eq!(core.peer_session(&other), Some(90));
    core.on_frame(0, &peer, &data(19), &mut inbox);
    assert_eq!(core.peer_session(&peer), Some(20));

    // A new session is recorded even if the actor cannot take the message yet.
    inbox.verdict = Some(Verdict::Full);
    core.on_frame(0, &peer, &data(21), &mut inbox);
    assert_eq!(core.peer_session(&peer), Some(21));
    assert_eq!(core.peer_session(&other), Some(90));
    core.on_frame(0, &peer, &data(20), &mut inbox);
    assert_eq!(core.peer_session(&peer), Some(21));

    let snapshot = core.export_dedupe();
    let (mut restored, _) = pair(Schedule::constant(ms(100)));
    restored.import_dedupe(&snapshot).expect("valid snapshot");
    assert_eq!(restored.peer_session(&peer), Some(21));
    assert_eq!(restored.peer_session(&other), Some(90));
}

#[test]
fn sub_tick_resends_wait_for_the_next_tick() {
    for delay in [Duration::ZERO, Duration::from_micros(999)] {
        let (mut a, _) = pair(Schedule::constant(delay));
        a.send(0, &id("b"), "sink", vec![1], 0);
        assert_eq!(a.next_deadline(), Some(1));
        a.poll(0);
        assert_eq!(drain(&mut a).len(), 1);
        a.poll(1);
        assert_eq!(drain(&mut a).len(), 1);
        assert_eq!(a.next_deadline(), Some(2));
    }
}

#[test]
fn a_resend_at_the_end_of_the_clock_cannot_reschedule_itself() {
    let (mut a, _) = pair(Schedule::constant(ms(50)));
    a.send(u64::MAX - 1, &id("b"), "sink", vec![1], 0);
    assert_eq!(a.next_deadline(), Some(u64::MAX));
    a.poll(u64::MAX);
    assert_eq!(a.next_deadline(), None);
    assert!(matches!(
        a.poll_event(),
        Some(Event::Undelivered { token: 0, .. })
    ));
}

#[test]
fn a_message_not_acknowledged_is_sent_again_on_the_schedule_to_the_millisecond() {
    let (mut a, _) = pair(Schedule::constant(ms(100)).take(3));
    a.send(1_000, &id("b"), "sink", vec![1], 0);
    assert_eq!(drain(&mut a).len(), 1);
    assert_eq!(a.next_deadline(), Some(1_100));
    a.poll(1_099);
    assert!(drain(&mut a).is_empty(), "a millisecond early");
    a.poll(1_100);
    assert_eq!(drain(&mut a).len(), 1, "due exactly then");
    assert_eq!(a.next_deadline(), Some(1_200));
    a.poll(1_200);
    a.poll(1_300);
    assert_eq!(a.stats().resent, 3);
    assert_eq!(
        drain(&mut a).len(),
        2,
        "the 1 200 and 1 300 ms resends (the first was drained above)"
    );
    // 3 resends: the schedule is over, and the last send still gets the last delay for its ack
    assert_eq!(a.next_deadline(), Some(1_400));
    assert!(events(&mut a).is_empty());
    a.poll(1_399);
    assert!(events(&mut a).is_empty(), "still waiting for the last ack");
    a.poll(1_400);
    assert_eq!(
        events(&mut a),
        [Event::Undelivered {
            token: 0,
            to: id("b"),
            actor: "sink".into(),
            seq: 1
        }]
    );
    assert_eq!(
        (a.stats().undelivered, a.outstanding(), a.next_deadline()),
        (1, 0, None)
    );
    assert!(drain(&mut a).is_empty(), "nothing is sent after giving up");
}

#[test]
fn an_empty_schedule_sends_once_and_gives_up_at_once() {
    let (mut a, _) = pair(Schedule::constant(ms(100)).take(0));
    a.send(0, &id("b"), "sink", vec![1], 5);
    assert_eq!(drain(&mut a).len(), 1);
    assert!(matches!(
        events(&mut a).as_slice(),
        [Event::Undelivered { token: 5, .. }]
    ));
    assert_eq!(a.next_deadline(), None);
}

#[test]
fn an_ack_that_comes_late_ends_the_waiting_and_a_second_ack_changes_nothing() {
    let (mut a, mut b) = pair(Schedule::constant(ms(100)).take(5));
    let mut inbox = Mailbox::default();
    a.send(0, &id("b"), "sink", vec![1], 1);
    let first = drain(&mut a);
    a.poll(100);
    let again = drain(&mut a);
    // both copies arrive: delivered once, acknowledged twice
    deliver_all("a", &mut b, &mut inbox, &first, 120);
    deliver_all("a", &mut b, &mut inbox, &again, 121);
    assert_eq!(inbox.got.len(), 1);
    assert_eq!((b.stats().received, b.stats().duplicates), (1, 1));
    let acks = drain(&mut b);
    assert_eq!(acks.len(), 2);
    deliver_all("b", &mut a, &mut Mailbox::default(), &acks, 130);
    assert_eq!(events(&mut a).len(), 1, "one Acked, not two");
    assert_eq!(a.stats().acked, 1);
    a.poll(10_000);
    assert!(drain(&mut a).is_empty() && events(&mut a).is_empty());
}

#[test]
fn a_full_mailbox_is_not_acknowledged_and_the_resend_gets_in_when_there_is_room() {
    let (mut a, mut b) = pair(Schedule::constant(ms(50)).take(10));
    let mut inbox = Mailbox {
        verdict: Some(Verdict::Full),
        ..Mailbox::default()
    };
    a.send(0, &id("b"), "sink", vec![9], 1);
    let sent = drain(&mut a);
    deliver_all("a", &mut b, &mut inbox, &sent, 1);
    assert!(
        drain(&mut b).is_empty(),
        "no ack: the sender is told to wait"
    );
    assert_eq!(b.stats().backpressure, 1);
    a.poll(50);
    inbox.verdict = None;
    let again = drain(&mut a);
    deliver_all("a", &mut b, &mut inbox, &again, 51);
    assert_eq!(inbox.got.len(), 1);
    assert_eq!(drain(&mut b).len(), 1, "acknowledged now");
}

#[test]
fn what_cannot_be_delivered_for_good_is_acknowledged_and_counted_not_sent_again() {
    for (verdict, count) in [(Verdict::Undecodable, 0), (Verdict::Denied, 1)] {
        let (mut a, mut b) = pair(Schedule::constant(ms(50)).take(10));
        let mut inbox = Mailbox {
            verdict: Some(verdict),
            ..Mailbox::default()
        };
        a.send(0, &id("b"), "sink", vec![9], 1);
        let sent = drain(&mut a);
        deliver_all("a", &mut b, &mut inbox, &sent, 1);
        let s = b.stats();
        assert_eq!((s.undecodable, s.denied, s.received), (1 - count, count, 0));
        assert_eq!(drain(&mut b).len(), 1, "acknowledged");
    }
}

#[test]
fn a_frame_for_an_actor_that_is_not_there_is_dropped_unacknowledged_and_unremembered() {
    let (mut a, mut b) = pair(Schedule::constant(ms(50)).take(10));
    let mut inbox = Mailbox::default();
    inbox.unknown.insert("nobody".into());
    a.send(0, &id("b"), "nobody", vec![1], 1);
    let sent = drain(&mut a);
    deliver_all("a", &mut b, &mut inbox, &sent, 1);
    assert!(drain(&mut b).is_empty());
    assert_eq!((b.stats().unrouted, inbox.deliveries), (1, 0));
    // it is exposed later: the resend is taken as new
    inbox.unknown.clear();
    a.poll(50);
    let again = drain(&mut a);
    deliver_all("a", &mut b, &mut inbox, &again, 51);
    assert_eq!(inbox.got.len(), 1);
}

#[test]
fn the_receiver_forgets_what_the_sender_says_is_finished_and_remembers_what_is_held() {
    let (mut a, mut b) = pair(Schedule::constant(ms(1_000)).take(5));
    let mut inbox = Mailbox::default();
    for n in 0..3 {
        a.send(0, &id("b"), "sink", vec![n], u64::from(n));
    }
    let frames = drain(&mut a);
    // 1 and 3 arrive, 2 is lost
    deliver_all(
        "a",
        &mut b,
        &mut inbox,
        &[frames[0].clone(), frames[2].clone()],
        1,
    );
    assert_eq!(inbox.got.len(), 2);
    let acks = drain(&mut b);
    deliver_all("b", &mut a, &mut Mailbox::default(), &acks, 2);
    // 1 and 3 are finished, 2 is the lowest still open: the next frame says so
    a.send(5, &id("b"), "sink", vec![9], 9);
    let next = drain(&mut a);
    assert_eq!(next[0].1.low, 2, "the lowest number still being delivered");
    // the lost one arrives late: it is new, and is delivered
    deliver_all("a", &mut b, &mut inbox, &[frames[1].clone()], 6);
    assert_eq!(inbox.got.len(), 3);
}

#[test]
fn a_sender_that_says_a_number_is_finished_frees_the_receivers_memory_of_it() {
    let mut b = Core::new(
        id("b"),
        1,
        CoreConfig {
            dedupe_window: 2,
            ..CoreConfig::default()
        },
    );
    let mut inbox = Mailbox::default();
    let from = id("a");
    let data = |seq, low| Frame::data(5, seq, "sink", vec![0]).with_low(low).encode();
    // 1 is missing: 2, 3 are taken (window 2), 4 is refused: it would mean forgetting a number
    for seq in [2, 3, 4] {
        b.on_frame(0, &from, &data(seq, 1), &mut inbox);
    }
    assert_eq!((inbox.got.len(), b.stats().backpressure), (2, 1));
    // the sender gave up on 1: now 4 fits
    b.on_frame(0, &from, &data(4, 2), &mut inbox);
    assert_eq!(inbox.got.len(), 3);
}

#[test]
fn ordered_delivery_holds_what_came_ahead_and_hands_over_in_order() {
    let mut b = Core::new(
        id("b"),
        1,
        CoreConfig {
            ordered: true,
            ..CoreConfig::default()
        },
    );
    let mut inbox = Mailbox::default();
    let from = id("a");
    let data = |seq| {
        Frame::data(5, seq, "sink", vec![u8::try_from(seq).expect("small")])
            .with_low(1)
            .encode()
    };
    b.on_frame(0, &from, &data(3), &mut inbox);
    b.on_frame(0, &from, &data(2), &mut inbox);
    assert!(inbox.got.is_empty(), "1 is missing: nothing is handed over");
    assert!(drain(&mut b).is_empty(), "and nothing is acknowledged");
    b.on_frame(0, &from, &data(1), &mut inbox);
    let order: Vec<u8> = inbox.got.iter().map(|g| g.2[0]).collect();
    assert_eq!(order, [1, 2, 3]);
    let acked: Vec<u64> = drain(&mut b).iter().map(|(_, f)| f.seq).collect();
    assert_eq!(acked, [1, 2, 3]);
    // a full mailbox in the middle stops the line there
    let mut b = Core::new(
        id("b"),
        1,
        CoreConfig {
            ordered: true,
            ..CoreConfig::default()
        },
    );
    let mut inbox = Mailbox::default();
    b.on_frame(0, &from, &data(2), &mut inbox);
    inbox.verdict = Some(Verdict::Full);
    b.on_frame(0, &from, &data(1), &mut inbox);
    assert!(drain(&mut b).is_empty());
    inbox.verdict = None;
    b.on_frame(0, &from, &data(1), &mut inbox);
    assert_eq!(inbox.got.iter().map(|g| g.2[0]).collect::<Vec<_>>(), [1, 2]);
}

#[test]
fn ordered_holding_is_bounded_but_the_next_in_line_always_has_a_place() {
    let mut b = Core::new(
        id("b"),
        1,
        CoreConfig {
            ordered: true,
            dedupe_window: 2,
            ..CoreConfig::default()
        },
    );
    let mut inbox = Mailbox::default();
    let from = id("a");
    let data = |seq| {
        Frame::data(5, seq, "sink", vec![u8::try_from(seq).expect("small")])
            .with_low(1)
            .encode()
    };
    for seq in [3, 4, 5] {
        b.on_frame(0, &from, &data(seq), &mut inbox);
    }
    assert_eq!(b.stats().backpressure, 1, "the third held one did not fit");
    b.on_frame(0, &from, &data(1), &mut inbox);
    b.on_frame(0, &from, &data(2), &mut inbox);
    assert_eq!(
        inbox.got.iter().map(|g| g.2[0]).collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );
}

#[test]
fn a_frame_of_an_earlier_session_is_ignored_and_a_later_one_starts_afresh() {
    let mut b = Core::new(id("b"), 1, CoreConfig::default());
    let mut inbox = Mailbox::default();
    let from = id("a");
    let data = |session, seq| Frame::data(session, seq, "sink", vec![0]).encode();
    b.on_frame(0, &from, &data(100, 1), &mut inbox);
    b.on_frame(0, &from, &data(50, 2), &mut inbox);
    assert_eq!((b.stats().stale, inbox.got.len()), (1, 1));
    // a restarted sender counts from 1 again, in a later session: not mistaken for a copy
    b.on_frame(0, &from, &data(200, 1), &mut inbox);
    assert_eq!(inbox.got.len(), 2);
    // and the old one still does not wipe it
    b.on_frame(0, &from, &data(100, 3), &mut inbox);
    assert_eq!((b.stats().stale, inbox.got.len()), (2, 2));
}

#[test]
fn an_ack_for_a_message_of_an_earlier_life_is_ignored() {
    let (mut a, _) = pair(Schedule::constant(ms(100)).take(3));
    a.send(0, &id("b"), "sink", vec![1], 1);
    let _ = drain(&mut a);
    a.on_frame(
        1,
        &id("b"),
        &Frame::ack(9, 1).encode(),
        &mut Mailbox::default(),
    );
    assert_eq!((a.outstanding(), a.stats().acked), (1, 0));
    // an ack from a node that was not sent that number does nothing either
    a.on_frame(
        1,
        &id("c"),
        &Frame::ack(10, 1).encode(),
        &mut Mailbox::default(),
    );
    assert_eq!(a.outstanding(), 1);
}

#[test]
fn limits_drop_frames_unread_and_count_them() {
    let mut b = Core::new(
        id("b"),
        1,
        CoreConfig {
            max_frame_bytes: 64,
            max_senders: 2,
            accept_from: Some(Arc::new(["a1", "a2", "a3"].map(id).into_iter().collect())),
            ..CoreConfig::default()
        },
    );
    let mut inbox = Mailbox::default();
    let small = Frame::data(5, 1, "sink", vec![0]).encode();
    let big = Frame::data(5, 2, "sink", vec![0; 100]).encode();
    b.on_frame(0, &id("a1"), &big, &mut inbox); // too large
    b.on_frame(0, &id("stranger"), &small, &mut inbox); // not accepted
    b.on_frame(0, &id("a1"), &small, &mut inbox);
    b.on_frame(0, &id("a2"), &small, &mut inbox);
    b.on_frame(0, &id("a3"), &small, &mut inbox); // one sender too many
    assert_eq!((b.stats().refused, inbox.got.len()), (3, 2));
    b.on_frame(0, &id("a1"), b"not a frame", &mut inbox);
    assert_eq!(b.stats().bad_frames, 1);
    // and nothing else was counted
    let mut want = CoreStats::default();
    (want.refused, want.received, want.bad_frames) = (3, 2, 1);
    assert_eq!(b.stats(), want);
}

#[test]
fn polling_early_or_often_does_no_harm() {
    let (mut a, _) = pair(Schedule::constant(ms(100)).take(2));
    a.send(500, &id("b"), "sink", vec![1], 1);
    let _ = drain(&mut a);
    for t in [0, 100, 499, 500, 599, 599] {
        a.poll(t);
    }
    assert!(drain(&mut a).is_empty());
    a.poll(600);
    a.poll(600);
    assert_eq!(drain(&mut a).len(), 1, "once");
}

/// A wire between two cores that loses, repeats and delays frames, in whatever way the test is told to.
struct Wire {
    a: Core,
    b: Core,
    inbox_b: Mailbox,
    to_b: VecDeque<(u64, Vec<u8>)>,
    to_a: VecDeque<(u64, Vec<u8>)>,
    now: u64,
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 48, max_shrink_iters: 40, ..ProptestConfig::default() })]

    /// Whatever the wire does (loses, repeats, reorders), every message is delivered at most once, and when the wire is good again every message that was
    /// not given up on arrives, and the sender is told of each.
    #[test]
    fn at_most_once_through_any_wire_and_everything_arrives_when_it_mends(
        wire in proptest::collection::vec((0u8..4, 0u8..40), 20..120),
        messages in 1usize..25,
    ) {
        let (a, b) = pair(Schedule::constant(ms(30)).take(1_000));
        let mut w = Wire { a, b, inbox_b: Mailbox::default(), to_b: VecDeque::new(), to_a: VecDeque::new(), now: 0 };
        for n in 0..messages {
            w.a.send(0, &id("b"), "sink", vec![u8::try_from(n).expect("small")], n as u64);
        }
        let mut told: Vec<u64> = Vec::new();
        let mut step = 0usize;
        // the bad wire first, then a good one until nothing is left
        while w.a.outstanding() > 0 {
            let (fate, delay) = wire.get(step).copied().unwrap_or((0, 0));
            let bad = step < wire.len();
            step += 1;
            while let Some(t) = w.a.poll_transmit() {
                match if bad { fate } else { 0 } {
                    1 => {}                                                       // lost
                    2 => { w.to_b.push_back((w.now + u64::from(delay), t.bytes.clone())); w.to_b.push_back((w.now, t.bytes)); } // repeated
                    _ => w.to_b.push_back((w.now + if bad { u64::from(delay) } else { 0 }, t.bytes)),
                }
            }
            w.to_b.make_contiguous().sort_by_key(|f| f.0);
            while w.to_b.front().is_some_and(|f| f.0 <= w.now) {
                let (_, bytes) = w.to_b.pop_front().expect("a frame");
                w.b.on_frame(w.now, &id("a"), &bytes, &mut w.inbox_b);
            }
            while let Some(t) = w.b.poll_transmit() {
                if !(bad && fate == 3) { w.to_a.push_back((w.now, t.bytes)); }
            }
            while let Some((_, bytes)) = w.to_a.pop_front() {
                w.a.on_frame(w.now, &id("b"), &bytes, &mut Mailbox::default());
            }
            while let Some(Event::Acked { token, .. }) = w.a.poll_event() { told.push(token); }
            w.now += 10;
            w.a.poll(w.now);
            prop_assert!(step < 5_000, "it never ends");
        }
        let mut seen: Vec<u8> = w.inbox_b.got.iter().map(|g| g.2[0]).collect();
        let delivered = seen.len();
        seen.sort_unstable();
        seen.dedup();
        prop_assert_eq!(seen.len(), delivered, "a message reached the actor twice");
        prop_assert_eq!(delivered, messages, "every message arrives once the wire mends");
        told.sort_unstable();
        prop_assert_eq!(told, (0..messages as u64).collect::<Vec<_>>());
    }
}

#[test]
fn a_frame_exactly_as_large_as_the_limit_is_taken_and_one_byte_more_is_not() {
    let frame = Frame::data(5, 1, "sink", vec![0; 10]).encode();
    for (limit, taken) in [(frame.len(), 1), (frame.len() - 1, 0)] {
        let mut b = Core::new(
            id("b"),
            1,
            CoreConfig {
                max_frame_bytes: limit,
                ..CoreConfig::default()
            },
        );
        let mut inbox = Mailbox::default();
        b.on_frame(0, &id("a"), &frame, &mut inbox);
        assert_eq!(inbox.got.len(), taken, "limit {limit}");
        assert_eq!(b.stats().refused, 1 - taken as u64);
    }
}

#[test]
fn numbers_the_sender_has_finished_free_their_places_in_the_receivers_window() {
    // window of one: 2 is taken beyond the run (1 is missing), and the window is full
    let mut b = Core::new(
        id("b"),
        1,
        CoreConfig {
            dedupe_window: 1,
            ..CoreConfig::default()
        },
    );
    let mut inbox = Mailbox::default();
    let from = id("a");
    let data = |seq, low| Frame::data(5, seq, "sink", vec![0]).with_low(low).encode();
    b.on_frame(0, &from, &data(2, 1), &mut inbox);
    b.on_frame(0, &from, &data(4, 1), &mut inbox);
    assert_eq!((inbox.got.len(), b.stats().backpressure), (1, 1), "full");
    // the sender says everything below 3 is finished: 2 no longer takes a place, and 4 fits
    b.on_frame(0, &from, &data(4, 3), &mut inbox);
    assert_eq!((inbox.got.len(), b.stats().backpressure), (2, 1));
}

#[test]
fn a_frame_held_for_ordered_delivery_is_dropped_when_the_sender_says_it_is_finished() {
    let mut b = Core::new(
        id("b"),
        1,
        CoreConfig {
            ordered: true,
            dedupe_window: 1,
            ..CoreConfig::default()
        },
    );
    let mut inbox = Mailbox::default();
    let from = id("a");
    let data = |seq, low| Frame::data(5, seq, "sink", vec![0]).with_low(low).encode();
    b.on_frame(0, &from, &data(2, 1), &mut inbox); // held: 1 is missing
    // the sender gave up on 1 and 2: 2 is no longer held, and 4 (not next in line) has the one place there is
    b.on_frame(0, &from, &data(4, 3), &mut inbox);
    assert_eq!(
        b.stats().backpressure,
        0,
        "the stale held frame took no place"
    );
    b.on_frame(0, &from, &data(3, 3), &mut inbox);
    assert_eq!(inbox.got.len(), 2, "3 and then 4");
}
