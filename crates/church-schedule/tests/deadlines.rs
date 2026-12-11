//! The deadline set: order, ties, cancelling, moving, saturating, and a model check against a plain list.

use church_schedule::{Deadlines, Schedule};
use proptest::prelude::*;
use std::time::Duration;

#[test]
fn timers_fire_in_deadline_order_and_only_when_due() {
    let mut t = Deadlines::new();
    t.insert(300, "c");
    t.insert(100, "a");
    t.insert(200, "b");
    assert_eq!((t.len(), t.is_empty(), t.next()), (3, false, Some(100)));
    assert_eq!(t.pop_due(99), None, "not yet");
    assert_eq!(t.pop_due(100), Some("a"), "due exactly at its deadline");
    assert_eq!(t.pop_due(100), None);
    assert_eq!(t.next(), Some(200));
    assert_eq!(t.drain_due(1_000).collect::<Vec<_>>(), ["b", "c"]);
    assert!(t.is_empty());
    assert_eq!(t.next(), None);
    assert_eq!(t.pop_due(u64::MAX), None);
}

#[test]
fn timers_with_one_deadline_fire_in_the_order_they_were_set() {
    let mut t = Deadlines::new();
    for name in ["first", "second", "third"] {
        t.insert(50, name);
    }
    assert_eq!(
        t.drain_due(50).collect::<Vec<_>>(),
        ["first", "second", "third"]
    );
}

#[test]
fn a_cancelled_timer_never_fires_and_a_second_cancel_finds_nothing() {
    let mut t = Deadlines::new();
    let a = t.insert(10, "a");
    let b = t.insert(20, "b");
    assert_eq!(t.cancel(a), Some("a"));
    assert_eq!(t.cancel(a), None);
    assert_eq!(t.len(), 1);
    assert_eq!(t.drain_due(100).collect::<Vec<_>>(), ["b"]);
    assert_eq!(t.cancel(b), None, "already fired");
    assert!(!t.reschedule(b, 5), "and cannot be moved");
}

#[test]
fn a_moved_timer_fires_at_its_new_time_and_keeps_its_place_among_equals() {
    let mut t = Deadlines::new();
    let a = t.insert(100, "a");
    t.insert(200, "b");
    let c = t.insert(300, "c");
    assert!(t.reschedule(a, 400));
    assert!(t.reschedule(c, 200));
    assert_eq!(t.pop_due(150), None);
    // b and c are both due at 200: b was set first
    assert_eq!(t.drain_due(250).collect::<Vec<_>>(), ["b", "c"]);
    assert_eq!(t.next(), Some(400));
    assert_eq!(t.drain_due(400).collect::<Vec<_>>(), ["a"]);
}

#[test]
fn a_delay_from_a_schedule_is_added_to_the_time_and_cannot_overflow() {
    let mut t = Deadlines::new();
    let mut step = Schedule::<()>::constant(Duration::from_millis(250)).start();
    let delay = step(&()).expect("a delay");
    t.after(1_000, delay, "resend");
    assert_eq!(t.next(), Some(1_250));
    t.after(u64::MAX - 5, Duration::from_millis(100), "end of time");
    t.after(0, Duration::MAX, "far");
    assert_eq!(t.pop_due(1_249), None);
    assert_eq!(t.pop_due(1_250), Some("resend"));
    assert_eq!(t.pop_due(u64::MAX), Some("end of time"));
    assert_eq!(t.pop_due(u64::MAX), Some("far"));
}

#[test]
fn a_clock_that_goes_back_only_makes_fewer_timers_due() {
    let mut t = Deadlines::new();
    t.insert(100, "x");
    assert_eq!(t.pop_due(500), Some("x"));
    t.insert(100, "y");
    assert_eq!(
        t.pop_due(50),
        None,
        "the clock is behind the deadline again"
    );
    assert_eq!(t.pop_due(100), Some("y"));
    let clone = t.clone();
    assert!(format!("{clone:?}").contains("Deadlines"));
    assert!(Deadlines::<u8>::default().is_empty());
}

#[derive(Debug, Clone)]
enum Op {
    Insert(u8),
    Cancel(usize),
    Move(usize, u8),
    Pop(u8),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => any::<u8>().prop_map(Op::Insert),
        2 => (0usize..20).prop_map(Op::Cancel),
        2 => (0usize..20, any::<u8>()).prop_map(|(i, at)| Op::Move(i, at)),
        3 => any::<u8>().prop_map(Op::Pop),
    ]
}

proptest! {
    /// Whatever is set, cancelled, moved and popped, it matches a plain list that is searched for the smallest (deadline, first set).
    #[test]
    fn it_matches_a_plain_list(ops in proptest::collection::vec(op(), 1..80)) {
        let mut t = Deadlines::new();
        let mut ids = Vec::new();
        let mut model: Vec<(u64, usize, usize)> = Vec::new(); // (deadline, order set, value)
        for (n, op) in ops.into_iter().enumerate() {
            match op {
                Op::Insert(at) => {
                    ids.push(t.insert(u64::from(at), n));
                    model.push((u64::from(at), ids.len() - 1, n));
                }
                Op::Cancel(i) => if let Some(id) = ids.get(i).copied() {
                    let want = model.iter().position(|m| m.1 == i).map(|p| model.remove(p).2);
                    prop_assert_eq!(t.cancel(id), want);
                },
                Op::Move(i, at) => if let Some(id) = ids.get(i).copied() {
                    let there = model.iter_mut().find(|m| m.1 == i).map(|m| m.0 = u64::from(at)).is_some();
                    prop_assert_eq!(t.reschedule(id, u64::from(at)), there);
                },
                Op::Pop(now) => {
                    let best = model.iter().enumerate().filter(|(_, m)| m.0 <= u64::from(now)).min_by_key(|(_, m)| (m.0, m.1)).map(|(p, _)| p);
                    prop_assert_eq!(t.pop_due(u64::from(now)), best.map(|p| model.remove(p).2));
                }
            }
            prop_assert_eq!(t.len(), model.len());
            prop_assert_eq!(t.next(), model.iter().map(|m| m.0).min());
        }
    }
}
