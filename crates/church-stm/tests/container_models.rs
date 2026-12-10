//! `TQueue` and `TMap` against the plain collections they stand for, and the two things their structure promises: nothing is copied per operation, and
#![cfg(feature = "std")]
//! transactions on different keys (or on the two ends of a queue) leave each other alone.

use church_stm::{TMap, TQueue, atomically, atomically_blocking, check};
use proptest::prelude::*;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Wake, Waker};

#[derive(Debug, Clone)]
enum QueueOp {
    Push(u8),
    PushFront(u8),
    TryPop,
    Peek,
    Drain,
    Len,
    /// Push two and pop one, in one transaction.
    PushPushPop(u8, u8),
}

fn queue_op() -> impl Strategy<Value = QueueOp> {
    prop_oneof![
        4 => any::<u8>().prop_map(QueueOp::Push),
        1 => any::<u8>().prop_map(QueueOp::PushFront),
        4 => Just(QueueOp::TryPop),
        1 => Just(QueueOp::Peek),
        1 => Just(QueueOp::Drain),
        1 => Just(QueueOp::Len),
        1 => (any::<u8>(), any::<u8>()).prop_map(|(a, b)| QueueOp::PushPushPop(a, b)),
    ]
}

#[derive(Debug, Clone)]
enum MapOp {
    Insert(u8, u16),
    Remove(u8),
    Get(u8),
    Update(u8),
    Contains(u8),
    Len,
    Entries,
    Keys,
    /// Keep the entries whose value is even.
    RetainEven,
    Clear,
    GetOrInsert(u8, u16),
    /// Insert, read back, remove and insert again, in one transaction.
    Churn(u8, u16),
}

fn map_op() -> impl Strategy<Value = MapOp> {
    // few keys, so they meet
    let key = 0u8..12;
    prop_oneof![
        4 => (key.clone(), any::<u16>()).prop_map(|(k, v)| MapOp::Insert(k, v)),
        2 => key.clone().prop_map(MapOp::Remove),
        2 => key.clone().prop_map(MapOp::Get),
        2 => key.clone().prop_map(MapOp::Update),
        1 => key.clone().prop_map(MapOp::Contains),
        1 => Just(MapOp::Len),
        1 => Just(MapOp::Entries),
        1 => Just(MapOp::Keys),
        1 => Just(MapOp::RetainEven),
        1 => Just(MapOp::Clear),
        2 => (key.clone(), any::<u16>()).prop_map(|(k, v)| MapOp::GetOrInsert(k, v)),
        1 => (key, any::<u16>()).prop_map(|(k, v)| MapOp::Churn(k, v)),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn a_tqueue_behaves_like_a_vecdeque(ops in proptest::collection::vec(queue_op(), 1..120)) {
        let q = TQueue::<u8>::new();
        let mut model = VecDeque::new();
        for op in ops {
            match op {
                QueueOp::Push(x) => {
                    atomically_blocking(|tx| q.push(tx, x));
                    model.push_back(x);
                }
                QueueOp::PushFront(x) => {
                    atomically_blocking(|tx| q.push_front(tx, x));
                    model.push_front(x);
                }
                QueueOp::TryPop => {
                    prop_assert_eq!(atomically_blocking(|tx| q.try_pop(tx)), model.pop_front());
                }
                QueueOp::Peek => {
                    if let Some(front) = model.front() {
                        prop_assert_eq!(atomically_blocking(|tx| q.peek(tx)), *front);
                    }
                }
                QueueOp::Drain => {
                    let all: Vec<u8> = model.drain(..).collect();
                    prop_assert_eq!(atomically_blocking(|tx| q.drain(tx)), all);
                }
                QueueOp::Len => {
                    prop_assert_eq!(
                        atomically_blocking(|tx| q.snapshot(tx)),
                        model.iter().copied().collect::<Vec<_>>()
                    );
                    prop_assert_eq!(atomically_blocking(|tx| q.len(tx)), model.len());
                    prop_assert_eq!(atomically_blocking(|tx| q.is_empty(tx)), model.is_empty());
                }
                QueueOp::PushPushPop(a, b) => {
                    let got = atomically_blocking(|tx| {
                        q.push(tx, a)?;
                        q.push(tx, b)?;
                        q.pop(tx)
                    });
                    model.push_back(a);
                    model.push_back(b);
                    prop_assert_eq!(Some(got), model.pop_front());
                }
            }
        }
        prop_assert_eq!(atomically_blocking(|tx| q.drain(tx)), Vec::from(model));
    }

    #[test]
    fn a_tmap_behaves_like_a_hashmap(buckets in 1usize..5, ops in proptest::collection::vec(map_op(), 1..120)) {
        // few buckets, so keys share them
        let m = TMap::<u8, u16>::with_buckets(buckets);
        let mut model = HashMap::new();
        for op in ops {
            match op {
                MapOp::Insert(k, v) => {
                    prop_assert_eq!(atomically_blocking(|tx| m.insert(tx, k, v)), model.insert(k, v));
                }
                MapOp::Remove(k) => {
                    prop_assert_eq!(atomically_blocking(|tx| m.remove(tx, &k)), model.remove(&k));
                }
                MapOp::Get(k) => {
                    prop_assert_eq!(atomically_blocking(|tx| m.get(tx, &k)), model.get(&k).copied());
                }
                MapOp::Update(k) => {
                    let expected = model.get_mut(&k).map(|v| {
                        *v = v.wrapping_add(1);
                        *v
                    });
                    prop_assert_eq!(
                        atomically_blocking(|tx| m.update(tx, &k, |v| v.wrapping_add(1))),
                        expected
                    );
                }
                MapOp::Contains(k) => {
                    prop_assert_eq!(atomically_blocking(|tx| m.contains_key(tx, &k)), model.contains_key(&k));
                }
                MapOp::Len => {
                    prop_assert_eq!(atomically_blocking(|tx| m.len(tx)), model.len());
                    prop_assert_eq!(atomically_blocking(|tx| m.is_empty(tx)), model.is_empty());
                }
                MapOp::Entries => {
                    let mut got = atomically_blocking(|tx| m.entries(tx));
                    let mut want: Vec<(u8, u16)> = model.iter().map(|(k, v)| (*k, *v)).collect();
                    got.sort_unstable();
                    want.sort_unstable();
                    prop_assert_eq!(got, want);
                }
                MapOp::Keys => {
                    let mut got = atomically_blocking(|tx| m.keys(tx));
                    let mut want: Vec<u8> = model.keys().copied().collect();
                    got.sort_unstable();
                    want.sort_unstable();
                    prop_assert_eq!(got, want);
                }
                MapOp::RetainEven => {
                    let before = model.len();
                    model.retain(|_, v| *v % 2 == 0);
                    prop_assert_eq!(
                        atomically_blocking(|tx| m.retain(tx, |_, v| v % 2 == 0)),
                        before - model.len()
                    );
                }
                MapOp::Clear => {
                    atomically_blocking(|tx| m.clear(tx));
                    model.clear();
                }
                MapOp::GetOrInsert(k, v) => {
                    prop_assert_eq!(
                        atomically_blocking(|tx| m.get_or_insert_with(tx, &k, || v)),
                        *model.entry(k).or_insert(v)
                    );
                }
                MapOp::Churn(k, v) => {
                    let seen = atomically_blocking(|tx| {
                        m.insert(tx, k, v)?;
                        let read_back = m.get(tx, &k)?;
                        let removed = m.remove(tx, &k)?;
                        let gone = m.get(tx, &k)?;
                        m.insert(tx, k, v.wrapping_add(1))?;
                        Ok((read_back, removed, gone))
                    });
                    prop_assert_eq!(seen, (Some(v), Some(v), None));
                    model.insert(k, v.wrapping_add(1));
                }
            }
        }
    }
}

#[test]
fn a_long_queue_is_dropped_without_overflowing_the_stack() {
    // the items are a linked list; dropping one node must not recurse into the next half a million times
    let q = TQueue::<u32>::new();
    for chunk in 0..500 {
        atomically_blocking(|tx| {
            for i in 0..1_000 {
                q.push(tx, chunk * 1_000 + i)?;
            }
            Ok(())
        });
    }
    // turn the back over into the front, so both shapes of list are long once
    assert_eq!(atomically_blocking(|tx| q.pop(tx)), 0);
    assert_eq!(atomically_blocking(|tx| q.len(tx)), 499_999);
    drop(q);
}

#[test]
fn pushing_and_popping_do_not_copy_the_items_in_the_queue() {
    // a clone of an item bumps the counter: 1 000 items in the queue, then 100 pushes and 100 pops
    #[derive(Clone)]
    struct Item(Arc<AtomicU32>);
    impl Item {
        fn again(&self) -> Self {
            self.0.fetch_add(1, Ordering::Relaxed);
            Self(Arc::clone(&self.0))
        }
    }
    struct Tracked(Item);
    impl Clone for Tracked {
        fn clone(&self) -> Self {
            Self(self.0.again())
        }
    }
    let clones = Arc::new(AtomicU32::new(0));
    let item = || Tracked(Item(Arc::clone(&clones)));
    let q = TQueue::new();
    atomically_blocking(|tx| (0..1_000).try_for_each(|_| q.push(tx, item())));
    let before = clones.load(Ordering::Relaxed);
    for _ in 0..100 {
        let fresh = item();
        atomically_blocking(|tx| q.push(tx, fresh.clone()));
        let _ = atomically_blocking(|tx| q.pop(tx));
    }
    let per_round = (clones.load(Ordering::Relaxed) - before) / 100;
    assert!(
        per_round < 30,
        "{per_round} clones per push and pop: the queue is being copied"
    );
}

/// A waker that counts how often it is woken.
#[derive(Default)]
struct Wakes(AtomicU32);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn changing_one_key_does_not_disturb_a_transaction_on_another_key_of_the_same_bucket() {
    // one bucket: every key shares it
    let m = TMap::<&str, u32>::with_buckets(1);
    atomically_blocking(|tx| {
        m.insert(tx, "a", 0)?;
        m.insert(tx, "b", 0)
    });
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    // waits for "a" to become 1
    let mut waiting = pin!(atomically(|tx| check(m.get(tx, &"a")? == Some(1))));
    assert!(waiting.as_mut().poll(&mut cx).is_pending());

    for n in 1..=10 {
        atomically_blocking(|tx| m.update(tx, &"b", |_| n));
        atomically_blocking(|tx| m.insert(tx, "b", n + 100));
    }
    assert_eq!(
        wakes.0.load(Ordering::SeqCst),
        0,
        "a write to \"b\" woke it"
    );

    atomically_blocking(|tx| m.insert(tx, "a", 1));
    assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
    assert!(waiting.as_mut().poll(&mut cx).is_ready());
}

#[test]
fn a_push_does_not_disturb_a_transaction_that_reads_the_front_of_the_queue() {
    let q = TQueue::<u32>::new();
    atomically_blocking(|tx| {
        q.push(tx, 1)?;
        q.push(tx, 2)?;
        // turn the back over: both items are in the front list now
        q.peek(tx)
    });
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    // waits for the front to be 2 (for someone to pop the 1)
    let mut waiting = pin!(atomically(|tx| check(q.peek(tx)? == 2)));
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    for n in 10..20 {
        atomically_blocking(|tx| q.push(tx, n));
    }
    assert_eq!(
        wakes.0.load(Ordering::SeqCst),
        0,
        "a push woke a reader of the front"
    );
    assert_eq!(atomically_blocking(|tx| q.pop(tx)), 1);
    assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
    assert!(waiting.as_mut().poll(&mut cx).is_ready());
}
