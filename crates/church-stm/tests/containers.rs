//! The transactional containers: their own rules, waiting, and concurrent use.

use church_stm::{
    TArray, TBQueue, TMVar, TMap, TQueue, TSet, TVar, atomically, atomically_blocking,
};
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

#[test]
fn a_tmvar_is_a_mailbox_for_one_item_that_take_and_put_wait_on() {
    let b = TMVar::<u32>::empty();
    assert!(atomically_blocking(|tx| b.is_empty(tx)));
    assert_eq!(atomically_blocking(|tx| b.try_take(tx)), None);
    assert!(atomically_blocking(|tx| b.try_put(tx, 1)));
    assert!(!atomically_blocking(|tx| b.try_put(tx, 2)), "full");
    assert_eq!(atomically_blocking(|tx| b.read(tx)), 1, "read leaves it");
    assert_eq!(atomically_blocking(|tx| b.take(tx)), 1);
    // a taker waits for a putter, and a putter waits for a taker
    let (b2, b3) = (b.clone(), b.clone());
    let taker = thread::spawn(move || atomically_blocking(|tx| b2.take(tx)));
    thread::sleep(Duration::from_millis(60));
    assert!(!taker.is_finished());
    atomically_blocking(|tx| b.put(tx, 7));
    assert_eq!(taker.join().unwrap(), 7);
    atomically_blocking(|tx| b.put(tx, 8));
    let putter = thread::spawn(move || atomically_blocking(|tx| b3.put(tx, 9)));
    thread::sleep(Duration::from_millis(60));
    assert!(!putter.is_finished(), "full: the put waits");
    assert_eq!(atomically_blocking(|tx| b.take(tx)), 8);
    putter.join().unwrap();
    assert_eq!(atomically_blocking(|tx| b.take(tx)), 9);
}

#[test]
fn a_queue_is_first_in_first_out_and_peek_drain_and_try_pop_do_what_they_say() {
    let q = TQueue::new();
    for i in 1..=4 {
        atomically_blocking(|tx| q.push(tx, i));
    }
    assert_eq!(atomically_blocking(|tx| q.peek(tx)), 1);
    assert_eq!(atomically_blocking(|tx| q.pop(tx)), 1);
    atomically_blocking(|tx| q.push_front(tx, 0));
    assert_eq!(atomically_blocking(|tx| q.len(tx)), 4);
    assert_eq!(atomically_blocking(|tx| q.drain(tx)), vec![0, 2, 3, 4]);
    assert!(atomically_blocking(|tx| q.is_empty(tx)));
    assert_eq!(atomically_blocking(|tx| q.try_pop(tx)), None);
}

#[test]
fn a_pop_and_a_push_in_one_transaction_move_an_item_between_queues_or_not_at_all() {
    let (a, b) = (TQueue::new(), TQueue::new());
    atomically_blocking(|tx| a.push(tx, "job"));
    atomically_blocking(|tx| {
        let job = a.pop(tx)?;
        b.push(tx, job)
    });
    assert_eq!(
        atomically_blocking(|tx| Ok((a.len(tx)?, b.len(tx)?))),
        (0, 1)
    );
    // popping from an empty queue waits; or_else gives the fallback instead, and the first branch's writes are undone
    let got = atomically_blocking(|tx| tx.or_else(|tx| a.pop(tx), |tx| b.pop(tx)));
    assert_eq!(got, "job");
}

#[test]
fn a_bounded_queue_holds_back_a_fast_producer_until_the_consumer_catches_up() {
    let q = TBQueue::new(2);
    assert_eq!(q.capacity(), 2);
    assert!(atomically_blocking(|tx| q.try_push(tx, 1)));
    assert!(atomically_blocking(|tx| q.try_push(tx, 2)));
    assert!(!atomically_blocking(|tx| q.try_push(tx, 3)), "full");
    let q2 = q.clone();
    let producer = thread::spawn(move || {
        for i in 3..=10 {
            atomically_blocking(|tx| q2.push(tx, i)); // waits while full
        }
    });
    let mut seen = Vec::new();
    for _ in 0..10 {
        thread::sleep(Duration::from_millis(2));
        assert!(
            atomically_blocking(|tx| q.len(tx)) <= 2,
            "never above its capacity"
        );
        seen.push(atomically_blocking(|tx| q.pop(tx)));
    }
    producer.join().unwrap();
    assert_eq!(seen, (1..=10).collect::<Vec<_>>(), "in order, nothing lost");
    assert!(atomically_blocking(|tx| q.is_empty(tx)));
}

#[test]
fn a_task_queue_gives_each_task_to_exactly_one_of_many_consumers() {
    let q = TQueue::new();
    let done = Arc::new(AtomicU64::new(0));
    let sum = Arc::new(AtomicU64::new(0));
    let workers: Vec<_> = (0..6)
        .map(|_| {
            let (q, done, sum) = (q.clone(), Arc::clone(&done), Arc::clone(&sum));
            thread::spawn(move || {
                loop {
                    let task: u64 = atomically_blocking(|tx| q.pop(tx));
                    if task == 0 {
                        atomically_blocking(|tx| q.push(tx, 0)); // pass the stop signal on
                        return;
                    }
                    sum.fetch_add(task, Ordering::SeqCst);
                    done.fetch_add(1, Ordering::SeqCst);
                }
            })
        })
        .collect();
    for t in 1..=2_000u64 {
        atomically_blocking(|tx| q.push(tx, t));
    }
    atomically_blocking(|tx| q.push(tx, 0));
    for w in workers {
        w.join().unwrap();
    }
    assert_eq!(done.load(Ordering::SeqCst), 2_000);
    assert_eq!(sum.load(Ordering::SeqCst), 2_000 * 2_001 / 2);
}

#[test]
fn an_array_changes_elements_together_and_reads_a_consistent_snapshot() {
    let a = TArray::new(5, &0i32);
    assert_eq!((a.len(), a.is_empty()), (5, false));
    atomically_blocking(|tx| {
        for i in 0..5 {
            a.set(tx, i, i32::try_from(i).unwrap() * 10);
        }
        Ok(())
    });
    assert_eq!(
        atomically_blocking(|tx| a.to_vec(tx)),
        vec![0, 10, 20, 30, 40]
    );
    assert_eq!(
        atomically_blocking(|tx| a.modify(tx, 2, |v| v + 1)),
        Some(21)
    );
    assert_eq!(atomically_blocking(|tx| a.get(tx, 9)), None, "past the end");
    assert!(!atomically_blocking(|tx| Ok(a.set(tx, 9, 1))));
    let from_fn = TArray::from_fn(3, |i| i * 2);
    assert_eq!(atomically_blocking(|tx| from_fn.to_vec(tx)), vec![0, 2, 4]);
}

#[test]
fn a_map_inserts_replaces_updates_and_removes() {
    let m: TMap<String, i32> = TMap::new();
    assert_eq!(atomically_blocking(|tx| m.insert(tx, "a".into(), 1)), None);
    assert_eq!(
        atomically_blocking(|tx| m.insert(tx, "a".into(), 2)),
        Some(1)
    );
    assert_eq!(
        atomically_blocking(|tx| m.update(tx, &"a".into(), |v| v * 10)),
        Some(20)
    );
    assert_eq!(
        atomically_blocking(|tx| m.update(tx, &"zz".into(), |v| v)),
        None
    );
    assert!(atomically_blocking(|tx| m.contains_key(tx, &"a".into())));
    assert_eq!(atomically_blocking(|tx| m.get(tx, &"a".into())), Some(20));
    assert_eq!(atomically_blocking(|tx| m.len(tx)), 1);
    assert_eq!(
        atomically_blocking(|tx| m.remove(tx, &"a".into())),
        Some(20)
    );
    assert!(atomically_blocking(|tx| m.is_empty(tx)));
    assert_eq!(atomically_blocking(|tx| m.remove(tx, &"a".into())), None);
}

#[test]
fn a_map_waits_for_a_key_to_appear() {
    let m: TMap<&'static str, u32> = TMap::with_buckets(1);
    let m2 = m.clone();
    let waiter = thread::spawn(move || atomically_blocking(|tx| m2.wait_for(tx, &"ready")));
    thread::sleep(Duration::from_millis(60));
    assert!(!waiter.is_finished());
    atomically_blocking(|tx| m.insert(tx, "other", 1)); // an unrelated key does not wake it into an answer
    thread::sleep(Duration::from_millis(30));
    assert!(!waiter.is_finished());
    atomically_blocking(|tx| m.insert(tx, "ready", 5));
    assert_eq!(waiter.join().unwrap(), 5);
}

#[test]
fn many_threads_writing_their_own_keys_lose_nothing_and_a_snapshot_is_consistent() {
    let m: TMap<u64, u64> = TMap::new();
    let handles: Vec<_> = (0..8u64)
        .map(|t| {
            let m = m.clone();
            thread::spawn(move || {
                for i in 0..500u64 {
                    let key = t * 1_000 + i;
                    atomically_blocking(|tx| m.insert(tx, key, key * 2));
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    let entries = atomically_blocking(|tx| m.entries(tx));
    assert_eq!(entries.len(), 4_000);
    assert!(entries.iter().all(|(k, v)| *v == k * 2));
    assert_eq!(atomically_blocking(|tx| m.len(tx)), 4_000);
}

#[test]
fn a_counter_per_key_updated_from_many_threads_adds_up() {
    let m: TMap<u8, u64> = TMap::new();
    for k in 0..4u8 {
        atomically_blocking(|tx| m.insert(tx, k, 0));
    }
    let handles: Vec<_> = (0..8)
        .map(|t| {
            let m = m.clone();
            thread::spawn(move || {
                for i in 0..1_000u64 {
                    let key = u8::try_from((t + i) % 4).unwrap();
                    atomically_blocking(|tx| m.update(tx, &key, |v| v + 1));
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    let total: u64 = atomically_blocking(|tx| m.entries(tx))
        .into_iter()
        .map(|(_, v)| v)
        .sum();
    assert_eq!(total, 8_000);
}

#[test]
fn a_set_tracks_membership_and_reports_whether_it_changed() {
    let s: TSet<&str> = TSet::new();
    assert!(atomically_blocking(|tx| s.insert(tx, "a")));
    assert!(
        !atomically_blocking(|tx| s.insert(tx, "a")),
        "already there"
    );
    assert!(atomically_blocking(|tx| s.insert(tx, "b")));
    assert!(atomically_blocking(|tx| s.contains(tx, &"a")));
    assert_eq!(atomically_blocking(|tx| s.len(tx)), 2);
    assert!(atomically_blocking(|tx| s.remove(tx, &"a")));
    assert!(!atomically_blocking(|tx| s.remove(tx, &"a")));
    assert_eq!(atomically_blocking(|tx| s.to_set(tx)), HashSet::from(["b"]));
    assert!(!atomically_blocking(|tx| s.is_empty(tx)));
}

#[test]
fn containers_and_plain_variables_change_together_or_not_at_all() {
    // register a user: add to the set, count them, and queue a welcome email; a duplicate changes nothing
    let users: TSet<&str> = TSet::new();
    let count = TVar::new(0u32);
    let outbox = TQueue::new();
    let register = |name: &'static str| {
        atomically_blocking(|tx| {
            if !users.insert(tx, name)? {
                return Ok(false);
            }
            tx.modify(&count, |n| n + 1)?;
            outbox.push(tx, format!("welcome {name}"))?;
            Ok(true)
        })
    };
    assert!(register("ann"));
    assert!(!register("ann"));
    assert!(register("bob"));
    assert_eq!(count.read_atomic(), 2);
    assert_eq!(
        atomically_blocking(|tx| outbox.drain(tx)),
        vec!["welcome ann", "welcome bob"]
    );
}

#[tokio::test]
async fn the_containers_wait_in_async_code_without_blocking_the_thread() {
    let q = TBQueue::new(1);
    let q2 = q.clone();
    let consumer = tokio::spawn(async move {
        let mut got = Vec::new();
        for _ in 0..5 {
            got.push(atomically(|tx| q2.pop(tx)).await);
        }
        got
    });
    for i in 0..5 {
        atomically(|tx| q.push(tx, i)).await;
    }
    assert_eq!(consumer.await.unwrap(), vec![0, 1, 2, 3, 4]);
}
