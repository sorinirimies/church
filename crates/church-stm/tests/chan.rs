//! `TChan`: a broadcast channel whose receive is a transaction step.
#![cfg(feature = "std")]

use church_stm::{TChan, TQueue, TVar, atomically, atomically_blocking};
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Wake, Waker};
use std::thread;

#[test]
fn every_receiver_gets_every_message_sent_after_it_subscribed_in_order() {
    let chan = TChan::<u32>::new();
    atomically_blocking(|tx| chan.send(tx, 0)); // before anyone listens: seen by no one
    let early = chan.subscribe();
    atomically_blocking(|tx| {
        chan.send(tx, 1)?;
        chan.send(tx, 2)
    });
    let late = chan.subscribe();
    atomically_blocking(|tx| chan.clone().send(tx, 3));

    let all = |r: &church_stm::TReceiver<u32>| {
        std::iter::from_fn(|| atomically_blocking(|tx| r.try_recv(tx))).collect::<Vec<_>>()
    };
    assert_eq!(
        atomically_blocking(|tx| early.peek(tx)),
        1,
        "peek leaves it"
    );
    assert!(!atomically_blocking(|tx| early.is_empty(tx)));
    assert_eq!(all(&early), [1, 2, 3]);
    assert_eq!(all(&late), [3]);
    assert!(atomically_blocking(|tx| early.is_empty(tx)));
    assert!(format!("{chan:?} {early:?}").contains("TChan"));
}

#[test]
fn a_fork_sees_everything_again_from_its_place_and_a_clone_shares_the_place() {
    let chan = TChan::<&str>::default();
    let first = chan.subscribe();
    atomically_blocking(|tx| {
        chan.send(tx, "a")?;
        chan.send(tx, "b")
    });
    assert_eq!(atomically_blocking(|tx| first.recv(tx)), "a");
    let fork = atomically_blocking(|tx| first.fork(tx));
    let shared = first.clone();
    // the clone and the original take from one place: "b" goes to one of them
    assert_eq!(atomically_blocking(|tx| shared.recv(tx)), "b");
    assert_eq!(atomically_blocking(|tx| first.try_recv(tx)), None);
    // the fork has its own place
    assert_eq!(atomically_blocking(|tx| fork.recv(tx)), "b");
    // a receiver made inside a transaction starts at what that transaction has sent so far
    let inside = atomically_blocking(|tx| {
        chan.send(tx, "c")?;
        let r = chan.subscribe_in(tx)?;
        chan.send(tx, "d")?;
        Ok(r)
    });
    assert_eq!(atomically_blocking(|tx| inside.recv(tx)), "d");
}

#[derive(Default)]
struct Wakes(AtomicU32);
impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn recv_waits_for_a_message_and_is_woken_by_the_send() {
    let chan = TChan::<u32>::new();
    let rx = chan.subscribe();
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let mut waiting = pin!(atomically(|tx| rx.recv(tx)));
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    atomically_blocking(|tx| chan.send(tx, 7));
    assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
    assert_eq!(waiting.as_mut().poll(&mut cx), std::task::Poll::Ready(7));
}

#[test]
fn a_message_is_taken_and_other_state_changed_in_one_step_or_not_at_all() {
    // what a channel behind a lock cannot do: receive, and record that it was handled, as one transaction; and wait on two sources at once
    let (orders, urgent) = (TChan::<u32>::new(), TQueue::<u32>::new());
    let rx = orders.subscribe();
    let handled = TVar::new(Vec::<u32>::new());
    let next = || {
        atomically_blocking(|tx| {
            let order = tx.or_else(|tx| urgent.pop(tx), |tx| rx.recv(tx))?;
            tx.modify(&handled, |mut h| {
                h.push(order);
                h
            })?;
            Ok(order)
        })
    };
    atomically_blocking(|tx| {
        orders.send(tx, 1)?;
        orders.send(tx, 2)?;
        urgent.push(tx, 99)
    });
    assert_eq!([next(), next(), next()], [99, 1, 2]);
    assert_eq!(handled.read_atomic(), [99, 1, 2]);

    // a failed transaction takes nothing: the message is still there
    atomically_blocking(|tx| orders.send(tx, 3));
    let refused: Result<(), &str> = church_stm::atomically_try_blocking(|tx| {
        let _ = rx.recv(tx)?;
        Ok(Err("cannot handle it now"))
    });
    assert!(refused.is_err());
    assert_eq!(next(), 3);
}

#[test]
fn many_senders_and_receivers_lose_nothing_and_keep_each_senders_order() {
    const SENDERS: u32 = 4;
    const EACH: u32 = 2_000;
    let chan = TChan::<(u32, u32)>::new();
    let receivers: Vec<_> = (0..3).map(|_| chan.subscribe()).collect();
    let senders: Vec<_> = (0..SENDERS)
        .map(|s| {
            let chan = chan.clone();
            thread::spawn(move || {
                for n in 0..EACH {
                    atomically_blocking(|tx| chan.send(tx, (s, n)));
                }
            })
        })
        .collect();
    let readers: Vec<_> = receivers
        .into_iter()
        .map(|rx| {
            thread::spawn(move || {
                let mut next = [0u32; SENDERS as usize];
                for _ in 0..SENDERS * EACH {
                    let (s, n) = atomically_blocking(|tx| rx.recv(tx));
                    assert_eq!(n, next[s as usize], "sender {s} out of order");
                    next[s as usize] += 1;
                }
                next
            })
        })
        .collect();
    for s in senders {
        s.join().expect("a sender");
    }
    for r in readers {
        assert_eq!(r.join().expect("a receiver"), [EACH; SENDERS as usize]);
    }
}

#[test]
fn a_receiver_far_behind_is_dropped_without_overflowing_the_stack_and_frees_what_only_it_held() {
    let chan = TChan::<Arc<()>>::new();
    let behind = chan.subscribe();
    let ahead = chan.subscribe();
    let token = Arc::new(());
    for _ in 0..300 {
        atomically_blocking(|tx| (0..1_000).try_for_each(|_| chan.send(tx, Arc::clone(&token))));
    }
    assert_eq!(Arc::strong_count(&token), 300_001);
    // the one that keeps up holds nothing back
    while atomically_blocking(|tx| ahead.try_recv(tx)).is_some() {}
    assert_eq!(
        Arc::strong_count(&token),
        300_001,
        "the slow one still needs them all"
    );
    drop(behind);
    assert_eq!(
        Arc::strong_count(&token),
        1,
        "passed by every receiver: freed"
    );
}

#[test]
fn dropping_one_slow_receiver_keeps_what_another_still_needs() {
    let chan = TChan::<Arc<()>>::new();
    let (first, second) = (chan.subscribe(), chan.subscribe());
    let token = Arc::new(());
    atomically_blocking(|tx| (0..10).try_for_each(|_| chan.send(tx, Arc::clone(&token))));
    // `second` is four messages further on
    for _ in 0..4 {
        let _ = atomically_blocking(|tx| second.recv(tx));
    }
    drop(first);
    assert_eq!(
        Arc::strong_count(&token),
        7,
        "the six `second` has not read, and ours"
    );
    assert_eq!(
        std::iter::from_fn(|| atomically_blocking(|tx| second.try_recv(tx))).count(),
        6
    );
}
