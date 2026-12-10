//! A waiting transaction leaves nothing behind: its waker is taken back from every variable it read when it is woken, when it finishes and when it is
#![cfg(feature = "std")]
//! dropped. (A variable that never changes used to keep the waker of every transaction that ever waited on it.)

use church_stm::{RateWindow, TVar, atomically, atomically_blocking, check};
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll, Wake, Waker};

/// A waker that counts how often it is woken; how many clones of it exist is `Arc::strong_count`.
#[derive(Default)]
struct Counting(AtomicU32);

impl Wake for Counting {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn counting() -> (Arc<Counting>, Waker) {
    let c = Arc::new(Counting::default());
    (Arc::clone(&c), Waker::from(Arc::clone(&c)))
}

/// Clones of the waker held by someone other than the test (which holds two: `c` and `waker`).
fn held_elsewhere(c: &Arc<Counting>) -> usize {
    Arc::strong_count(c) - 2
}

#[test]
fn a_transaction_woken_through_one_variable_takes_its_waker_back_from_the_others() {
    // `settings` is read by every attempt and never changes; `flag` is what the transaction waits for
    let (settings, flag) = (TVar::new(1u32), TVar::new(false));
    let (c, waker) = counting();
    let mut cx = Context::from_waker(&waker);
    let mut fut = pin!(atomically(|tx| {
        let s = tx.read(&settings)?;
        check(tx.read(&flag)?)?;
        Ok(s)
    }));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(held_elsewhere(&c), 2, "one waker with each variable read");

    atomically_blocking(|tx| {
        tx.write(&flag, true);
        Ok(())
    });
    assert_eq!(c.0.load(Ordering::SeqCst), 1, "woken once, by the commit");
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(1));
    assert_eq!(
        held_elsewhere(&c),
        0,
        "the variable that never changed must not keep the waker"
    );
}

#[test]
fn a_waiting_transaction_that_is_dropped_leaves_no_waker_behind() {
    let (a, b) = (TVar::new(0u32), TVar::new(0u32));
    let (c, waker) = counting();
    let mut cx = Context::from_waker(&waker);
    {
        let mut fut = pin!(atomically(|tx| check(tx.read(&a)? + tx.read(&b)? > 0)));
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        assert_eq!(held_elsewhere(&c), 2);
    }
    assert_eq!(held_elsewhere(&c), 0, "dropping the future is a cancel");
    // and a later commit wakes no one
    atomically_blocking(|tx| {
        tx.write(&a, 1);
        Ok(())
    });
    assert_eq!(c.0.load(Ordering::SeqCst), 0);
}

#[test]
fn polling_a_waiting_transaction_again_keeps_one_waker_per_variable_and_follows_a_new_waker() {
    let flag = TVar::new(false);
    let (first, waker1) = counting();
    let (second, waker2) = counting();
    let mut fut = pin!(atomically(|tx| check(tx.read(&flag)?)));
    for _ in 0..3 {
        assert!(
            fut.as_mut()
                .poll(&mut Context::from_waker(&waker1))
                .is_pending()
        );
    }
    assert_eq!(held_elsewhere(&first), 1, "polled three times, one waker");
    // the task moved: only the new waker is kept, and it is the one woken
    assert!(
        fut.as_mut()
            .poll(&mut Context::from_waker(&waker2))
            .is_pending()
    );
    assert_eq!((held_elsewhere(&first), held_elsewhere(&second)), (0, 1));
    atomically_blocking(|tx| {
        tx.write(&flag, true);
        Ok(())
    });
    assert_eq!(
        (
            first.0.load(Ordering::SeqCst),
            second.0.load(Ordering::SeqCst)
        ),
        (0, 1)
    );
}

#[test]
fn two_transactions_of_one_task_waiting_on_the_same_variable_are_both_woken() {
    // both futures are polled with the same waker (as `join!` does); each must keep its own place in line, so one finishing or
    // leaving cannot take the other's wake-up with it
    let (shared, own) = (TVar::new(false), TVar::new(false));
    let (c, waker) = counting();
    let mut cx = Context::from_waker(&waker);
    let mut one = pin!(atomically(|tx| check(tx.read(&shared)? || tx.read(&own)?)));
    let mut two = pin!(atomically(|tx| check(tx.read(&shared)?)));
    assert!(one.as_mut().poll(&mut cx).is_pending());
    assert!(two.as_mut().poll(&mut cx).is_pending());
    // `one` is woken through its own variable and finishes: `two` must still be in line on `shared`
    atomically_blocking(|tx| {
        tx.write(&own, true);
        Ok(())
    });
    assert!(one.as_mut().poll(&mut cx).is_ready());
    let woken = c.0.load(Ordering::SeqCst);
    atomically_blocking(|tx| {
        tx.write(&shared, true);
        Ok(())
    });
    assert_eq!(
        c.0.load(Ordering::SeqCst),
        woken + 1,
        "`two` lost its wake-up"
    );
    assert!(two.as_mut().poll(&mut cx).is_ready());
    assert_eq!(held_elsewhere(&c), 0);
}

#[test]
fn counting_a_rate_window_with_nothing_to_forget_does_not_wake_those_waiting_on_it() {
    let window = RateWindow::new(1_000);
    atomically_blocking(|tx| window.try_acquire(tx, 1, 0));
    let (c, waker) = counting();
    let mut cx = Context::from_waker(&waker);
    // waits until the window has room again
    let mut fut = pin!(atomically(|tx| check(window.count(tx, 500)? == 0)));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    // neither a count nor a refused request changes the window while the request is still in it
    assert_eq!(atomically_blocking(|tx| window.count(tx, 600)), 1);
    assert!(!atomically_blocking(|tx| window.try_acquire(tx, 1, 700)));
    assert_eq!(c.0.load(Ordering::SeqCst), 0, "a read woke a waiter");
    // once the request has left the window a count forgets it, which is a change
    assert_eq!(atomically_blocking(|tx| window.count(tx, 1_000)), 0);
    assert_eq!(c.0.load(Ordering::SeqCst), 1);
}
