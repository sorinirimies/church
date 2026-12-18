//! A transaction that keeps losing, step by step. The starvation guard: a transaction that lost [`STARVED_AFTER`] attempts in a row runs its next attempt alone, and while it does no commit
//! from another thread gets through. A helper thread makes every attempt lose on demand, so the count is exact and nothing depends on timing except the one
//! check that the helper is held back (it cannot finish while the attempt runs alone, however long the test waits).
//!
//! And the executor turn: after a number of lost attempts in one poll a transaction returns `Pending` (waking itself) instead of spinning on.
//!
//! Its own test binary: the gate is global, and a transaction running alone in another test of the same binary would hold the helper back too.
#![cfg(feature = "std")]

use church_stm::{Site, TVar, atomically, atomically_now};
use std::future::Future;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::Duration;

/// The attempts lost in a row before a transaction runs alone (`run::STARVED_AFTER`).
const STARVED_AFTER: u32 = 24;

/// The lost attempts in one poll after which a transaction gives the executor a turn (`run::CONFLICTS_BEFORE_YIELD`).
const CONFLICTS_BEFORE_YIELD: u32 = 64;

/// One test at a time: both claim the gate.
static SERIAL: Mutex<()> = Mutex::new(());

/// A thread that writes `var` each time it is asked to, and says when the write is in.
fn helper(var: &TVar<u64>) -> (Sender<u64>, Receiver<()>, thread::JoinHandle<()>) {
    let (ask, asked) = mpsc::channel::<u64>();
    let (done, written) = mpsc::channel();
    let var = var.clone();
    let handle = thread::spawn(move || {
        for value in asked {
            var.write_atomic(value);
            if done.send(()).is_err() {
                return;
            }
        }
    });
    (ask, written, handle)
}

/// What one attempt does: read `var`, have the helper write it, and wait for that write (the attempt also writes, or it would be read-only and commit as it is). Before the guard the write goes in at once and the attempt loses;
/// on the attempt that runs alone the write is held back until the attempt ends.
fn attempt(attempt: u32, ask: &Sender<u64>, written: &Receiver<()>) {
    ask.send(u64::from(attempt)).expect("the helper is there");
    if attempt <= STARVED_AFTER {
        written
            .recv_timeout(Duration::from_secs(20))
            .unwrap_or_else(|_| {
                panic!("attempt {attempt} ran alone: the helper's write was held back")
            });
    } else {
        assert!(
            written.recv_timeout(Duration::from_millis(200)).is_err(),
            "attempt {attempt} should run alone, but another thread committed beside it"
        );
    }
}

#[test]
fn atomically_now_runs_alone_exactly_after_the_lost_attempts_and_no_commit_gets_in_beside_it() {
    let _serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    let (var, out) = (TVar::new(0u64), TVar::new(0u64));
    let (ask, written, handle) = helper(&var);
    let mut attempts = 0u32;
    let seen = atomically_now(|tx| {
        attempts += 1;
        let seen = tx.read(&var)?;
        attempt(attempts, &ask, &written);
        tx.write(&out, seen);
        Ok(seen)
    });
    assert_eq!(
        attempts,
        STARVED_AFTER + 1,
        "it ends on the first attempt alone"
    );
    assert_eq!(
        seen,
        u64::from(STARVED_AFTER),
        "it read the last write that got in before it"
    );
    // the held-back write goes in once the attempt is over
    written
        .recv_timeout(Duration::from_secs(20))
        .expect("the held-back write");
    assert_eq!(var.read_atomic(), u64::from(STARVED_AFTER + 1));
    drop(ask);
    handle.join().expect("the helper");
}

#[test]
fn a_site_counts_the_attempt_it_ran_alone_and_the_conflicts_before_it() {
    let _serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    let (var, out) = (TVar::new(0u64), TVar::new(0u64));
    let (ask, written, handle) = helper(&var);
    let site = Site::new("starved");
    let mut attempts = 0u32;
    site.atomically_blocking(|tx| {
        attempts += 1;
        let seen = tx.read(&var)?;
        attempt(attempts, &ask, &written);
        tx.write(&out, seen);
        Ok(seen)
    });
    let stats = site.stats();
    let lost = u64::from(STARVED_AFTER);
    assert_eq!(
        (stats.attempts, stats.conflicts, stats.alone, stats.commits),
        (lost + 1, lost, 1, 1)
    );
    written
        .recv_timeout(Duration::from_secs(20))
        .expect("the held-back write");
    drop(ask);
    handle.join().expect("the helper");
}

/// A transaction that loses every attempt by its own hand (it writes, outside itself, a variable it read): no other thread is involved, so only the turn it
/// gives the executor after [\`CONFLICTS_BEFORE_YIELD\`] lost attempts in one poll tells it from a loop that never gives the thread back.
fn poll_losing(read_again: bool) {
    let (var, out) = (TVar::new(0u64), TVar::new(0u64));
    let mut attempts = 0u32;
    let mut run = std::pin::pin!(atomically(|tx| {
        attempts += 1;
        let seen = tx.read(&var)?;
        if attempts <= CONFLICTS_BEFORE_YIELD {
            var.write_atomic(seen + 1);
            if read_again {
                // read after the write: newer than the transaction may see, so the attempt stops here
                tx.read(&var)?;
            }
        }
        tx.write(&out, seen);
        Ok(attempts)
    }));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        run.as_mut().poll(&mut cx).is_pending(),
        "after {CONFLICTS_BEFORE_YIELD} lost attempts it gives the executor a turn"
    );
    assert_eq!(
        run.as_mut().poll(&mut cx),
        Poll::Ready(CONFLICTS_BEFORE_YIELD + 1),
        "not before: the next poll ends it"
    );
}

#[test]
fn a_transaction_whose_commit_keeps_failing_gives_the_executor_a_turn_after_64_in_one_poll() {
    let _serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    poll_losing(false);
}

#[test]
fn a_transaction_whose_reads_keep_failing_gives_the_executor_a_turn_after_64_in_one_poll() {
    let _serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    poll_losing(true);
}
