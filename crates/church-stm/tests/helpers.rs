//! The ported helpers (counter, gauge, state machine, semaphore, rate window): their own rules, and that they compose in one transaction.
#![cfg(feature = "std")]

use church_stm::{
    Counter, Gauge, RateWindow, Semaphore, StateMachine, TVar, atomically, atomically_blocking,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;
use std::time::Duration;

#[test]
fn a_counter_counts_and_saturates_instead_of_wrapping() {
    let c = Counter::new(0);
    assert_eq!(atomically_blocking(|tx| c.increment(tx)), 1);
    assert_eq!(atomically_blocking(|tx| c.add(tx, 10)), 11);
    assert_eq!(atomically_blocking(|tx| c.decrement(tx)), 10);
    atomically_blocking(|tx| {
        c.set(tx, i64::MAX - 1);
        Ok(())
    });
    assert_eq!(atomically_blocking(|tx| c.add(tx, 100)), i64::MAX);
    assert_eq!(c.value(), i64::MAX);
}

#[test]
fn a_gauge_tracks_its_extremes_and_ignores_nan() {
    let g = Gauge::new(5.0);
    for v in [7.5, 2.0, f64::NAN, 4.0] {
        atomically_blocking(|tx| g.set(tx, v));
    }
    let (now, lo, hi) = atomically_blocking(|tx| Ok((g.get(tx)?, g.min(tx)?, g.max(tx)?)));
    assert_eq!((now, lo, hi), (4.0, 2.0, 7.5));
    assert_eq!(g.value(), 4.0);
}

#[test]
fn a_rate_window_says_how_long_until_there_is_room() {
    let w = RateWindow::new(1_000);
    assert_eq!(
        atomically_blocking(|tx| w.acquire_or_wait(tx, 2, 100)),
        Ok(())
    );
    assert_eq!(
        atomically_blocking(|tx| w.acquire_or_wait(tx, 2, 400)),
        Ok(())
    );
    // full: the request of 100 leaves at 1100
    assert_eq!(
        atomically_blocking(|tx| w.acquire_or_wait(tx, 2, 600)),
        Err(500)
    );
    assert_eq!(
        atomically_blocking(|tx| w.acquire_or_wait(tx, 2, 1_099)),
        Err(1)
    );
    assert_eq!(
        atomically_blocking(|tx| w.acquire_or_wait(tx, 2, 1_100)),
        Ok(())
    );
    // nothing is ever allowed: wait a whole window, not for ever and not zero
    let none = RateWindow::new(1_000);
    assert_eq!(
        atomically_blocking(|tx| none.acquire_or_wait(tx, 0, 5)),
        Err(1_000)
    );
}

#[test]
fn a_rate_window_that_never_forgets_says_so_without_overflowing() {
    // a window as long as the clock: the request never leaves it, and the wait is the rest of time, not a wrapped sum
    let w = RateWindow::new(u64::MAX);
    assert_eq!(
        atomically_blocking(|tx| w.acquire_or_wait(tx, 1, 10)),
        Ok(())
    );
    assert_eq!(
        atomically_blocking(|tx| w.acquire_or_wait(tx, 1, 25)),
        Err(u64::MAX - 25)
    );
}

#[test]
fn a_tset_keeps_what_it_is_told_to_and_can_be_emptied() {
    let s = church_stm::TSet::<u32>::new();
    atomically_blocking(|tx| (0..10).try_for_each(|n| s.insert(tx, n).map(drop)));
    assert_eq!(atomically_blocking(|tx| s.retain(tx, |n| n % 3 == 0)), 6);
    assert_eq!(atomically_blocking(|tx| s.len(tx)), 4);
    atomically_blocking(|tx| s.clear(tx));
    assert!(atomically_blocking(|tx| s.is_empty(tx)));
}

#[test]
fn a_variable_can_be_set_changed_and_swapped_without_writing_out_a_transaction() {
    let v = TVar::new(1u32);
    v.write_atomic(5);
    assert_eq!(v.modify_atomic(|n| n * 2), 10);
    assert_eq!(v.swap_atomic(3), 10);
    assert_eq!(v.read_atomic(), 3);
    // and a waiter on it is woken like by any other commit
    let waiter = {
        let v = v.clone();
        thread::spawn(move || {
            atomically_blocking(|tx| {
                let n = tx.read(&v)?;
                church_stm::check(n > 100)?;
                Ok(n)
            })
        })
    };
    thread::sleep(Duration::from_millis(20));
    v.write_atomic(101);
    assert_eq!(waiter.join().expect("the waiter"), 101);
}

#[test]
fn a_gauge_that_starts_at_nan_takes_its_extremes_from_the_first_real_value() {
    let g = Gauge::new(f64::NAN);
    atomically_blocking(|tx| g.set(tx, 3.0));
    atomically_blocking(|tx| g.set(tx, -1.0));
    let (min, max) = atomically_blocking(|tx| Ok((g.min(tx)?, g.max(tx)?)));
    assert_eq!((min, max), (-1.0, 3.0));
}

#[test]
fn of_many_threads_racing_for_one_transition_exactly_one_wins() {
    #[derive(Clone, PartialEq, Debug)]
    enum S {
        Idle,
        Running,
    }
    let m = StateMachine::new(S::Idle);
    let wins = Arc::new(AtomicU32::new(0));
    let handles: Vec<_> = (0..16)
        .map(|_| {
            let (m, wins) = (m.clone(), Arc::clone(&wins));
            thread::spawn(move || {
                if atomically_blocking(|tx| m.transition_if(tx, &S::Idle, S::Running)) {
                    wins.fetch_add(1, Ordering::SeqCst);
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!((wins.load(Ordering::SeqCst), m.state()), (1, S::Running));
}

#[test]
fn a_waiter_on_a_state_is_woken_by_the_transition() {
    let m = StateMachine::new("starting");
    let m2 = m.clone();
    let waiter = thread::spawn(move || atomically_blocking(|tx| m2.await_state(tx, &"ready")));
    thread::sleep(Duration::from_millis(60));
    assert!(!waiter.is_finished());
    atomically_blocking(|tx| {
        m.transition(tx, "ready");
        Ok(())
    });
    waiter.join().unwrap();
}

#[test]
fn a_semaphore_never_gives_out_more_than_it_has_and_a_release_beyond_the_maximum_is_ignored() {
    let s = Semaphore::new(2);
    assert!(atomically_blocking(|tx| s.try_acquire(tx)));
    assert!(atomically_blocking(|tx| s.try_acquire(tx)));
    assert!(!atomically_blocking(|tx| s.try_acquire(tx)), "none left");
    for _ in 0..5 {
        atomically_blocking(|tx| s.release(tx));
    }
    assert_eq!(s.available_now(), 2, "extra releases do not mint permits");
}

#[test]
fn a_blocked_acquire_waits_for_a_release_and_at_most_the_permits_run_at_once() {
    let s = Semaphore::new(3);
    let (running, peak) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    let handles: Vec<_> = (0..12)
        .map(|_| {
            let (s, running, peak) = (s.clone(), Arc::clone(&running), Arc::clone(&peak));
            thread::spawn(move || {
                atomically_blocking(|tx| s.acquire(tx));
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                thread::sleep(Duration::from_millis(5));
                running.fetch_sub(1, Ordering::SeqCst);
                atomically_blocking(|tx| s.release(tx));
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert!(
        peak.load(Ordering::SeqCst) <= 3,
        "peak {}",
        peak.load(Ordering::SeqCst)
    );
    assert_eq!(s.available_now(), 3);
}

#[test]
fn a_rate_window_admits_up_to_the_limit_per_window_and_forgets_old_requests() {
    let w = RateWindow::new(1_000);
    let take = |at: u64| atomically_blocking(|tx| w.try_acquire(tx, 2, at));
    assert!(take(0) && take(100));
    assert!(!take(200), "two in the window already");
    assert!(!take(999));
    assert!(take(1_000), "the one at 0 has left the window");
    assert_eq!(atomically_blocking(|tx| w.count(tx, 1_050)), 2);
    atomically_blocking(|tx| {
        w.reset(tx);
        Ok(())
    });
    assert_eq!(atomically_blocking(|tx| w.count(tx, 1_050)), 0);
}

#[test]
fn helpers_and_your_own_variables_change_together_in_one_transaction() {
    // admit a request: take a permit, count it, and record it in a log: all or none
    let sem = Semaphore::new(1);
    let admitted = Counter::new(0);
    let log = TVar::new(Vec::<&str>::new());
    let admit = |name: &'static str| {
        atomically_blocking(|tx| {
            if !sem.try_acquire(tx)? {
                return Ok(false);
            }
            admitted.increment(tx)?;
            tx.modify(&log, |mut l| {
                l.push(name);
                l
            })?;
            Ok(true)
        })
    };
    assert!(admit("a"));
    assert!(!admit("b"), "no permit: nothing was counted or logged");
    assert_eq!((admitted.value(), log.read_atomic()), (1, vec!["a"]));
}

#[tokio::test]
async fn acquire_now_works_in_async_code() {
    let s = Semaphore::new(1);
    s.acquire_now().await;
    let s2 = s.clone();
    let waiter = tokio::spawn(async move {
        s2.acquire_now().await;
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!waiter.is_finished());
    atomically(|tx| s.release(tx)).await;
    waiter.await.unwrap();
}

#[test]
fn atomically_now_runs_on_the_spot_under_contention_and_refuses_to_wait() {
    let counter = TVar::new(0u64);
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let counter = counter.clone();
            thread::spawn(move || {
                for _ in 0..2_000 {
                    church_stm::atomically_now(|tx| tx.modify(&counter, |n| n + 1).map(drop));
                }
            })
        })
        .collect();
    for t in threads {
        t.join().expect("a thread");
    }
    assert_eq!(counter.read_atomic(), 16_000);
    let waits = std::panic::catch_unwind(|| {
        church_stm::atomically_now(|tx| church_stm::check(tx.read(&counter)? == 0))
    });
    assert!(
        waits.is_err(),
        "a transaction that waits is refused, not left to hang"
    );
}
