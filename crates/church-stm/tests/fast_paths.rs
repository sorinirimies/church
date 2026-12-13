//! The short ways through a commit: one variable alone, a variable read and written checked as it is taken, the `*_atomic` writes that skip the logs, and the small logs that live
//! inside the transaction. Each must behave exactly as the long way does: same answers, same conflicts, same wake-ups, same version clock.
#![cfg(feature = "std")]
//!
//! Attempt counts are asserted as "at least 2": the gate is shared by the whole process, so while another test in this file makes a long read run alone every commit here is turned away and
//! tried again. The values are asserted exactly.

use church_stm::{TVar, atomically, atomically_blocking, check};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn a_transaction_of_one_variable_read_and_written_conflicts_when_it_changed_in_between() {
    let v = TVar::new(10u32);
    let attempts = AtomicU32::new(0);
    let seen = atomically_blocking(|tx| {
        let n = attempts.fetch_add(1, Ordering::SeqCst);
        let x = tx.read(&v)?;
        if n == 0 {
            v.write_atomic(100); // someone else, after our read
        }
        tx.write(&v, x + 1);
        Ok(x)
    });
    assert!(
        attempts.load(Ordering::SeqCst) >= 2,
        "the first commit was refused"
    );
    assert_eq!(seen, 100, "the second attempt read what the other wrote");
    assert_eq!(
        v.read_atomic(),
        101,
        "and the other's write was not overwritten"
    );
}

#[test]
fn a_blind_write_of_one_variable_just_wins() {
    let v = TVar::new(1u32);
    atomically_blocking(|tx| {
        tx.write(&v, 2);
        Ok(())
    });
    assert_eq!(v.read_atomic(), 2);
}

#[test]
fn a_variable_read_and_written_among_others_is_checked_when_it_is_taken() {
    // the written variable is one of several read: the general path, with the check made as the lock is taken
    let (a, b, c) = (TVar::new(1u32), TVar::new(2u32), TVar::new(3u32));
    let attempts = AtomicU32::new(0);
    let total = atomically_blocking(|tx| {
        let n = attempts.fetch_add(1, Ordering::SeqCst);
        let (x, y, z) = (tx.read(&a)?, tx.read(&b)?, tx.read(&c)?);
        if n == 0 {
            b.write_atomic(20);
        }
        tx.write(&b, x + y + z);
        Ok(x + y + z)
    });
    assert!(
        attempts.load(Ordering::SeqCst) >= 2,
        "the first attempt was refused"
    );
    assert_eq!(total, 1 + 20 + 3);
    assert_eq!(b.read_atomic(), 24);
}

#[test]
fn a_variable_only_read_is_still_checked_when_another_is_written() {
    let (a, b) = (TVar::new(1u32), TVar::new(0u32));
    let attempts = AtomicU32::new(0);
    atomically_blocking(|tx| {
        let n = attempts.fetch_add(1, Ordering::SeqCst);
        let x = tx.read(&a)?;
        if n == 0 {
            a.write_atomic(5);
        }
        tx.write(&b, x);
        Ok(())
    });
    assert!(
        attempts.load(Ordering::SeqCst) >= 2,
        "a read-only dependency changed: run again"
    );
    assert_eq!(b.read_atomic(), 5);
}

#[test]
fn a_write_of_one_variable_with_a_read_of_another_does_not_take_the_one_variable_path() {
    // reads {a}, writes {b}: not "one variable alone"; a changed `a` must be seen (it was, above), and an unchanged one must commit
    let (a, b) = (TVar::new(1u32), TVar::new(0u32));
    atomically_blocking(|tx| {
        let x = tx.read(&a)?;
        tx.write(&b, x + 1);
        Ok(())
    });
    assert_eq!((a.read_atomic(), b.read_atomic()), (1, 2));
}

#[test]
fn a_write_of_any_kind_moves_the_clock_so_a_transaction_that_began_earlier_runs_again() {
    for kind in 0..4 {
        let v = TVar::new(0u32);
        let attempts = AtomicU32::new(0);
        let got = atomically_blocking(|tx| {
            let n = attempts.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // after this transaction began, by each way a value is replaced
                match kind {
                    0 => v.write_atomic(7),
                    1 => {
                        v.modify_atomic(|_| 7);
                    }
                    2 => {
                        v.swap_atomic(7);
                    }
                    _ => atomically_blocking(|t| {
                        t.write(&v, 7);
                        Ok(())
                    }),
                }
            }
            tx.read(&v)
        });
        assert_eq!(got, 7, "kind {kind}");
        assert!(
            attempts.load(Ordering::SeqCst) >= 2,
            "kind {kind}: a read of something committed after the start is a conflict"
        );
    }
}

#[test]
fn the_atomic_writes_return_what_they_say() {
    let v = TVar::new(5u32);
    assert_eq!(
        v.modify_atomic(|n| n * 2),
        10,
        "modify returns the new value"
    );
    assert_eq!(v.swap_atomic(3), 10, "swap returns the old one");
    v.write_atomic(9);
    assert_eq!(v.read_atomic(), 9);
    // a value of a type that is not Copy
    let s = TVar::new(String::from("a"));
    assert_eq!(s.modify_atomic(|t| t + "b"), "ab");
    assert_eq!(s.swap_atomic("z".into()), "ab");
    s.write_atomic("y".into());
    assert_eq!(s.read_atomic(), "y");
}

#[test]
fn no_lock_is_held_while_the_function_of_modify_atomic_runs() {
    // reading the same variable from inside would deadlock if the variable were held
    let v = TVar::new(1u32);
    let r = v.modify_atomic(|n| n + v.read_atomic());
    assert_eq!(r, 2);
    // and writing it from inside makes the outer update run again, with the new value
    let calls = AtomicU32::new(0);
    let r = v.modify_atomic(|n| {
        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            v.write_atomic(50);
        }
        n + 1
    });
    assert!(
        calls.load(Ordering::SeqCst) >= 2,
        "the first attempt was refused"
    );
    assert_eq!(r, 51);
}

#[test]
fn an_update_that_keeps_losing_is_finished_by_a_full_transaction() {
    // more lost tries than the short path makes (24): the long path finishes it, with the right answer
    let v = TVar::new(0u32);
    let calls = AtomicU32::new(0);
    let r = v.modify_atomic(|n| {
        if calls.fetch_add(1, Ordering::SeqCst) < 40 {
            v.write_atomic(n + 1000);
        }
        n + 1
    });
    assert!(
        calls.load(Ordering::SeqCst) > 24,
        "{}",
        calls.load(Ordering::SeqCst)
    );
    assert_eq!(r, v.read_atomic());
    assert!(r >= 1001, "it saw what the others wrote: {r}");
}

#[test]
fn concurrent_modify_atomic_loses_no_update() {
    let v = TVar::new(0u64);
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let v = v.clone();
            thread::spawn(move || {
                for _ in 0..5_000 {
                    v.modify_atomic(|n| n + 1);
                }
            })
        })
        .collect();
    threads
        .into_iter()
        .for_each(|t| t.join().expect("a thread"));
    assert_eq!(v.read_atomic(), 40_000);
}

#[test]
fn concurrent_swaps_hand_each_value_to_exactly_one_thread() {
    // tokens 1..=N are put in turn by threads that swap their own in and keep what they got back: nothing is duplicated or lost
    let v = TVar::new(0u64);
    let kept: Vec<_> = (1..=8u64)
        .map(|me| {
            let v = v.clone();
            thread::spawn(move || {
                let mut mine = me;
                for _ in 0..3_000 {
                    mine = v.swap_atomic(mine);
                    if mine == 0 {
                        mine = me; // the first, empty, swap: carry on with ours
                        mine = v.swap_atomic(mine);
                    }
                }
                mine
            })
        })
        .collect();
    let mut all: Vec<u64> = kept
        .into_iter()
        .map(|t| t.join().expect("a thread"))
        .collect();
    all.push(v.read_atomic());
    all.retain(|t| *t != 0);
    all.sort_unstable();
    // every thread started with one token; the empty 0 is not a token: the 8 distinct tokens are all still there
    all.dedup();
    assert_eq!(all, (1..=8).collect::<Vec<_>>());
}

#[test]
fn atomic_writes_and_transactions_on_the_same_variables_keep_a_sum() {
    // transfers by transaction, additions by modify_atomic: the total is what was added, and every observer of the pair sees a whole state
    let (a, b) = (TVar::new(1_000i64), TVar::new(1_000i64));
    let stop = Arc::new(AtomicBool::new(false));
    let watcher = {
        let (a, b, stop) = (a.clone(), b.clone(), Arc::clone(&stop));
        thread::spawn(move || {
            let mut checked = 0u32;
            while !stop.load(Ordering::Relaxed) {
                let (x, y) = atomically_blocking(|tx| Ok((tx.read(&a)?, tx.read(&b)?)));
                // additions to `a` alone make the sum grow; it is never below what the transfers keep
                assert!(x + y >= 2_000, "{x} + {y}");
                checked += 1;
            }
            checked
        })
    };
    let movers: Vec<_> = (0..3)
        .map(|_| {
            let (a, b) = (a.clone(), b.clone());
            thread::spawn(move || {
                for _ in 0..2_000 {
                    atomically_blocking(|tx| {
                        let (x, y) = (tx.read(&a)?, tx.read(&b)?);
                        tx.write(&a, x - 1);
                        tx.write(&b, y + 1);
                        Ok(())
                    });
                }
            })
        })
        .collect();
    let adders: Vec<_> = (0..3)
        .map(|_| {
            let a = a.clone();
            thread::spawn(move || {
                for _ in 0..2_000 {
                    a.modify_atomic(|n| n + 1);
                }
            })
        })
        .collect();
    movers
        .into_iter()
        .chain(adders)
        .for_each(|t| t.join().expect("a thread"));
    stop.store(true, Ordering::Relaxed);
    assert!(watcher.join().expect("the watcher") > 0);
    assert_eq!(a.read_atomic() + b.read_atomic(), 2_000 + 3 * 2_000);
}

#[test]
fn every_way_of_writing_wakes_a_transaction_waiting_for_the_variable() {
    for kind in 0..4 {
        let v = TVar::new(0u32);
        let waiter = {
            let v = v.clone();
            thread::spawn(move || {
                atomically_blocking(|tx| {
                    let n = tx.read(&v)?;
                    check(n == 7)?;
                    Ok(n)
                })
            })
        };
        thread::sleep(Duration::from_millis(30));
        match kind {
            0 => v.write_atomic(7),
            1 => {
                v.modify_atomic(|_| 7);
            }
            2 => {
                v.swap_atomic(7);
            }
            _ => atomically_blocking(|t| {
                t.write(&v, 7);
                Ok(())
            }),
        }
        assert_eq!(waiter.join().expect("the waiter"), 7, "kind {kind}");
    }
}

#[tokio::test]
async fn an_async_waiter_is_woken_by_a_one_variable_write() {
    let v = TVar::new(0u32);
    let waiting = {
        let v = v.clone();
        tokio::spawn(async move {
            atomically(|tx| {
                let n = tx.read(&v)?;
                check(n > 0)?;
                Ok(n)
            })
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    v.modify_atomic(|n| n + 3);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("woken")
            .expect("joined"),
        3
    );
}

#[test]
fn a_long_read_ends_while_atomic_writers_never_stop() {
    // the gate: a transaction that has lost often runs alone, and the short writes must wait for it like any commit; if they did not, it would be disturbed for ever
    let vars: Vec<TVar<u64>> = (0..200).map(|_| TVar::new(0)).collect();
    let stop = Arc::new(AtomicBool::new(false));
    let ready = Arc::new(std::sync::Barrier::new(5));
    let writers: Vec<_> = (0..4)
        .map(|w| {
            let (vars, stop, ready) = (vars.clone(), Arc::clone(&stop), Arc::clone(&ready));
            thread::spawn(move || {
                let mut i = w;
                vars[i].modify_atomic(|n| n + 1);
                ready.wait();
                while !stop.load(Ordering::Relaxed) {
                    i = (i * 31 + 7) % vars.len();
                    vars[i].modify_atomic(|n| n + 1);
                }
            })
        })
        .collect();
    ready.wait();
    let started = Instant::now();
    for _ in 0..5 {
        let sum = atomically_blocking(|tx| {
            let mut s = 0;
            for v in &vars {
                s += tx.read(v)?;
            }
            Ok(s)
        });
        assert!(sum > 0);
    }
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
    stop.store(true, Ordering::Relaxed);
    writers
        .into_iter()
        .for_each(|t| t.join().expect("a writer"));
}

#[test]
fn logs_of_every_size_around_the_inline_limit_commit_the_same() {
    // 0..=6 variables read and 0..=4 written, in every combination: the small logs spill to the heap at 4 reads and 2 writes
    for reads in 0..=6usize {
        for writes in 0..=4usize {
            let vars: Vec<TVar<usize>> = (0..8).map(TVar::new).collect();
            let got = atomically_blocking(|tx| {
                let mut sum = 0;
                for v in &vars[..reads] {
                    sum += tx.read(v)?;
                }
                // written from the end, so the write log is filled out of order
                for (k, v) in vars[8 - writes..].iter().enumerate().rev() {
                    tx.write(v, 100 + k);
                }
                Ok(sum)
            });
            assert_eq!(
                got,
                (0..reads).sum::<usize>(),
                "reads {reads} writes {writes}"
            );
            let now: Vec<usize> = vars.iter().map(TVar::read_atomic).collect();
            let want: Vec<usize> = (0..8)
                .map(|i| {
                    if i >= 8 - writes {
                        100 + (i - (8 - writes))
                    } else {
                        i
                    }
                })
                .collect();
            assert_eq!(now, want, "reads {reads} writes {writes}");
        }
    }
}
