//! Exhaustive interleaving checks with loom: every way two or three threads can interleave their transactions, not a sample.
#![cfg(feature = "std")]
//!
//! Run with `RUSTFLAGS="--cfg loom" cargo test -p church-stm --release --test loom`. Without that flag this file holds nothing.
#![cfg(loom)]

use church_stm::{TVar, atomically_blocking, check};
use loom::sync::Arc;
use loom::thread;

#[test]
fn two_writers_to_two_variables_leave_them_equal_and_neither_update_is_lost() {
    loom::model(|| {
        let (a, b) = (TVar::new(0u32), TVar::new(0u32));
        let ts: Vec<_> = (0..2)
            .map(|_| {
                let (a, b) = (a.clone(), b.clone());
                thread::spawn(move || {
                    atomically_blocking(|tx| {
                        let n = tx.read(&a)? + 1;
                        tx.write(&a, n);
                        tx.write(&b, n);
                        Ok(())
                    });
                })
            })
            .collect();
        for t in ts {
            t.join().unwrap();
        }
        assert_eq!((a.read_atomic(), b.read_atomic()), (2, 2));
    });
}

#[test]
fn a_reader_never_sees_half_of_a_commit() {
    loom::model(|| {
        let (a, b) = (TVar::new(0u32), TVar::new(0u32));
        let writer = {
            let (a, b) = (a.clone(), b.clone());
            thread::spawn(move || {
                atomically_blocking(|tx| {
                    tx.write(&a, 1);
                    tx.write(&b, 1);
                    Ok(())
                });
            })
        };
        let seen = atomically_blocking(|tx| Ok((tx.read(&a)?, tx.read(&b)?)));
        assert_eq!(seen.0, seen.1, "saw half of a commit: {seen:?}");
        writer.join().unwrap();
    });
}

#[test]
fn a_retry_is_woken_by_the_commit_that_makes_its_condition_true_with_no_lost_wake_up() {
    loom::model(|| {
        let flag = TVar::new(false);
        let waiter = {
            let flag = flag.clone();
            thread::spawn(move || {
                atomically_blocking(|tx| check(tx.read(&flag)?));
            })
        };
        atomically_blocking(|tx| {
            tx.write(&flag, true);
            Ok(())
        });
        // if the wake-up could be lost, some interleaving leaves the waiter parked forever and loom reports a deadlock here
        waiter.join().unwrap();
    });
}

#[test]
fn two_takers_and_one_item_exactly_one_gets_it() {
    loom::model(|| {
        let slot = TVar::new(Some(7u32));
        let taken = Arc::new(loom::sync::atomic::AtomicU32::new(0));
        let ts: Vec<_> = (0..2)
            .map(|_| {
                let (slot, taken) = (slot.clone(), Arc::clone(&taken));
                thread::spawn(move || {
                    let got = atomically_blocking(|tx| {
                        let v = tx.read(&slot)?;
                        if v.is_some() {
                            tx.write(&slot, None);
                        }
                        Ok(v)
                    });
                    if got.is_some() {
                        taken.fetch_add(1, loom::sync::atomic::Ordering::SeqCst);
                    }
                })
            })
            .collect();
        for t in ts {
            t.join().unwrap();
        }
        assert_eq!(taken.load(loom::sync::atomic::Ordering::SeqCst), 1);
    });
}

#[test]
fn a_waiter_on_two_variables_is_woken_by_either_and_never_left_asleep() {
    // the waiter registers with both variables and takes its registration back when it runs again: whichever commit comes first, and however the
    // re-registration interleaves with the other commit, it must end
    loom::model(|| {
        let (a, b) = (TVar::new(false), TVar::new(false));
        let waiter = {
            let (a, b) = (a.clone(), b.clone());
            thread::spawn(move || {
                atomically_blocking(|tx| {
                    let (x, y) = (tx.read(&a)?, tx.read(&b)?);
                    check(x && y)
                });
            })
        };
        atomically_blocking(|tx| {
            tx.write(&a, true);
            Ok(())
        });
        atomically_blocking(|tx| {
            tx.write(&b, true);
            Ok(())
        });
        waiter.join().unwrap();
    });
}

#[test]
fn two_modify_atomic_calls_lose_no_update() {
    loom::model(|| {
        let v = TVar::new(0u32);
        let ts: Vec<_> = (0..2)
            .map(|_| {
                let v = v.clone();
                thread::spawn(move || {
                    v.modify_atomic(|n| n + 1);
                })
            })
            .collect();
        for t in ts {
            t.join().unwrap();
        }
        assert_eq!(v.read_atomic(), 2);
    });
}

#[test]
fn a_modify_atomic_and_a_transaction_on_the_same_variable_lose_no_update() {
    loom::model(|| {
        let v = TVar::new(0u32);
        let t = {
            let v = v.clone();
            thread::spawn(move || {
                atomically_blocking(|tx| tx.modify(&v, |n| n + 1).map(drop));
            })
        };
        v.modify_atomic(|n| n + 1);
        t.join().unwrap();
        assert_eq!(v.read_atomic(), 2);
    });
}

#[test]
fn a_reader_of_two_variables_never_sees_half_of_two_single_variable_writes_done_by_one_transaction()
{
    // the single-variable commit and the two-variable one meet: a reader of both sees either state of the pair, never a mix
    loom::model(|| {
        let (a, b) = (TVar::new(0u32), TVar::new(0u32));
        let writer = {
            let (a, b) = (a.clone(), b.clone());
            thread::spawn(move || {
                atomically_blocking(|tx| {
                    tx.write(&a, 1);
                    tx.write(&b, 1);
                    Ok(())
                });
            })
        };
        let other = {
            let a = a.clone();
            thread::spawn(move || a.write_atomic(1))
        };
        let seen = atomically_blocking(|tx| Ok((tx.read(&a)?, tx.read(&b)?)));
        // `a` may be 1 early (the single write) and `b` is 1 only with the pair: a is never 0 while b is 1
        assert!(
            !(seen.0 == 0 && seen.1 == 1),
            "b was seen without a: {seen:?}"
        );
        writer.join().unwrap();
        other.join().unwrap();
    });
}
