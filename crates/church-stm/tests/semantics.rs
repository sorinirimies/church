//! The behaviour of a transaction on one thread and between a few: atomic effect, rollback, `retry`, `or_else`, waking.
#![cfg(feature = "std")]

use church_stm::{Abort, TVar, atomically, atomically_blocking, atomically_try_blocking, check};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;
use std::time::Duration;

#[test]
fn a_transaction_reads_its_own_writes_and_commits_them_together() {
    let a = TVar::new(1);
    let b = TVar::new(10);
    let out = atomically_blocking(|tx| {
        tx.write(&a, 2);
        let seen = tx.read(&a)?;
        tx.write(&b, seen * 100);
        Ok(seen)
    });
    assert_eq!((out, a.read_atomic(), b.read_atomic()), (2, 2, 200));
}

#[test]
fn modify_and_swap_return_what_they_say() {
    let v = TVar::new(5);
    assert_eq!(atomically_blocking(|tx| tx.modify(&v, |n| n + 1)), 6);
    assert_eq!(atomically_blocking(|tx| tx.swap(&v, 9)), 6);
    assert_eq!(v.read_atomic(), 9);
}

#[test]
fn a_failed_result_keeps_none_of_the_writes_and_a_good_one_keeps_all() {
    let a = TVar::new(0);
    let b = TVar::new(0);
    let r: Result<(), &str> = atomically_try_blocking(|tx| {
        tx.write(&a, 1);
        tx.write(&b, 1);
        Ok(Err("no"))
    });
    assert_eq!(r, Err("no"));
    assert_eq!((a.read_atomic(), b.read_atomic()), (0, 0));
    let r: Result<i32, &str> = atomically_try_blocking(|tx| {
        tx.write(&a, 7);
        Ok(Ok(7))
    });
    assert_eq!((r, a.read_atomic()), (Ok(7), 7));
}

#[test]
fn a_panic_inside_a_transaction_leaves_everything_as_it_was() {
    let v = TVar::new(1);
    let v2 = v.clone();
    let r = thread::spawn(move || {
        atomically_blocking(|tx| {
            tx.write(&v2, 99);
            if tx.read(&v2)? == 99 {
                panic!("boom");
            }
            Ok(())
        });
    })
    .join();
    assert!(r.is_err());
    assert_eq!(v.read_atomic(), 1);
}

#[test]
fn retry_waits_until_a_variable_it_read_changes() {
    let gate = TVar::new(false);
    let g = gate.clone();
    let waiter = thread::spawn(move || {
        atomically_blocking(|tx| {
            let open = tx.read(&g)?;
            check(open)?;
            Ok("through")
        })
    });
    thread::sleep(Duration::from_millis(100));
    assert!(
        !waiter.is_finished(),
        "it is waiting, not spinning to an answer"
    );
    atomically_blocking(|tx| {
        tx.write(&gate, true);
        Ok(())
    });
    assert_eq!(waiter.join().unwrap(), "through");
}

#[test]
fn a_retry_that_read_two_variables_wakes_for_either() {
    for which in 0..2 {
        let (x, y) = (TVar::new(0), TVar::new(0));
        let (x2, y2) = (x.clone(), y.clone());
        let waiter = thread::spawn(move || {
            atomically_blocking(|tx| {
                let sum = tx.read(&x2)? + tx.read(&y2)?;
                check(sum > 0)?;
                Ok(sum)
            })
        });
        thread::sleep(Duration::from_millis(50));
        let target = if which == 0 { &x } else { &y };
        atomically_blocking(|tx| tx.modify(target, |n| n + 5));
        assert_eq!(waiter.join().unwrap(), 5);
    }
}

#[test]
fn or_else_takes_the_second_when_the_first_retries_and_drops_what_the_first_wrote() {
    let a = TVar::new(0);
    let log = TVar::new(Vec::<&'static str>::new());
    let got = atomically_blocking(|tx| {
        tx.or_else(
            |tx| {
                tx.write(&log, vec!["first wrote this"]);
                let n = tx.read(&a)?;
                check(n > 0)?; // a is 0: retry
                Ok("first")
            },
            |tx| {
                let seen = tx.read(&log)?;
                assert!(seen.is_empty(), "the write of the first branch is undone");
                Ok("second")
            },
        )
    });
    assert_eq!(got, "second");
    assert!(log.read_atomic().is_empty());
    // and the first wins when it can
    atomically_blocking(|tx| {
        tx.write(&a, 3);
        Ok(())
    });
    let got = atomically_blocking(|tx| {
        tx.or_else(
            |tx| {
                check(tx.read(&a)? > 0)?;
                Ok("first")
            },
            |_| Ok("second"),
        )
    });
    assert_eq!(got, "first");
}

#[test]
fn or_else_waits_on_what_both_branches_read() {
    let (l2, right) = (TVar::new(None::<i32>), TVar::new(None::<i32>));
    let r2 = right.clone();
    let taker = thread::spawn(move || {
        atomically_blocking(|tx| {
            tx.or_else(
                |tx| {
                    let v = tx.read(&l2)?;
                    let v = v.ok_or_else(Abort::retry)?;
                    tx.write(&l2, None);
                    Ok(("left", v))
                },
                |tx| {
                    let v = tx.read(&r2)?;
                    let v = v.ok_or_else(Abort::retry)?;
                    tx.write(&r2, None);
                    Ok(("right", v))
                },
            )
        })
    });
    thread::sleep(Duration::from_millis(80));
    assert!(!taker.is_finished());
    atomically_blocking(|tx| {
        tx.write(&right, Some(42));
        Ok(())
    });
    assert_eq!(taker.join().unwrap(), ("right", 42));
    assert_eq!(right.read_atomic(), None, "it took the value");
}

#[test]
fn the_same_transactions_work_in_async_code_and_a_retry_does_not_block_the_thread() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        let gate = TVar::new(0);
        let g = gate.clone();
        // on a single-thread runtime: if the waiting task blocked the thread, the other task could never run
        let waiter = tokio::spawn(async move {
            atomically(|tx| {
                let n = tx.read(&g)?;
                check(n >= 3)?;
                Ok(n)
            })
            .await
        });
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            atomically(|tx| tx.modify(&gate, |n| n + 1)).await;
        }
        assert_eq!(waiter.await.unwrap(), 3);
    });
}

#[test]
fn many_waiters_all_wake_when_the_condition_comes_true() {
    let gate = TVar::new(false);
    let passed = Arc::new(AtomicU32::new(0));
    let handles: Vec<_> = (0..16)
        .map(|_| {
            let (g, p) = (gate.clone(), Arc::clone(&passed));
            thread::spawn(move || {
                atomically_blocking(|tx| check(tx.read(&g)?));
                p.fetch_add(1, Ordering::SeqCst);
            })
        })
        .collect();
    thread::sleep(Duration::from_millis(100));
    assert_eq!(passed.load(Ordering::SeqCst), 0);
    atomically_blocking(|tx| {
        tx.write(&gate, true);
        Ok(())
    });
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(passed.load(Ordering::SeqCst), 16);
}

#[test]
fn handles_are_the_same_variable_and_debug_shows_the_value() {
    let a = TVar::new(String::from("x"));
    let b = a.clone();
    assert_eq!(a, b);
    assert_ne!(a, TVar::new(String::from("x")));
    atomically_blocking(|tx| tx.modify(&b, |s| s + "y"));
    assert_eq!(a.read_atomic(), "xy");
    assert!(format!("{a:?}").contains("\"xy\""));
}

#[test]
#[should_panic(expected = "retried without reading any TVar")]
fn a_retry_that_read_nothing_panics_instead_of_sleeping_forever() {
    atomically_blocking(|tx| tx.retry::<()>());
}

#[test]
fn a_retry_after_or_else_that_read_something_is_fine_and_waits() {
    // the reads of a branch that retried still count: the wait covers them
    let flag = TVar::new(false);
    let f = flag.clone();
    let t = thread::spawn(move || {
        atomically_blocking(|tx| tx.or_else(|tx| check(tx.read(&f)?), |tx| tx.retry()))
    });
    thread::sleep(Duration::from_millis(60));
    assert!(!t.is_finished());
    atomically_blocking(|tx| {
        tx.write(&flag, true);
        Ok(())
    });
    t.join().unwrap();
}

#[test]
fn a_transaction_over_many_variables_behaves_the_same_as_one_over_few() {
    // more reads than the logs search in order (16): the index takes over, and everything must still be found, ordered and committed
    for count in [1usize, 15, 16, 17, 40, 200] {
        let vars: Vec<TVar<usize>> = (0..count).map(TVar::new).collect();
        // different versions for different variables, so that a mix-up between two of them is seen
        for (i, v) in vars.iter().enumerate() {
            for _ in 0..=(i % 5) {
                v.modify_atomic(|n| n);
            }
        }
        let sum = atomically_blocking(|tx| {
            let mut sum = 0;
            for v in &vars {
                sum += tx.read(v)?;
                sum += tx.read(v)?; // a second read is found in the log, not added to it
            }
            Ok(sum)
        });
        assert_eq!(sum, 2 * (0..count).sum::<usize>(), "{count}");
        // write in the reverse order, then read back through the transaction, then commit
        atomically_blocking(|tx| {
            for (i, v) in vars.iter().enumerate().rev() {
                tx.write(v, i + 1000);
            }
            for (i, v) in vars.iter().enumerate() {
                assert_eq!(tx.read(v)?, i + 1000, "own write seen");
            }
            // writing the same variable again replaces, not adds
            tx.write(&vars[0], 7);
            Ok(())
        });
        let now: Vec<usize> = vars.iter().map(TVar::read_atomic).collect();
        let want: Vec<usize> = (0..count)
            .map(|i| if i == 0 { 7 } else { i + 1000 })
            .collect();
        assert_eq!(now, want, "{count}");
    }
}

#[test]
fn a_read_that_is_changed_under_a_big_transaction_makes_it_run_again() {
    let vars: Vec<TVar<u32>> = (0..40).map(|_| TVar::new(0)).collect();
    let target = TVar::new(0u32);
    let attempts = AtomicU32::new(0);
    let done = atomically_blocking(|tx| {
        let n = attempts.fetch_add(1, Ordering::SeqCst);
        for v in &vars {
            tx.read(v)?;
        }
        if n == 0 {
            // someone else commits over a variable already read (the 30th: found through the index)
            vars[30].write_atomic(5);
        }
        tx.write(&target, 1);
        Ok(n)
    });
    // at least: another test that makes a long read run alone turns every commit of the process away for a while
    assert!(done >= 1, "the first attempt was thrown away: {done}");
    assert_eq!(target.read_atomic(), 1);
}
