//! Sample interleavings through Shuttle's instrumented STM locks and atomics.
//! Run with `RUSTFLAGS="--cfg shuttle" cargo test -p church-stm --test shuttle`.
#![cfg(all(shuttle, feature = "std"))]

use church_stm::{TVar, atomically_blocking, check};
use shuttle::thread;

#[test]
fn pair_commits_are_atomic_and_lose_no_updates() {
    shuttle::check_random(
        || {
            let (a, b) = (TVar::new(0u32), TVar::new(0u32));
            let mut workers = Vec::new();
            for _ in 0..3 {
                let (a, b) = (a.clone(), b.clone());
                workers.push(thread::spawn(move || {
                    atomically_blocking(|tx| {
                        let (x, y) = (tx.read(&a)?, tx.read(&b)?);
                        assert_eq!(x, y, "transaction saw half a commit");
                        tx.write(&a, x + 1);
                        tx.write(&b, y + 1);
                        Ok(())
                    });
                }));
            }
            for worker in workers {
                worker.join().expect("worker panicked");
            }
            assert_eq!((a.read_atomic(), b.read_atomic()), (3, 3));
        },
        200,
    );
}

#[test]
fn waiter_is_woken_after_both_variables_change() {
    shuttle::check_random(
        || {
            let (a, b) = (TVar::new(false), TVar::new(false));
            let (wait_a, wait_b) = (a.clone(), b.clone());
            let waiter = thread::spawn(move || {
                atomically_blocking(|tx| {
                    let (a, b) = (tx.read(&wait_a)?, tx.read(&wait_b)?);
                    check(a && b)
                });
            });
            let writer = thread::spawn(move || b.write_atomic(true));
            a.write_atomic(true);
            writer.join().expect("writer panicked");
            waiter.join().expect("waiter panicked");
        },
        200,
    );
}

#[test]
fn fast_path_and_transaction_do_not_lose_updates() {
    shuttle::check_random(
        || {
            let value = TVar::new(0u32);
            let other = value.clone();
            let thread = thread::spawn(move || other.modify_atomic(|n| n + 1));
            atomically_blocking(|tx| tx.modify(&value, |n| n + 1).map(drop));
            thread.join().expect("worker panicked");
            assert_eq!(value.read_atomic(), 2);
        },
        200,
    );
}
