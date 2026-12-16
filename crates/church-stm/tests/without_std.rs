//! The crate built without the standard library (`--no-default-features`), run on the host: transactions as futures on an
//! executor, waiting in a `retry`, the containers and the one-variable shorthands. CI runs it with
//! `cargo test -p church-stm --no-default-features --test without_std`.
#![cfg(not(feature = "std"))]

use church_stm::{TChan, TMap, TQueue, TVar, atomically, atomically_try, check};

#[tokio::test(flavor = "current_thread")]
async fn transfers_wait_for_money_and_keep_the_total() {
    let accounts: Vec<TVar<u64>> = (0..4).map(|_| TVar::new(100)).collect();
    let accounts = std::sync::Arc::new(accounts);
    // a transfer that waits until a deposit makes it possible
    let waiting = {
        let a = std::sync::Arc::clone(&accounts);
        tokio::spawn(async move {
            atomically(|tx| {
                let from = tx.read(&a[0])?;
                check(from >= 250)?;
                tx.write(&a[0], from - 250);
                tx.modify(&a[1], |b| b + 250).map(drop)
            })
            .await;
        })
    };
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished(), "it waits for the money");
    accounts[0].write_atomic(300);
    waiting.await.expect("the transfer");
    let total: u64 = accounts.iter().map(TVar::read_atomic).sum();
    assert_eq!(total, 50 + 350 + 100 + 100);

    // a failed transaction keeps none of its writes
    let refused: Result<(), &str> = atomically_try(|tx| {
        tx.write(&accounts[2], 0);
        Ok(Err("no"))
    })
    .await;
    assert_eq!((refused, accounts[2].read_atomic()), (Err("no"), 100));
    assert_eq!(accounts[3].modify_atomic(|v| v + 1), 101);
    assert_eq!(accounts[3].swap_atomic(7), 101);
}

#[tokio::test(flavor = "current_thread")]
async fn the_containers_work_without_the_standard_library() {
    let (map, queue, chan) = (
        TMap::<u32, u32>::new(),
        TQueue::<u32>::new(),
        TChan::<u32>::new(),
    );
    let rx = chan.subscribe();
    atomically(|tx| {
        for k in 0..100 {
            map.insert(tx, k, k * 2)?;
            queue.push(tx, k)?;
            chan.send(tx, k)?;
        }
        Ok(())
    })
    .await;
    let (sum, first, from_chan) = atomically(|tx| {
        let sum: u32 = map.entries(tx)?.iter().map(|(_, v)| v).sum();
        Ok((sum, queue.pop(tx)?, rx.recv(tx)?))
    })
    .await;
    assert_eq!((sum, first, from_chan), (9_900, 0, 0));
    assert_eq!(atomically(|tx| map.len(tx)).await, 100);
}

#[test]
fn a_transaction_that_never_waits_runs_to_its_end_on_the_spot() {
    let counter = TVar::new(0u32);
    for _ in 0..1_000 {
        church_stm::atomically_now(|tx| tx.modify(&counter, |n| n + 1).map(drop));
    }
    assert_eq!(counter.read_atomic(), 1_000);
}

/// Without threads no transaction runs alone (there is no per-thread flag to mark the one that would): one that has lost many times in a row keeps running as
/// usual and ends when it stops losing. Claiming the gate here would shut out its own commit, and it would never end.
#[test]
fn a_transaction_that_lost_many_times_in_a_row_ends_without_running_alone() {
    let (var, out) = (TVar::new(0u32), TVar::new(0u32));
    let mut attempts = 0u32;
    let seen = church_stm::atomically_now(|tx| {
        attempts += 1;
        assert!(attempts < 100, "it never ends: {attempts} attempts");
        let seen = tx.read(&var)?;
        // the first 24 attempts (as many as a transaction with threads loses before it runs alone) lose to a write made under them
        if attempts <= 24 {
            var.write_atomic(attempts);
        }
        tx.write(&out, seen);
        Ok(seen)
    });
    assert_eq!((attempts, seen, out.read_atomic()), (25, 24, 24));
}
