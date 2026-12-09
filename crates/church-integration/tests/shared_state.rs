//! Actors that share transactional state: eight tellers move money between accounts in one `TMap`, each transfer one transaction, and announce it
//! on a `TChan`; an auditor reads every balance at once while they work. Nothing is ever seen half done, and every transfer is announced once.

use church_actor::{Actor, Context, Reply, spawn};
use church_stm::{TChan, TMap, TVar, atomically, atomically_blocking, check};
use std::sync::Arc;

const ACCOUNTS: u32 = 50;
const START: u64 = 1_000;

#[derive(Clone)]
struct Bank {
    balances: TMap<u32, u64>,
    transfers: TChan<(u32, u32, u64)>,
    done: TVar<u64>,
    refused: TVar<u64>,
}

enum Teller {
    Move { from: u32, to: u32, amount: u64 },
    Done(Reply<()>),
}

struct TellerActor(Bank);

impl Actor for TellerActor {
    type Message = Teller;
    async fn handle(&mut self, m: Teller, _: &Context<Teller>) {
        match m {
            Teller::Move { from, to, amount } => {
                let bank = &self.0;
                // the debit, the credit and the announcement happen together or not at all. Without the money: refused (or_else), counted
                atomically(|tx| {
                    tx.or_else(
                        |tx| {
                            let balance = bank.balances.get(tx, &from)?.unwrap_or(0);
                            check(balance >= amount)?;
                            bank.balances.insert(tx, from, balance - amount)?;
                            bank.balances.update(tx, &to, |b| b + amount)?;
                            bank.transfers.send(tx, (from, to, amount))?;
                            tx.modify(&bank.done, |n| n + 1).map(drop)
                        },
                        |tx| tx.modify(&bank.refused, |n| n + 1).map(drop),
                    )
                })
                .await;
            }
            Teller::Done(reply) => {
                reply.send(());
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tellers_move_money_while_an_auditor_never_sees_it_half_moved() {
    let bank = Bank {
        balances: TMap::new(),
        transfers: TChan::new(),
        done: TVar::new(0),
        refused: TVar::new(0),
    };
    atomically_blocking(|tx| {
        (0..ACCOUNTS).try_for_each(|a| bank.balances.insert(tx, a, START).map(drop))
    });
    let announced = bank.transfers.subscribe();

    // the auditor: every balance as one moment, again and again, while the tellers work
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let auditor = {
        let (bank, stop) = (bank.clone(), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut audits = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let total: u64 = atomically_blocking(|tx| {
                    Ok(bank.balances.entries(tx)?.iter().map(|(_, b)| b).sum())
                });
                assert_eq!(
                    total,
                    u64::from(ACCOUNTS) * START,
                    "money appeared or vanished"
                );
                audits += 1;
            }
            audits
        })
    };

    let tellers: Vec<_> = (0..8)
        .map(|_| spawn(TellerActor(bank.clone()), 64))
        .collect();
    const PER_TELLER: u64 = 500;
    let mut seed = 0x2545_F491_4F6C_DD1Du64;
    for teller in &tellers {
        for _ in 0..PER_TELLER {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let from = u32::try_from(seed % u64::from(ACCOUNTS)).unwrap_or(0);
            let to = (from + 1 + u32::try_from(seed % 7).unwrap_or(0)) % ACCOUNTS;
            teller
                .addr()
                .send(Teller::Move {
                    from,
                    to,
                    amount: 1 + seed % 50,
                })
                .await
                .expect("open");
        }
    }
    for teller in &tellers {
        teller.addr().ask(Teller::Done).await.expect("done");
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let audits = auditor.join().expect("the auditor");
    assert!(audits > 10, "the auditor ran {audits} times");

    let (done, refused) = (bank.done.read_atomic(), bank.refused.read_atomic());
    assert_eq!(
        done + refused,
        8 * PER_TELLER,
        "every transfer went through or was refused"
    );
    assert!(done > refused, "{done} done, {refused} refused");
    // every transfer was announced exactly once, and the announcements add up to the balances
    let mut moved = std::collections::HashMap::<u32, i64>::new();
    while let Some((from, to, amount)) = atomically_blocking(|tx| announced.try_recv(tx)) {
        let amount = i64::try_from(amount).unwrap_or(0);
        *moved.entry(from).or_default() -= amount;
        *moved.entry(to).or_default() += amount;
    }
    let balances = atomically_blocking(|tx| bank.balances.entries(tx));
    for (account, balance) in balances {
        let expected =
            i64::try_from(START).unwrap_or(0) + moved.get(&account).copied().unwrap_or(0);
        assert_eq!(
            i64::try_from(balance).unwrap_or(-1),
            expected,
            "account {account}"
        );
    }
}
