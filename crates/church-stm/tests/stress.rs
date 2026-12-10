//! Many threads at once: conservation, opacity (no transaction ever sees a state that did not exist), and exactly-once delivery.
#![cfg(feature = "std")]

use church_stm::{TVar, atomically_blocking};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;

/// A small deterministic generator so a failure replays.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> usize {
        usize::try_from(self.next() % n).unwrap_or(0)
    }
}

#[test]
fn transfers_between_accounts_conserve_the_total_and_an_auditor_never_sees_a_torn_one() {
    const ACCOUNTS: usize = 8;
    const START: i64 = 1_000;
    const TRANSFERS: usize = 4_000;
    let accounts: Arc<Vec<TVar<i64>>> = Arc::new((0..ACCOUNTS).map(|_| TVar::new(START)).collect());
    let done = Arc::new(AtomicBool::new(false));
    let audits = Arc::new(AtomicU64::new(0));

    let auditor = {
        let (accounts, done, audits) = (
            Arc::clone(&accounts),
            Arc::clone(&done),
            Arc::clone(&audits),
        );
        thread::spawn(move || {
            while !done.load(Ordering::SeqCst) {
                let total = atomically_blocking(|tx| {
                    let mut sum = 0;
                    for a in accounts.iter() {
                        sum += tx.read(a)?;
                    }
                    Ok(sum)
                });
                assert_eq!(
                    total,
                    START * ACCOUNTS as i64,
                    "an audit saw a state that never existed"
                );
                audits.fetch_add(1, Ordering::SeqCst);
            }
        })
    };

    let workers: Vec<_> = (0..6u64)
        .map(|w| {
            let accounts = Arc::clone(&accounts);
            thread::spawn(move || {
                let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ (w + 1));
                for _ in 0..TRANSFERS {
                    let (from, to) = (rng.below(ACCOUNTS as u64), rng.below(ACCOUNTS as u64));
                    let amount = i64::try_from(rng.next() % 50).unwrap_or(0);
                    if from == to {
                        continue;
                    }
                    // a transfer that cannot be paid right now is skipped, not waited for: with every worker waiting for funds that only another waiting worker can
                    // supply, the whole test could stop (a deadlock of the test's own design, not of the memory). Waiting is tested on its own below.
                    let paid = atomically_blocking(|tx| {
                        let balance = tx.read(&accounts[from])?;
                        if balance < amount {
                            return Ok(false);
                        }
                        tx.write(&accounts[from], balance - amount);
                        tx.modify(&accounts[to], |b| b + amount)?;
                        Ok(true)
                    });
                    let _ = paid;
                }
            })
        })
        .collect();
    for w in workers {
        w.join().unwrap();
    }
    done.store(true, Ordering::SeqCst);
    auditor.join().unwrap();

    let total: i64 = accounts.iter().map(TVar::read_atomic).sum();
    assert_eq!(
        total,
        START * ACCOUNTS as i64,
        "money was created or destroyed"
    );
    assert!(
        audits.load(Ordering::SeqCst) > 0,
        "the auditor ran while the transfers did"
    );
}

#[test]
fn a_transaction_never_acts_on_an_inconsistent_state_even_in_an_attempt_that_will_be_thrown_away() {
    // the invariant is a == b; writers keep it. A reader that sees a != b inside its closure (a zombie) fails the assert, whether or not the attempt commits.
    let a = TVar::new(0u64);
    let b = TVar::new(0u64);
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..3)
        .map(|_| {
            let (a, b) = (a.clone(), b.clone());
            thread::spawn(move || {
                for _ in 0..3_000 {
                    atomically_blocking(|tx| {
                        let n = tx.read(&a)? + 1;
                        tx.write(&a, n);
                        tx.write(&b, n);
                        Ok(())
                    });
                }
            })
        })
        .collect();
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let (a, b, stop) = (a.clone(), b.clone(), Arc::clone(&stop));
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    atomically_blocking(|tx| {
                        let x = tx.read(&a)?;
                        let y = tx.read(&b)?;
                        assert_eq!(x, y, "a transaction saw half of a commit");
                        Ok(())
                    });
                }
            })
        })
        .collect();
    for w in writers {
        w.join().unwrap();
    }
    stop.store(true, Ordering::SeqCst);
    for r in readers {
        r.join().unwrap();
    }
    assert_eq!((a.read_atomic(), b.read_atomic()), (9_000, 9_000));
}

#[test]
fn a_queue_in_a_tvar_delivers_every_item_exactly_once_to_competing_consumers() {
    const PRODUCERS: u64 = 4;
    const PER: u64 = 1_500;
    let queue = TVar::new(VecDeque::<u64>::new());
    let sum = Arc::new(AtomicU64::new(0));
    let count = Arc::new(AtomicU64::new(0));

    let consumers: Vec<_> = (0..4)
        .map(|_| {
            let (q, sum, count) = (queue.clone(), Arc::clone(&sum), Arc::clone(&count));
            thread::spawn(move || {
                loop {
                    // wait for an item; `0` is the end marker (items start at 1)
                    let item = atomically_blocking(|tx| {
                        let mut items = tx.read(&q)?;
                        let first = items.pop_front().ok_or_else(church_stm::Abort::retry)?;
                        // the end marker stays for the next consumer
                        if first == 0 {
                            items.push_front(0);
                        }
                        tx.write(&q, items);
                        Ok(first)
                    });
                    if item == 0 {
                        return;
                    }
                    sum.fetch_add(item, Ordering::SeqCst);
                    count.fetch_add(1, Ordering::SeqCst);
                }
            })
        })
        .collect();
    let producers: Vec<_> = (0..PRODUCERS)
        .map(|p| {
            let q = queue.clone();
            thread::spawn(move || {
                for i in 0..PER {
                    let value = p * PER + i + 1;
                    atomically_blocking(|tx| {
                        tx.modify(&q, |mut items| {
                            items.push_back(value);
                            items
                        })
                    });
                }
            })
        })
        .collect();
    for p in producers {
        p.join().unwrap();
    }
    atomically_blocking(|tx| {
        tx.modify(&queue, |mut items| {
            items.push_back(0);
            items
        })
    });
    for c in consumers {
        c.join().unwrap();
    }
    let n = PRODUCERS * PER;
    assert_eq!(count.load(Ordering::SeqCst), n, "every item taken once");
    assert_eq!(
        sum.load(Ordering::SeqCst),
        n * (n + 1) / 2,
        "no item lost or doubled"
    );
}

#[test]
fn a_transfer_that_waits_for_funds_proceeds_once_a_deposit_makes_them_available_under_load() {
    // one thread deposits steadily; many threads each wait for the balance to cover a withdrawal. Every withdrawal happens exactly once.
    use church_stm::check;
    let balance = TVar::new(0i64);
    let withdrawn = Arc::new(AtomicU64::new(0));
    let takers: Vec<_> = (0..8)
        .map(|_| {
            let (b, w) = (balance.clone(), Arc::clone(&withdrawn));
            thread::spawn(move || {
                for _ in 0..200 {
                    atomically_blocking(|tx| {
                        let n = tx.read(&b)?;
                        check(n >= 10)?;
                        tx.write(&b, n - 10);
                        Ok(())
                    });
                    w.fetch_add(10, Ordering::SeqCst);
                }
            })
        })
        .collect();
    let depositor = {
        let b = balance.clone();
        thread::spawn(move || {
            for _ in 0..1_600 {
                atomically_blocking(|tx| tx.modify(&b, |n| n + 10));
            }
        })
    };
    depositor.join().unwrap();
    for t in takers {
        t.join().unwrap();
    }
    assert_eq!(withdrawn.load(Ordering::SeqCst), 16_000);
    assert_eq!(balance.read_atomic(), 0);
}
