#![no_main]
//! Random scripts of transactions on a few accounts, run in order on one thread: whatever the bytes say, no panic, no balance below zero, and the total is
//! what the deposits made it. (The concurrent behaviour is covered by loom and the stress tests; this checks the single-thread semantics on odd inputs.)

use church_stm::{TVar, atomically_blocking};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let accounts: Vec<TVar<i64>> = (0..4).map(|_| TVar::new(100)).collect();
    let mut deposited = 0i64;
    for chunk in data.chunks(3) {
        let [kind, a, b] = [
            *chunk.first().unwrap_or(&0),
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let (x, y) = (usize::from(a % 4), usize::from(b % 4));
        let amount = i64::from(a / 4);
        match kind % 3 {
            0 => {
                atomically_blocking(|tx| {
                    let bal = tx.read(&accounts[x])?;
                    if x == y || bal < amount {
                        return Ok(());
                    }
                    tx.write(&accounts[x], bal - amount);
                    tx.modify(&accounts[y], |v| v + amount)?;
                    Ok(())
                });
            }
            1 => {
                atomically_blocking(|tx| tx.modify(&accounts[x], |v| v + amount));
                deposited += amount;
            }
            _ => {
                // a transaction that reads and writes the same variable many times, and one that or_else's over a retry
                atomically_blocking(|tx| {
                    for _ in 0..3 {
                        tx.modify(&accounts[x], |v| v)?;
                    }
                    tx.or_else(|tx| tx.retry::<()>(), |_| Ok(()))
                });
            }
        }
    }
    let total: i64 = accounts.iter().map(TVar::read_atomic).sum();
    assert_eq!(total, 400 + deposited);
    assert!(accounts.iter().all(|a| a.read_atomic() >= 0));
});
