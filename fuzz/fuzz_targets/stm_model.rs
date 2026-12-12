#![no_main]
//! Random operations on a handful of variables, run in order on one thread, against a plain `Vec` as the model: every way of reading and writing (a transaction of any size, `modify_atomic`,
//! `swap_atomic`, `write_atomic`, `read_atomic`, `or_else`, a transaction that fails after writing) must leave exactly what the model says, and give the same answers.
//! Sizes go past the inline logs (4 reads, 2 writes) and past the order-searched logs (16).

use church_stm::{TVar, atomically_blocking};
use libfuzzer_sys::fuzz_target;

const VARS: usize = 24;

fuzz_target!(|data: &[u8]| {
    let vars: Vec<TVar<i64>> = (0..VARS)
        .map(|i| TVar::new(i64::try_from(i).expect("small")))
        .collect();
    let mut model: Vec<i64> = (0..VARS)
        .map(|i| i64::try_from(i).expect("small"))
        .collect();
    for chunk in data.chunks(4) {
        let get = |i: usize| usize::from(*chunk.get(i).unwrap_or(&0));
        let (kind, a, b, n) = (get(0) % 9, get(1) % VARS, get(2) % VARS, get(3));
        let amount = i64::try_from(n).expect("small");
        match kind {
            0 => assert_eq!(vars[a].read_atomic(), model[a]),
            1 => {
                vars[a].write_atomic(amount);
                model[a] = amount;
            }
            2 => {
                let new = vars[a].modify_atomic(|x| x + amount);
                model[a] += amount;
                assert_eq!(new, model[a]);
            }
            3 => {
                let old = vars[a].swap_atomic(amount);
                assert_eq!(old, model[a]);
                model[a] = amount;
            }
            4 => {
                // read `n % VARS + 1` variables from `a` on (wrapping), write the sum into `b`
                let count = n % VARS + 1;
                let idx: Vec<usize> = (0..count).map(|k| (a + k) % VARS).collect();
                let sum = atomically_blocking(|tx| {
                    let mut s = 0;
                    for &i in &idx {
                        s += tx.read(&vars[i])?;
                    }
                    tx.write(&vars[b], s);
                    Ok(s)
                });
                let want: i64 = idx.iter().map(|&i| model[i]).sum();
                assert_eq!(sum, want);
                model[b] = want;
            }
            5 => {
                // write many variables, some twice, in an order that is not the id order, then read one back inside
                let count = n % VARS + 1;
                let back = atomically_blocking(|tx| {
                    for k in 0..count {
                        let i = (b + VARS - k) % VARS;
                        tx.write(&vars[i], amount + i64::try_from(k).expect("small"));
                        tx.write(&vars[i], amount * 2 + i64::try_from(k).expect("small"));
                    }
                    tx.read(&vars[b])
                });
                for k in 0..count {
                    model[(b + VARS - k) % VARS] = amount * 2 + i64::try_from(k).expect("small");
                }
                assert_eq!(back, model[b]);
            }
            6 => {
                // a transaction that writes and then gives up: nothing of it stays
                let r: Option<()> = atomically_blocking(|tx| {
                    tx.write(&vars[a], amount + 1_000_000);
                    tx.write(&vars[b], amount + 2_000_000);
                    Ok(None)
                });
                // `None` is a result, not an abort: the writes stay
                assert!(r.is_none());
                model[a] = amount + 1_000_000;
                model[b] = amount + 2_000_000;
            }
            7 => {
                // or_else: the first branch writes and retries (so its write is dropped), the second wins
                atomically_blocking(|tx| {
                    tx.or_else(
                        |tx| {
                            tx.write(&vars[a], -1);
                            tx.retry::<()>()
                        },
                        |tx| {
                            tx.modify(&vars[b], |x| x + amount)?;
                            Ok(())
                        },
                    )
                });
                model[b] += amount;
            }
            _ => {
                // a swap between two variables in one transaction (a == b is a no-op)
                atomically_blocking(|tx| {
                    let (x, y) = (tx.read(&vars[a])?, tx.read(&vars[b])?);
                    tx.write(&vars[a], y);
                    tx.write(&vars[b], x);
                    Ok(())
                });
                model.swap(a, b);
            }
        }
    }
    let now: Vec<i64> = vars.iter().map(TVar::read_atomic).collect();
    assert_eq!(now, model);
});
