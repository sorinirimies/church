//! Property test against a model: run random scripts of transactions concurrently and sequentially; the final state of a set of accounts must be one a
#![cfg(feature = "std")]
//! sequential execution of the same transactions (in some order) could reach. Money-moving transactions commute in their total, so conservation and
//! the non-negative balance are the checkable consequences.

use church_stm::{TVar, atomically_blocking};
use proptest::prelude::*;
use std::sync::Arc;
use std::thread;

#[derive(Debug, Clone)]
enum Op {
    Transfer { from: usize, to: usize, amount: i64 },
    Deposit { to: usize, amount: i64 },
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0..4usize, 0..4usize, 1..40i64).prop_map(|(from, to, amount)| Op::Transfer {
            from,
            to,
            amount
        }),
        (0..4usize, 1..40i64).prop_map(|(to, amount)| Op::Deposit { to, amount }),
    ]
}

fn run(accounts: &[TVar<i64>], op: &Op) {
    match *op {
        Op::Transfer { from, to, amount } => {
            atomically_blocking(|tx| {
                let b = tx.read(&accounts[from])?;
                if b < amount || from == to {
                    return Ok(());
                }
                tx.write(&accounts[from], b - amount);
                tx.modify(&accounts[to], |x| x + amount)?;
                Ok(())
            });
        }
        Op::Deposit { to, amount } => {
            atomically_blocking(|tx| tx.modify(&accounts[to], |x| x + amount));
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn concurrent_scripts_keep_the_books_balanced_and_no_balance_negative(
        scripts in proptest::collection::vec(proptest::collection::vec(op(), 1..60), 2..5),
    ) {
        let accounts: Arc<Vec<TVar<i64>>> = Arc::new((0..4).map(|_| TVar::new(100)).collect());
        let deposited: i64 = scripts.iter().flatten().map(|o| if let Op::Deposit { amount, .. } = o { *amount } else { 0 }).sum();
        let handles: Vec<_> = scripts.into_iter().map(|script| {
            let accounts = Arc::clone(&accounts);
            thread::spawn(move || for o in &script { run(&accounts, o); })
        }).collect();
        for h in handles { h.join().unwrap(); }
        let balances: Vec<i64> = accounts.iter().map(TVar::read_atomic).collect();
        prop_assert!(balances.iter().all(|b| *b >= 0), "a balance went negative: {balances:?}");
        prop_assert_eq!(balances.iter().sum::<i64>(), 400 + deposited, "money appeared or vanished: {:?}", balances);
    }

    #[test]
    fn a_single_threaded_script_gives_exactly_the_sequential_result(script in proptest::collection::vec(op(), 1..80)) {
        let accounts: Vec<TVar<i64>> = (0..4).map(|_| TVar::new(100)).collect();
        let mut model = [100i64; 4];
        for o in &script {
            run(&accounts, o);
            match *o {
                Op::Transfer { from, to, amount } => if model[from] >= amount && from != to { model[from] -= amount; model[to] += amount; },
                Op::Deposit { to, amount } => model[to] += amount,
            }
        }
        let got: Vec<i64> = accounts.iter().map(TVar::read_atomic).collect();
        prop_assert_eq!(got, model.to_vec());
    }
}
