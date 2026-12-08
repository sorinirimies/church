//! Two accounts, a transfer that waits for funds, and a deposit that lets it through.
//!
//! `cargo run -p church-stm --example basic`

use church_stm::{TVar, atomically_blocking, check};
use std::thread;
use std::time::Duration;

fn main() {
    let savings = TVar::new(10);
    let checking = TVar::new(0);

    let (s, c) = (savings.clone(), checking.clone());
    let transfer = thread::spawn(move || {
        // waits (without polling) until savings holds 50, then moves it; the two balances change together
        atomically_blocking(|tx| {
            let balance = tx.read(&s)?;
            check(balance >= 50)?;
            tx.write(&s, balance - 50);
            tx.modify(&c, |b| b + 50)?;
            Ok(())
        });
        println!("transferred 50");
    });

    thread::sleep(Duration::from_millis(100));
    println!("depositing 100 (the transfer is waiting)");
    atomically_blocking(|tx| tx.modify(&savings, |b| b + 100));

    transfer.join().expect("the transfer thread");
    println!(
        "savings {} checking {}",
        savings.read_atomic(),
        checking.read_atomic()
    );
}
