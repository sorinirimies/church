//! Every transaction ends. A long read under a steady stream of writes used to lose for ever (each write made something it had read too new); after a
#![cfg(feature = "std")]
//! number of lost attempts a transaction now runs its next attempt alone, with no commit beside it.

use church_stm::{TMap, TVar, atomically_blocking};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread;
use std::time::{Duration, Instant};

/// Threads that each keep adding one to a key of `map` until `stop`.
fn writers(
    n: u32,
    keys: u32,
    map: &TMap<u32, u64>,
    stop: &Arc<AtomicBool>,
) -> Vec<thread::JoinHandle<u64>> {
    (0..n)
        .map(|w| {
            let (map, stop) = (map.clone(), Arc::clone(stop));
            thread::spawn(move || {
                let (mut key, mut done) = (w, 0u64);
                while !stop.load(Ordering::Relaxed) {
                    key = key.wrapping_mul(1_664_525).wrapping_add(1_013_904_223) % keys;
                    atomically_blocking(|tx| map.update(tx, &key, |v| v + 1));
                    done += 1;
                }
                done
            })
        })
        .collect()
}

#[test]
fn a_long_read_ends_while_writers_never_stop() {
    const KEYS: u32 = 5_000;
    let map = TMap::<u32, u64>::with_buckets(256);
    atomically_blocking(|tx| (0..KEYS).try_for_each(|k| map.insert(tx, k, 0).map(drop)));
    let stop = Arc::new(AtomicBool::new(false));
    let hs = writers(4, KEYS, &map, &stop);
    thread::sleep(Duration::from_millis(20));

    let started = Instant::now();
    for _ in 0..5 {
        let mut attempts = 0u32;
        let (count, sum) = atomically_blocking(|tx| {
            attempts += 1;
            let all = map.entries(tx)?;
            Ok((all.len(), all.iter().map(|(_, v)| v).sum::<u64>()))
        });
        assert_eq!(count, KEYS as usize);
        // before: tens of thousands of attempts for a map a fifth of this size, or no end at all
        assert!(attempts < 200, "{attempts} attempts for one read");
        let _ = sum;
    }
    let took = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    let written: u64 = hs.into_iter().map(|h| h.join().expect("a writer")).sum();
    assert!(took < Duration::from_secs(20), "five reads took {took:?}");
    assert!(written > 0);
    // nothing was lost on the way: the map holds exactly what the writers added
    let total: u64 = atomically_blocking(|tx| Ok(map.entries(tx)?.iter().map(|(_, v)| v).sum()));
    assert_eq!(total, written);
}

#[test]
fn the_writers_carry_on_after_a_transaction_ran_alone_and_after_one_that_panicked_alone() {
    const KEYS: u32 = 2_000;
    let map = TMap::<u32, u64>::with_buckets(64);
    atomically_blocking(|tx| (0..KEYS).try_for_each(|k| map.insert(tx, k, 0).map(drop)));
    let stop = Arc::new(AtomicBool::new(false));
    let hs = writers(3, KEYS, &map, &stop);
    thread::sleep(Duration::from_millis(20));

    // a long read that panics once it gets through: by then it runs alone, and must give the gate back on the way out
    let reader = {
        let map = map.clone();
        thread::spawn(move || {
            atomically_blocking(|tx| {
                let all = map.entries(tx)?;
                assert!(all.len() > KEYS as usize, "a panic inside a transaction");
                Ok(())
            });
        })
    };
    assert!(reader.join().is_err(), "the reader panicked");

    // a transaction inside a transaction that runs alone is not shut out by its own gate
    let side = TVar::new(0u64);
    let seen = AtomicU32::new(0);
    atomically_blocking(|tx| {
        let n = map.entries(tx)?.len();
        atomically_blocking(|inner| inner.modify(&side, |v| v + 1));
        seen.fetch_add(1, Ordering::Relaxed);
        Ok(n)
    });
    assert!(side.read_atomic() >= 1);

    // and the world goes on: the writers still commit
    let before: u64 = atomically_blocking(|tx| Ok(map.entries(tx)?.iter().map(|(_, v)| v).sum()));
    thread::sleep(Duration::from_millis(50));
    let after: u64 = atomically_blocking(|tx| Ok(map.entries(tx)?.iter().map(|(_, v)| v).sum()));
    stop.store(true, Ordering::Relaxed);
    for h in hs {
        h.join().expect("a writer");
    }
    assert!(
        after > before,
        "no write got through after the gate was used"
    );
}
