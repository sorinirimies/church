//! church-stm against a plain `Mutex` and `async-stm`: N threads each move money between random accounts, with few accounts (high contention) and many
//! (low contention). The same workload, the same total of transfers.

use criterion::{BatchSize, Criterion};
use std::sync::{Arc, Mutex};
use std::thread;

const TRANSFERS: usize = 4_000;

fn pick(seed: &mut u64, n: usize) -> usize {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    usize::try_from(*seed % n as u64).unwrap_or(0)
}

fn church(threads: usize, accounts: usize) {
    let a: Arc<Vec<church_stm::TVar<i64>>> = Arc::new(
        (0..accounts)
            .map(|_| church_stm::TVar::new(1_000))
            .collect(),
    );
    let hs: Vec<_> = (0..threads)
        .map(|t| {
            let a = Arc::clone(&a);
            thread::spawn(move || {
                let mut seed = 0x9E37_79B9 ^ (t as u64 + 1);
                for _ in 0..TRANSFERS / threads {
                    let (x, y) = (pick(&mut seed, accounts), pick(&mut seed, accounts));
                    if x == y {
                        continue;
                    }
                    church_stm::atomically_blocking(|tx| {
                        let b = tx.read(&a[x])?;
                        if b < 1 {
                            return Ok(());
                        }
                        tx.write(&a[x], b - 1);
                        tx.modify(&a[y], |v| v + 1)?;
                        Ok(())
                    });
                }
            })
        })
        .collect();
    for h in hs {
        h.join().expect("benchmark thread");
    }
}

fn mutex(threads: usize, accounts: usize) {
    let a = Arc::new(Mutex::new(vec![1_000i64; accounts]));
    let hs: Vec<_> = (0..threads)
        .map(|t| {
            let a = Arc::clone(&a);
            thread::spawn(move || {
                let mut seed = 0x9E37_79B9 ^ (t as u64 + 1);
                for _ in 0..TRANSFERS / threads {
                    let (x, y) = (pick(&mut seed, accounts), pick(&mut seed, accounts));
                    if x == y {
                        continue;
                    }
                    let mut g = a.lock().expect("benchmark thread");
                    if g[x] >= 1 {
                        g[x] -= 1;
                        g[y] += 1;
                    }
                }
            })
        })
        .collect();
    for h in hs {
        h.join().expect("benchmark thread");
    }
}

/// One mutex per account, locked in index order: the fair "fine-grained lock" baseline a person would write.
fn mutex_per_account(threads: usize, accounts: usize) {
    let a: Arc<Vec<Mutex<i64>>> = Arc::new((0..accounts).map(|_| Mutex::new(1_000)).collect());
    let hs: Vec<_> = (0..threads)
        .map(|t| {
            let a = Arc::clone(&a);
            thread::spawn(move || {
                let mut seed = 0x9E37_79B9 ^ (t as u64 + 1);
                for _ in 0..TRANSFERS / threads {
                    let (x, y) = (pick(&mut seed, accounts), pick(&mut seed, accounts));
                    if x == y {
                        continue;
                    }
                    let (lo, hi) = (x.min(y), x.max(y));
                    let mut first = a[lo].lock().expect("benchmark thread");
                    let mut second = a[hi].lock().expect("benchmark thread");
                    let (from, to) = if x == lo {
                        (&mut *first, &mut *second)
                    } else {
                        (&mut *second, &mut *first)
                    };
                    if *from >= 1 {
                        *from -= 1;
                        *to += 1;
                    }
                }
            })
        })
        .collect();
    for h in hs {
        h.join().expect("benchmark thread");
    }
}

fn async_stm(threads: usize, accounts: usize) {
    use async_stm::{TVar, atomically};
    let a: Arc<Vec<TVar<i64>>> = Arc::new((0..accounts).map(|_| TVar::new(1_000)).collect());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .build()
        .expect("benchmark thread");
    rt.block_on(async {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let a = Arc::clone(&a);
                tokio::spawn(async move {
                    let mut seed = 0x9E37_79B9 ^ (t as u64 + 1);
                    for _ in 0..TRANSFERS / threads {
                        let (x, y) = (pick(&mut seed, accounts), pick(&mut seed, accounts));
                        if x == y {
                            continue;
                        }
                        let (ax, ay) = (a[x].clone(), a[y].clone());
                        atomically(|| {
                            let b = *ax.read()?;
                            if b < 1 {
                                return Ok(());
                            }
                            ax.write(b - 1)?;
                            let c = *ay.read()?;
                            ay.write(c + 1)?;
                            Ok(())
                        })
                        .await;
                    }
                })
            })
            .collect();
        for h in hs {
            h.await.expect("benchmark thread");
        }
    });
}

fn bench(c: &mut Criterion) {
    for (label, accounts) in [
        ("high_contention_2_accounts", 2usize),
        ("medium_16_accounts", 16),
        ("low_contention_256_accounts", 256),
    ] {
        let mut g = c.benchmark_group(label);
        g.sample_size(20);
        for threads in [1usize, 4, 8] {
            g.bench_function(format!("church_stm/{threads}t"), |b| {
                b.iter_batched(
                    || (),
                    |()| church(threads, accounts),
                    BatchSize::PerIteration,
                )
            });
            g.bench_function(format!("mutex_global/{threads}t"), |b| {
                b.iter_batched(
                    || (),
                    |()| mutex(threads, accounts),
                    BatchSize::PerIteration,
                )
            });
            g.bench_function(format!("mutex_per_account/{threads}t"), |b| {
                b.iter_batched(
                    || (),
                    |()| mutex_per_account(threads, accounts),
                    BatchSize::PerIteration,
                )
            });
            g.bench_function(format!("async_stm/{threads}t"), |b| {
                b.iter_batched(
                    || (),
                    |()| async_stm(threads, accounts),
                    BatchSize::PerIteration,
                )
            });
        }
        g.finish();
    }
}

use criterion::criterion_main;

#[allow(
    missing_docs,
    reason = "criterion_group! generates a public function that cannot carry docs"
)]
mod entry {
    use super::bench;
    criterion::criterion_group!(group, bench);
}

criterion_main!(entry::group);
