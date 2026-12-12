//! Threads that never touch each other's variables: the only things they share are the global clock and the gate every write commit passes. What each thread does
//! is a transaction of its own variable, so any slowdown as threads are added is the cost of those shared counters (and of the machine's memory), not of conflicts.

use church_stm::{TVar, atomically_blocking};
use criterion::{BatchSize, Criterion};
use std::sync::{Arc, Barrier};
use std::thread;

const PER_THREAD: u64 = 20_000;

fn run(threads: usize, work: impl Fn(&TVar<u64>) + Send + Sync + Copy + 'static) {
    let barrier = Arc::new(Barrier::new(threads));
    let hs: Vec<_> = (0..threads)
        .map(|_| {
            let b = Arc::clone(&barrier);
            thread::spawn(move || {
                let v = TVar::new(0u64);
                b.wait();
                for _ in 0..PER_THREAD {
                    work(&v);
                }
            })
        })
        .collect();
    hs.into_iter().for_each(|h| h.join().expect("a thread"));
}

fn bench(c: &mut Criterion) {
    let mut g = c.benchmark_group("disjoint");
    g.sample_size(20);
    for threads in [1usize, 4, 8, 16] {
        g.bench_function(format!("tx_add/{threads}t"), |b| {
            b.iter_batched(
                || (),
                |()| {
                    run(threads, |v| {
                        atomically_blocking(|tx| tx.modify(v, |n| n + 1));
                    })
                },
                BatchSize::PerIteration,
            );
        });
        g.bench_function(format!("modify_atomic/{threads}t"), |b| {
            b.iter_batched(
                || (),
                |()| {
                    run(threads, |v| {
                        v.modify_atomic(|n| n + 1);
                    })
                },
                BatchSize::PerIteration,
            );
        });
        g.bench_function(format!("mutex/{threads}t"), |b| {
            b.iter_batched(
                || (),
                |()| {
                    let barrier = Arc::new(Barrier::new(threads));
                    let hs: Vec<_> = (0..threads)
                        .map(|_| {
                            let b = Arc::clone(&barrier);
                            thread::spawn(move || {
                                let m = std::sync::Mutex::new(0u64);
                                b.wait();
                                for _ in 0..PER_THREAD {
                                    *m.lock().expect("a lock") += 1;
                                }
                            })
                        })
                        .collect();
                    hs.into_iter().for_each(|h| h.join().expect("a thread"));
                },
                BatchSize::PerIteration,
            );
        });
    }
    g.finish();
}

#[allow(
    missing_docs,
    reason = "criterion_group! generates a public function that cannot carry docs"
)]
mod entry {
    use super::bench;
    criterion::criterion_group!(group, bench);
}

criterion::criterion_main!(entry::group);
