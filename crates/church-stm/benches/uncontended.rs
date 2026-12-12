//! What one transaction costs with nobody else around: reading one variable, adding to one, reading four, moving between two. Next to a `Mutex` doing the same. This is the cost
//! of the machinery (the logs, the validation, the commit), not of waiting.

use church_stm::{TVar, atomically_now};
use criterion::Criterion;
use std::hint::black_box;
use std::sync::Mutex;

fn bench(c: &mut Criterion) {
    let mut g = c.benchmark_group("uncontended");
    let v = TVar::new(1u64);
    g.bench_function("stm/read_one", |b| {
        b.iter(|| black_box(atomically_now(|tx| tx.read(&v))))
    });
    g.bench_function("stm/add_to_one", |b| {
        b.iter(|| black_box(atomically_now(|tx| tx.modify(&v, |n| n.wrapping_add(1)))))
    });
    let four: Vec<TVar<u64>> = (0..4).map(TVar::new).collect();
    g.bench_function("stm/read_four", |b| {
        b.iter(|| {
            black_box(atomically_now(|tx| {
                let mut sum = 0;
                for v in &four {
                    sum += tx.read(v)?;
                }
                Ok(sum)
            }))
        });
    });
    g.bench_function("stm/read_atomic", |b| b.iter(|| black_box(v.read_atomic())));
    g.bench_function("stm/modify_atomic", |b| {
        b.iter(|| black_box(v.modify_atomic(|n| n.wrapping_add(1))))
    });
    g.bench_function("stm/write_atomic", |b| {
        b.iter(|| v.write_atomic(black_box(3)))
    });
    g.bench_function("stm/swap_atomic", |b| {
        b.iter(|| black_box(v.swap_atomic(black_box(3))))
    });
    let (a, z) = (TVar::new(1_000_000u64), TVar::new(0u64));
    g.bench_function("stm/move_between_two", |b| {
        b.iter(|| {
            atomically_now(|tx| {
                let x = tx.read(&a)?;
                let y = tx.read(&z)?;
                tx.write(&a, x.wrapping_sub(1));
                tx.write(&z, y.wrapping_add(1));
                Ok(())
            });
        });
    });
    let m = Mutex::new(1u64);
    g.bench_function("mutex/read_one", |b| {
        b.iter(|| black_box(*m.lock().expect("a lock")))
    });
    g.bench_function("mutex/add_to_one", |b| {
        b.iter(|| {
            let mut n = m.lock().expect("a lock");
            *n = n.wrapping_add(1);
            black_box(*n)
        });
    });
    let (ma, mz) = (Mutex::new(1_000_000u64), Mutex::new(0u64));
    g.bench_function("mutex/move_between_two", |b| {
        b.iter(|| {
            let mut x = ma.lock().expect("a lock");
            let mut y = mz.lock().expect("a lock");
            *x = x.wrapping_sub(1);
            *y = y.wrapping_add(1);
        });
    });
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
