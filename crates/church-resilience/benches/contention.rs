//! Many callers on one policy: 8 tasks on 8 worker threads, 1 000 calls each, all through the same instance. The operation yields once, so calls overlap.
//! This is where the STM's price shows: every caller reads and writes the same variable. `tokio::sync::Semaphore` is the yardstick for the bulkhead.

use church_resilience::{
    BoxFuture, Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, Policy, PolicyExt,
    RateLimiter, RateLimiterConfig, Rejected, SlidingWindowCircuitBreaker, SlidingWindowConfig,
    system_clock,
};
use criterion::Criterion;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

const TASKS: usize = 8;
const CALLS: usize = 1_000;

async fn op(n: usize, fail_every: usize) -> Result<usize, Rejected<()>> {
    tokio::task::yield_now().await;
    if fail_every != 0 && n.is_multiple_of(fail_every) {
        Err(Rejected::Failed(()))
    } else {
        Ok(n)
    }
}

/// `policy.execute(op)`, boxed. Awaiting it directly in a generic `async` block does not compile on Rust 1.90 or 1.91 (rust-lang/rust#100013);
/// the same workaround as the crate's own generic call sites.
fn execute_boxed<'a, P, T, E, F, Fut>(policy: &'a P, op: F) -> BoxFuture<'a, Result<T, Rejected<E>>>
where
    P: Policy,
    F: Fn() -> Fut + Send + Sync + 'a,
    Fut: Future<Output = Result<T, Rejected<E>>> + Send + 'a,
    T: Send + 'a,
    E: Send + Sync + 'a,
{
    Box::pin(policy.execute(op))
}

/// Every task makes its calls through `policy`; returns when all are done.
fn hammer<P: Policy + Clone + 'static>(
    rt: &tokio::runtime::Runtime,
    policy: &P,
    fail_every: usize,
) {
    rt.block_on(async {
        let tasks: Vec<_> = (0..TASKS)
            .map(|_| {
                let policy = policy.clone();
                tokio::spawn(async move {
                    for n in 1..=CALLS {
                        let _ = execute_boxed(&policy, || op(n, fail_every)).await;
                    }
                })
            })
            .collect();
        for t in tasks {
            t.await.expect("a caller");
        }
    });
}

fn bench(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(TASKS)
        .enable_time()
        .build()
        .expect("a runtime");
    let mut g = c.benchmark_group("8 tasks x 1000 calls");
    g.sample_size(20);

    g.bench_function("no policy", |b| {
        b.iter(|| {
            rt.block_on(async {
                let tasks: Vec<_> = (0..TASKS)
                    .map(|_| {
                        tokio::spawn(async {
                            for n in 1..=CALLS {
                                let _ = op(n, 0).await;
                            }
                        })
                    })
                    .collect();
                for t in tasks {
                    t.await.expect("a caller");
                }
            });
        });
    });

    // the yardstick for the bulkhead: the same 4 slots from tokio's semaphore
    g.bench_function("tokio Semaphore, 4 slots", |b| {
        let slots = Arc::new(tokio::sync::Semaphore::new(4));
        b.iter(|| {
            rt.block_on(async {
                let tasks: Vec<_> = (0..TASKS)
                    .map(|_| {
                        let slots = Arc::clone(&slots);
                        tokio::spawn(async move {
                            for n in 1..=CALLS {
                                let _permit = slots.acquire().await.expect("open");
                                let _ = op(n, 0).await;
                            }
                        })
                    })
                    .collect();
                for t in tasks {
                    t.await.expect("a caller");
                }
            });
        });
    });

    let bulkhead = |slots: usize| {
        Bulkhead::new(BulkheadConfig {
            max_concurrent: slots,
            max_waiting: usize::MAX,
            max_wait: None,
        })
    };
    // never opens: these measure the bookkeeping, not the refusing
    let breaker = || {
        CircuitBreaker::new(
            CircuitBreakerConfig {
                failure_threshold: u32::MAX,
                ..CircuitBreakerConfig::default()
            },
            system_clock(),
        )
    };
    let rate = || {
        RateLimiter::refusing(
            RateLimiterConfig {
                per_second: 1e12,
                burst: u32::MAX,
            },
            system_clock(),
        )
    };

    g.bench_function("bulkhead, 4 slots (callers queue)", |b| {
        let p = bulkhead(4);
        b.iter(|| hammer(&rt, &p, 0));
    });
    g.bench_function("bulkhead, 64 slots (nobody waits)", |b| {
        let p = bulkhead(64);
        b.iter(|| hammer(&rt, &p, 0));
    });
    g.bench_function("circuit breaker, every call succeeds", |b| {
        let p = breaker();
        b.iter(|| hammer(&rt, &p, 0));
    });
    g.bench_function("circuit breaker, 1 call in 10 fails", |b| {
        let p = breaker();
        b.iter(|| hammer(&rt, &p, 10));
    });
    g.bench_function("sliding-window breaker, 1 call in 10 fails", |b| {
        let p = SlidingWindowCircuitBreaker::new(
            SlidingWindowConfig {
                failure_rate_threshold: 1.0,
                ..SlidingWindowConfig::default()
            },
            system_clock(),
        );
        b.iter(|| hammer(&rt, &p, 10));
    });
    g.bench_function("rate limiter", |b| {
        let p = rate();
        b.iter(|| hammer(&rt, &p, 0));
    });
    g.bench_function("breaker + rate limiter + bulkhead (64)", |b| {
        let p = breaker().then(rate()).then(bulkhead(64));
        b.iter(|| hammer(&rt, &p, 10));
    });
    g.finish();

    callers_overlap(&rt);
}

/// A sanity check that the callers do overlap: more than one inside a 64-slot bulkhead at once.
fn callers_overlap(rt: &tokio::runtime::Runtime) {
    let (inside, most) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    let p = Bulkhead::new(BulkheadConfig {
        max_concurrent: 64,
        max_waiting: usize::MAX,
        max_wait: None,
    });
    rt.block_on(async {
        let tasks: Vec<_> = (0..TASKS)
            .map(|_| {
                let (p, inside, most) = (p.clone(), Arc::clone(&inside), Arc::clone(&most));
                tokio::spawn(async move {
                    for _ in 0..CALLS {
                        let _ = p
                            .execute(|| async {
                                most.fetch_max(
                                    inside.fetch_add(1, Ordering::SeqCst) + 1,
                                    Ordering::SeqCst,
                                );
                                tokio::task::yield_now().await;
                                inside.fetch_sub(1, Ordering::SeqCst);
                                Ok::<(), Rejected<()>>(())
                            })
                            .await;
                    }
                })
            })
            .collect();
        for t in tasks {
            t.await.expect("a caller");
        }
    });
    assert!(
        most.load(Ordering::SeqCst) > 1,
        "the callers never overlapped"
    );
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
