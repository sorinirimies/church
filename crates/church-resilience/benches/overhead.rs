//! What a policy adds to a call: one call of an operation that answers at once, through each pattern and through a chain of four, on a single-threaded
//! runtime with nobody else calling. This is the fixed cost per call, not behaviour under contention.

use church_resilience::{
    AdaptiveLimiter, AdaptiveLimiterConfig, Bulkhead, BulkheadConfig, CircuitBreaker,
    CircuitBreakerConfig, Policy, PolicyExt, RateLimiter, RateLimiterConfig, Rejected, Retry,
    RetryConfig, SlidingWindowCircuitBreaker, SlidingWindowConfig, TimeLimiter, system_clock,
};
use criterion::Criterion;
use std::hint::black_box;
use std::time::Duration;

async fn op() -> Result<u64, Rejected<()>> {
    Ok(black_box(1))
}

fn bench(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("a runtime");
    let mut g = c.benchmark_group("one call");
    g.bench_function("no policy", |b| b.iter(|| rt.block_on(op())));

    fn run<P: Policy>(
        g: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
        rt: &tokio::runtime::Runtime,
        name: &str,
        policy: &P,
    ) {
        g.bench_function(name, |b| b.iter(|| rt.block_on(policy.execute(op))));
    }

    // a limiter that never runs dry
    let rate = || {
        RateLimiter::refusing(
            RateLimiterConfig {
                per_second: 1e12,
                burst: u32::MAX,
            },
            system_clock(),
        )
    };
    let breaker = || CircuitBreaker::new(CircuitBreakerConfig::default(), system_clock());
    let bulkhead = || Bulkhead::new(BulkheadConfig::default());
    let retry = || Retry::new(RetryConfig::default());

    run(&mut g, &rt, "bulkhead", &bulkhead());
    run(&mut g, &rt, "circuit breaker", &breaker());
    run(
        &mut g,
        &rt,
        "sliding-window breaker",
        &SlidingWindowCircuitBreaker::new(SlidingWindowConfig::default(), system_clock()),
    );
    run(&mut g, &rt, "rate limiter", &rate());
    run(
        &mut g,
        &rt,
        "adaptive limiter",
        &AdaptiveLimiter::new(AdaptiveLimiterConfig::default(), system_clock()),
    );
    run(
        &mut g,
        &rt,
        "time limiter",
        &TimeLimiter::new(Duration::from_secs(5)),
    );
    run(&mut g, &rt, "retry", &retry());
    run(
        &mut g,
        &rt,
        "retry + breaker + rate limiter + bulkhead",
        &retry().then(breaker()).then(rate()).then(bulkhead()),
    );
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
