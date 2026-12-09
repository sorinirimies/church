//! A flaky service behind retry, a circuit breaker and a bulkhead: what each one does to the calls.
//!
//! `cargo run -p church-resilience --example policies`

use church_resilience::{
    Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, Policy, PolicyExt, Rejected,
    Retry, RetryConfig, system_clock,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

/// A service that is down for its first `down_for` calls.
async fn fetch(calls: &AtomicU32, down_for: u32) -> Result<String, String> {
    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
    tokio::time::sleep(Duration::from_millis(5)).await;
    if n <= down_for {
        Err(format!("call {n}: connection refused"))
    } else {
        Ok(format!("call {n}: 200 OK"))
    }
}

#[tokio::main]
async fn main() {
    let breaker = CircuitBreaker::new(
        CircuitBreakerConfig {
            failure_threshold: 3,
            reset_timeout: Duration::from_millis(200),
            ..CircuitBreakerConfig::default()
        },
        system_clock(),
    );
    breaker.add_listener(|from, to| println!("  breaker: {from:?} -> {to:?}"));
    let bulkhead = Bulkhead::new(BulkheadConfig {
        max_concurrent: 2,
        max_waiting: 0,
        max_wait: None,
    });
    // outermost first: a retry goes back through the breaker, and the bulkhead bounds what reaches the service
    let policy = Retry::new(RetryConfig {
        retries: 2,
        base: Duration::from_millis(20),
        ..RetryConfig::default()
    })
    .then(breaker.clone())
    .then(bulkhead.clone());

    println!("the service is down for its first 3 calls:");
    let calls = AtomicU32::new(0);
    for request in 1..=4 {
        let reply = policy
            .execute(|| async { fetch(&calls, 3).await.map_err(Rejected::Failed) })
            .await;
        match reply {
            Ok(body) => println!("  request {request}: {body}"),
            // the breaker's refusal is not retried: retrying an open circuit cannot help
            Err(refusal) => println!("  request {request}: {refusal}"),
        }
        if request == 2 {
            println!("  (waiting for the breaker's timeout)");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    println!("five calls at once through a bulkhead of two, with no waiting line:");
    let calls = Arc::new(AtomicU32::new(0));
    let tasks: Vec<_> = (0..5)
        .map(|_| {
            let (bulkhead, calls) = (bulkhead.clone(), Arc::clone(&calls));
            tokio::spawn(async move {
                bulkhead
                    .execute(|| async { fetch(&calls, 0).await.map_err(Rejected::Failed) })
                    .await
            })
        })
        .collect();
    for task in tasks {
        match task.await.expect("the call's task") {
            Ok(body) => println!("  {body}"),
            Err(refusal) => println!("  refused: {refusal}"),
        }
    }
    println!("  {:?}", bulkhead.statistics());
}
