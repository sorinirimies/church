//! `PolicyLayer`: a policy around a `tower::Service`.
#![cfg(all(feature = "tokio", feature = "tower"))]

use church_resilience::{
    Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, CircuitState, ManualClock,
    PolicyExt, PolicyLayer, Rejected, Retry, RetryConfig, TimeLimiter,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tower::{Layer, Service, ServiceBuilder, ServiceExt, service_fn};

fn retry(retries: u32) -> Retry {
    Retry::new(RetryConfig {
        retries,
        base: Duration::from_millis(10),
        factor: 1.0,
        max_delay: Duration::from_millis(10),
        jitter: 0.0,
    })
}

/// A service that fails its first `fail` calls, then echoes the request with the call number.
fn flaky(
    fail: u32,
    calls: &Arc<AtomicU32>,
) -> impl Service<
    String,
    Response = String,
    Error = String,
    Future = impl Future<Output = Result<String, String>> + Send + use<>,
> + Clone
+ Send
+ use<> {
    let calls = Arc::clone(calls);
    service_fn(move |request: String| {
        let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
        async move {
            if n <= fail {
                Err(format!("call {n} failed"))
            } else {
                Ok(format!("{request}#{n}"))
            }
        }
    })
}

#[tokio::test(start_paused = true)]
async fn a_retry_layer_calls_the_service_again_with_the_same_request() {
    let calls = Arc::new(AtomicU32::new(0));
    let service = ServiceBuilder::new()
        .layer(PolicyLayer::new(retry(3)))
        .service(flaky(2, &calls));
    assert_eq!(
        service.oneshot("ping".to_string()).await,
        Ok("ping#3".into())
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn the_services_error_is_failed_and_a_refusal_is_the_policys_own() {
    let calls = Arc::new(AtomicU32::new(0));
    let clock = ManualClock::new();
    let breaker = CircuitBreaker::new(
        CircuitBreakerConfig {
            failure_threshold: 2,
            ..CircuitBreakerConfig::default()
        },
        Arc::new(clock.clone()),
    );
    let layer = PolicyLayer::new(breaker.clone());
    // two services from one layer (and a clone of one): one breaker for all of them
    let mut a = layer.layer(flaky(100, &calls));
    let b = layer.clone().layer(flaky(100, &calls));
    let c = a.clone();

    assert_eq!(
        a.ready().await.unwrap().call("x".into()).await,
        Err(Rejected::Failed("call 1 failed".into()))
    );
    assert_eq!(
        b.oneshot("x".into()).await,
        Err(Rejected::Failed("call 2 failed".into()))
    );
    assert_eq!(breaker.state(), CircuitState::Open);
    assert_eq!(c.oneshot("x".into()).await, Err(Rejected::CircuitOpen));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the open circuit kept the third call away"
    );
}

/// A service that is never ready, and one whose readiness fails.
#[derive(Debug, Clone)]
struct Unready(Option<&'static str>);

impl Service<u32> for Unready {
    type Response = u32;
    type Error = &'static str;
    type Future = std::future::Ready<Result<u32, &'static str>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match self.0 {
            Some(e) => Poll::Ready(Err(e)),
            None => Poll::Pending,
        }
    }

    fn call(&mut self, request: u32) -> Self::Future {
        std::future::ready(Ok(request))
    }
}

#[tokio::test(start_paused = true)]
async fn waiting_for_the_inner_service_happens_under_the_policy() {
    // the wrapped service is always ready to take a call; the wait for the inner one is part of the call, so the time limit covers it
    let mut stuck =
        PolicyLayer::new(TimeLimiter::new(Duration::from_millis(50))).layer(Unready(None));
    let start = tokio::time::Instant::now();
    assert_eq!(
        stuck.ready().await.unwrap().call(1).await,
        Err(Rejected::TimedOut)
    );
    assert_eq!(start.elapsed(), Duration::from_millis(50));

    // a service that fails to become ready is a failure of the service, and is retried like one
    let broken = PolicyLayer::new(retry(2)).layer(Unready(Some("no connection")));
    let start = tokio::time::Instant::now();
    assert_eq!(
        broken.oneshot(1).await,
        Err(Rejected::Failed("no connection"))
    );
    assert_eq!(start.elapsed(), Duration::from_millis(20), "two retries");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chain_of_policies_is_one_layer_and_the_service_can_be_spawned() {
    let calls = Arc::new(AtomicU32::new(0));
    let bulkhead = Bulkhead::new(BulkheadConfig {
        max_concurrent: 2,
        max_waiting: 64,
        max_wait: None,
    });
    let service = PolicyLayer::new(retry(1).then(bulkhead.clone())).layer(flaky(0, &calls));
    let tasks: Vec<_> = (0..16)
        .map(|i| tokio::spawn(service.clone().oneshot(format!("r{i}"))))
        .collect();
    for t in tasks {
        assert!(t.await.unwrap().is_ok());
    }
    let s = bulkhead.statistics();
    assert_eq!((s.succeeded, s.available), (16, 2));
    let printable = PolicyLayer::new(retry(0)).layer(Unready(None));
    assert!(format!("{printable:?}").contains("PolicyService"));
    assert!(format!("{:?}", PolicyLayer::new(retry(0))).contains("PolicyLayer"));
}
