//! Generic composition: the combinators of `Policy` used from generic `async fn`s, over a generic policy `P`, and the futures they return are `Send`.
//!
//! Rust 1.90 and 1.91 reject an `async` block that awaits `P::execute` for a generic `P` (rust-lang/rust#100013). The crate boxes that call at each
//! such site (`policy::boxed_execute`), so the public combinators compile there. This file is the guard: the generic paths are written as `async fn`s,
//! which 1.90 accepts, and the test is run on 1.90 as well as on stable:
//!
//! ```text
//! cargo +1.90 test -p church-resilience --test generic_composition
//! ```
//!
//! An `async` block over a generic policy (in a test or downstream) is still rejected by 1.90 (checked when this file was written); do not use one here.
#![cfg(feature = "tokio")]

use church_resilience::{
    Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, Identity, ManualClock, Outcome,
    Policy, PolicyExt, Rejected, Retry, RetryConfig,
};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

type Reply = Result<u32, Rejected<String>>;

/// Fails the compile if `future` is not `Send`.
fn assert_send<F: Send>(_: &F) {}

/// `policy.then(Identity)` run once: `then` and `Identity` are generic over the policy.
async fn chained<P: Policy + Clone + 'static>(policy: P) -> Reply {
    let chain = policy.clone().then(Identity);
    let future = chain.execute(|| async { Ok::<u32, Rejected<String>>(7) });
    assert_send(&future);
    future.await
}

/// `policy` as a fallback sees it: a refusal (here, an open breaker) is answered by `fallback`, and the operation does not run.
async fn refused_then_answered<P: Policy>(policy: &P) -> Reply {
    let future = policy.execute_or_fallback(
        || async { Ok::<u32, Rejected<String>>(1) },
        |_| async { Ok::<u32, Rejected<String>>(0) },
    );
    assert_send(&future);
    future.await
}

/// The operation's own failure is not a refusal: `fallback` does not see it.
async fn own_failure_is_returned<P: Policy>(policy: &P) -> Reply {
    let future = policy.execute_or_fallback(
        || async { Err::<u32, Rejected<String>>(Rejected::Failed("own".to_string())) },
        |_| async { Ok::<u32, Rejected<String>>(0) },
    );
    assert_send(&future);
    future.await
}

/// `policy` observed: every call is reported with its outcome, in order.
async fn observed<P: Policy + 'static>(policy: P) -> (Reply, Vec<Outcome>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let listener = {
        let seen = Arc::clone(&seen);
        move |outcome: Outcome, _took: Duration| {
            seen.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(outcome)
        }
    };
    let observed = policy.observed(listener);
    let future = observed.execute(|| async { Ok::<u32, Rejected<String>>(3) });
    assert_send(&future);
    let reply = future.await;
    let outcomes = seen.lock().unwrap_or_else(PoisonError::into_inner).clone();
    (reply, outcomes)
}

/// A policy that runs its operation through `through_policy`, as a stream.
#[cfg(feature = "stream")]
async fn streamed<P: Policy + Clone + 'static>(policy: P) -> Vec<Reply> {
    use futures_util::StreamExt;
    let stream = church_resilience::through_policy(policy, || {
        futures_util::stream::iter(vec![Ok::<u32, String>(1), Ok(2)])
    });
    assert_send(&stream);
    stream.collect().await
}

/// A policy as a tower layer around a service.
#[cfg(feature = "tower")]
async fn served<P: Policy + 'static>(policy: P) -> Result<String, Rejected<std::io::Error>> {
    use tower::{ServiceBuilder, ServiceExt, service_fn};
    let service = ServiceBuilder::new()
        .layer(church_resilience::PolicyLayer::new(policy))
        .service(service_fn(|name: String| async move {
            Ok::<_, std::io::Error>(format!("hello {name}"))
        }));
    let call = service.oneshot("church".to_string());
    assert_send(&call);
    call.await
}

/// Retry, then a bulkhead, then a breaker: the order the crate documents, as one generic chain.
fn chain_of_three() -> impl Policy + Clone + 'static {
    Retry::new(RetryConfig::default()).then(
        Bulkhead::new(BulkheadConfig {
            max_concurrent: 4,
            max_waiting: 4,
            max_wait: None,
        })
        .then(CircuitBreaker::new(
            CircuitBreakerConfig {
                failure_threshold: 1,
                ..CircuitBreakerConfig::default()
            },
            Arc::new(ManualClock::new()),
        )),
    )
}

#[tokio::test]
async fn a_generic_chain_runs_and_its_future_is_send() {
    assert_eq!(chained(chain_of_three()).await, Ok(7));
    assert_eq!(chained(Retry::new(RetryConfig::default())).await, Ok(7));
}

#[tokio::test]
async fn execute_or_fallback_is_generic_over_the_policy() {
    // a breaker that opens on the first failure: the second call is refused, and the fallback answers it
    let breaker = CircuitBreaker::new(
        CircuitBreakerConfig {
            failure_threshold: 1,
            ..CircuitBreakerConfig::default()
        },
        Arc::new(ManualClock::new()),
    );
    let calls = Arc::new(AtomicU32::new(0));
    let failing = {
        let calls = Arc::clone(&calls);
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Err::<u32, Rejected<String>>(Rejected::Failed("down".to_string())) }
        }
    };
    let first = breaker
        .execute_or_fallback(failing.clone(), |_| async {
            Ok::<u32, Rejected<String>>(0)
        })
        .await;
    assert_eq!(first, Err(Rejected::Failed("down".to_string())));

    assert_eq!(refused_then_answered(&breaker).await, Ok(0));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the open circuit did not run the operation"
    );
    assert_eq!(
        own_failure_is_returned(&Identity).await,
        Err(Rejected::Failed("own".to_string())),
        "the operation's own failure is returned, not answered by the fallback"
    );
}

#[tokio::test]
async fn observed_reports_each_outcome_through_a_generic_policy() {
    let (reply, outcomes) = observed(chain_of_three()).await;
    assert_eq!(reply, Ok(3));
    assert_eq!(outcomes, vec![Outcome::Succeeded]);
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn through_policy_is_generic_over_the_policy() {
    let items = streamed(chain_of_three()).await;
    assert_eq!(items, vec![Ok(1), Ok(2)]);
}

#[cfg(feature = "tower")]
#[tokio::test]
async fn policy_layer_is_generic_over_the_policy() {
    let reply = served(chain_of_three()).await;
    assert_eq!(reply.unwrap(), "hello church");
}
