//! A [`Policy`] as a [`tower_layer::Layer`], so the patterns (and chains of them) go into a `tower` stack: `axum`, `tonic`, `hyper` clients, `reqwest` middleware.
//!
//! ```
//! use church_resilience::{CircuitBreaker, CircuitBreakerConfig, PolicyExt, PolicyLayer, Rejected, Retry, RetryConfig, system_clock};
//! use tower::{ServiceBuilder, ServiceExt, service_fn};
//!
//! # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
//! let policy = Retry::new(RetryConfig::default())
//!     .then(CircuitBreaker::new(CircuitBreakerConfig::default(), system_clock()));
//! let service = ServiceBuilder::new()
//!     .layer(PolicyLayer::new(policy))
//!     .service(service_fn(|name: String| async move { Ok::<_, std::io::Error>(format!("hello {name}")) }));
//!
//! let reply: Result<String, Rejected<std::io::Error>> = service.oneshot("church".to_string()).await;
//! assert_eq!(reply.unwrap(), "hello church");
//! # });
//! ```
//!
//! The service's error `E` becomes [`Rejected<E>`]: `Failed(E)` is the service's own, the other variants are the policy turning the call away.
//!
//! A policy may run the operation more than once (a retry, a hedge), so each attempt gets its own clone of the service and of the request: both must be `Clone`. Every
//! clone of a [`PolicyService`] shares the one policy, so a breaker's state or a bulkhead's slots are the same for all of them.

use crate::policy::{BoxFuture, Policy, Rejected};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use tower_layer::Layer;
use tower_service::Service;

/// Wraps services in a policy. Cheap to clone: clones share the policy.
#[derive(Debug)]
pub struct PolicyLayer<P> {
    policy: Arc<P>,
}

impl<P> PolicyLayer<P> {
    /// A layer that runs every call of the service it wraps under `policy`.
    #[must_use]
    pub fn new(policy: P) -> Self {
        Self {
            policy: Arc::new(policy),
        }
    }
}

impl<P> Clone for PolicyLayer<P> {
    fn clone(&self) -> Self {
        Self {
            policy: Arc::clone(&self.policy),
        }
    }
}

impl<P, S> Layer<S> for PolicyLayer<P> {
    type Service = PolicyService<P, S>;

    fn layer(&self, inner: S) -> Self::Service {
        PolicyService {
            policy: Arc::clone(&self.policy),
            inner,
        }
    }
}

/// A service whose calls run under a policy. Made by [`PolicyLayer`].
#[derive(Debug)]
pub struct PolicyService<P, S> {
    policy: Arc<P>,
    inner: S,
}

impl<P, S: Clone> Clone for PolicyService<P, S> {
    fn clone(&self) -> Self {
        Self {
            policy: Arc::clone(&self.policy),
            inner: self.inner.clone(),
        }
    }
}

impl<P, S, Request> Service<Request> for PolicyService<P, S>
where
    P: Policy + 'static,
    S: Service<Request> + Clone + Send + 'static,
    S::Future: Send,
    S::Response: Send,
    S::Error: Send + Sync,
    Request: Clone + Send + 'static,
{
    type Response = S::Response;
    type Error = Rejected<S::Error>;
    type Future = BoxFuture<'static, Result<S::Response, Rejected<S::Error>>>;

    /// Always ready: each attempt waits for its own clone of the inner service inside the policy, so a service that is not ready is waited for under the time
    /// limiter, counted by the bulkhead and so on, like the rest of the call.
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request) -> Self::Future {
        let policy = Arc::clone(&self.policy);
        // what every attempt starts from; behind a lock only so that the closure is `Sync` without asking that of the service and the request
        let template = Mutex::new((self.inner.clone(), request));
        Box::pin(async move {
            policy
                .execute(|| {
                    let (mut service, request) = template
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .clone();
                    async move {
                        std::future::poll_fn(|cx| service.poll_ready(cx))
                            .await
                            .map_err(Rejected::Failed)?;
                        service.call(request).await.map_err(Rejected::Failed)
                    }
                })
                .await
        })
    }
}
