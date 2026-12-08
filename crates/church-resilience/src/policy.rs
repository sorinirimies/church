//! The one trait every pattern implements, and how they combine.
//!
//! A [`Policy`] runs an operation (a closure that makes a future) under some protective behaviour. Policies nest: `outer.then(inner)` runs the operation through `inner`,
//! which is run through `outer`. The usual order, outermost first, is retry, circuit breaker, rate limiter, bulkhead: a retry re-enters the breaker (which can refuse
//! it), and the bulkhead bounds concurrency on the real resource.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// A boxed future, so a policy can be used through a trait object.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Why a policy did not return the operation's own result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rejected<E> {
    /// The operation ran and failed with its own error.
    Failed(E),
    /// A bulkhead or limiter is full.
    Full,
    /// A rate limiter has no permit.
    RateLimited,
    /// A circuit breaker is open.
    CircuitOpen,
    /// The call did not finish in time.
    TimedOut,
}

impl<E: std::fmt::Display> std::fmt::Display for Rejected<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Failed(e) => write!(f, "{e}"),
            Self::Full => write!(f, "no room: the bulkhead or limiter is full"),
            Self::RateLimited => write!(f, "rate limited"),
            Self::CircuitOpen => write!(f, "the circuit is open"),
            Self::TimedOut => write!(f, "timed out"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for Rejected<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Failed(e) => Some(e),
            _ => None,
        }
    }
}

impl<E> Rejected<E> {
    /// The operation's own error, when that is what it was.
    pub fn into_failed(self) -> Option<E> {
        match self {
            Self::Failed(e) => Some(e),
            _ => None,
        }
    }
}

/// Protective behaviour around an operation. The operation is any closure that makes a future (called once per attempt: a retry or a hedge calls it again), and its
/// error type belongs to each call, not to the policy, so one policy serves operations of any error type.
pub trait Policy: Send + Sync {
    /// Run `op` under this policy.
    fn execute<'a, T, E, F, Fut>(
        &'a self,
        op: F,
    ) -> impl Future<Output = Result<T, Rejected<E>>> + Send + 'a
    where
        F: Fn() -> Fut + Send + Sync + 'a,
        Fut: Future<Output = Result<T, Rejected<E>>> + Send + 'a,
        T: Send + 'a,
        E: Send + Sync + 'a;
}

/// `outer` around `inner`: the operation goes through `inner`, which goes through `outer`.
#[derive(Debug, Clone)]
pub struct Then<A, B> {
    outer: A,
    inner: B,
}

/// Combine policies with `outer.then(inner)`.
pub trait PolicyExt: Policy + Sized {
    /// `self` wraps `inner`.
    fn then<B: Policy>(self, inner: B) -> Then<Self, B> {
        Then { outer: self, inner }
    }

    /// Run `op` under this policy; when the *policy* turns the call away (a full bulkhead, a rate limit, an open circuit, a time-out of its own) call `fallback` with
    /// the refusal and return what it gives. The operation's own failures are not handled here: they are returned as they are.
    fn execute_or_fallback<'a, T, E, F, Fut, G, GFut>(
        &'a self,
        op: F,
        fallback: G,
    ) -> impl Future<Output = Result<T, Rejected<E>>> + Send + 'a
    where
        F: Fn() -> Fut + Send + Sync + 'a,
        Fut: Future<Output = Result<T, Rejected<E>>> + Send + 'a,
        G: FnOnce(Rejected<E>) -> GFut + Send + 'a,
        GFut: Future<Output = Result<T, Rejected<E>>> + Send + 'a,
        T: Send + 'a,
        E: Send + Sync + 'a,
    {
        async move {
            match self.execute(op).await {
                Err(
                    r @ (Rejected::Full
                    | Rejected::RateLimited
                    | Rejected::CircuitOpen
                    | Rejected::TimedOut),
                ) => fallback(r).await,
                other => other,
            }
        }
    }
}

impl<P: Policy> PolicyExt for P {}

impl<A: Policy, B: Policy> Policy for Then<A, B> {
    fn execute<'a, T, E, F, Fut>(
        &'a self,
        op: F,
    ) -> impl Future<Output = Result<T, Rejected<E>>> + Send + 'a
    where
        F: Fn() -> Fut + Send + Sync + 'a,
        Fut: Future<Output = Result<T, Rejected<E>>> + Send + 'a,
        T: Send + 'a,
        E: Send + Sync + 'a,
    {
        // the outer policy runs "the inner policy running the operation"; it may do that more than once (a retry)
        let inner = &self.inner;
        let op = Arc::new(op);
        self.outer.execute(move || {
            let op = Arc::clone(&op);
            async move { inner.execute(move || op()).await }
        })
    }
}

/// A policy that does nothing: runs the operation as it is. The unit of [`PolicyExt::then`].
#[derive(Debug, Clone, Copy, Default)]
pub struct Identity;

impl Policy for Identity {
    fn execute<'a, T, E, F, Fut>(
        &'a self,
        op: F,
    ) -> impl Future<Output = Result<T, Rejected<E>>> + Send + 'a
    where
        F: Fn() -> Fut + Send + Sync + 'a,
        Fut: Future<Output = Result<T, Rejected<E>>> + Send + 'a,
        T: Send + 'a,
        E: Send + Sync + 'a,
    {
        op()
    }
}
