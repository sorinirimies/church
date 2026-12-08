//! The one trait every pattern implements, and how they combine.
//!
//! A [`Policy`] runs an operation (a closure that makes a future) under some protective behaviour. Policies nest: `outer.then(inner)` runs the operation through `inner`,
//! which is run through `outer`. The usual order, outermost first, is retry, circuit breaker, rate limiter, bulkhead: a retry re-enters the breaker (which can refuse
//! it), and the bulkhead bounds concurrency on the real resource.

use std::future::Future;
use std::pin::Pin;

/// A boxed future, so a policy can be used through a trait object.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The operation a policy runs: called once per attempt, each call making a fresh future. It is passed by reference for exactly as long as the policy runs it.
pub type Operation<'op, T, E> = &'op (dyn Fn() -> BoxFuture<'op, Result<T, E>> + Send + Sync);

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
    /// The retry budget has no tokens left.
    BudgetExhausted,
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
            Self::BudgetExhausted => write!(f, "the retry budget is exhausted"),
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

/// Protective behaviour around an operation. The operation's error type belongs to each call, not to the policy, so one policy serves operations of any error type.
pub trait Policy: Send + Sync {
    /// Run `op` under this policy.
    fn execute<'op, T, E>(
        &'op self,
        op: Operation<'op, T, Rejected<E>>,
    ) -> BoxFuture<'op, Result<T, Rejected<E>>>
    where
        T: Send + 'op,
        E: Send + Sync + 'op;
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
}

impl<P: Policy> PolicyExt for P {}

impl<A: Policy, B: Policy> Policy for Then<A, B> {
    fn execute<'op, T, E>(
        &'op self,
        op: Operation<'op, T, Rejected<E>>,
    ) -> BoxFuture<'op, Result<T, Rejected<E>>>
    where
        T: Send + 'op,
        E: Send + Sync + 'op,
    {
        let inner = &self.inner;
        // the outer policy runs "the inner policy running the operation"; it may do that more than once (a retry)
        Box::pin(async move {
            let through_inner =
                move || -> BoxFuture<'_, Result<T, Rejected<E>>> { inner.execute(op) };
            self.outer.execute(&through_inner).await
        })
    }
}

/// A policy that does nothing: runs the operation as it is. The unit of [`PolicyExt::then`].
#[derive(Debug, Clone, Copy, Default)]
pub struct Identity;

impl Policy for Identity {
    fn execute<'op, T, E>(
        &'op self,
        op: Operation<'op, T, Rejected<E>>,
    ) -> BoxFuture<'op, Result<T, Rejected<E>>>
    where
        T: Send + 'op,
        E: Send + Sync + 'op,
    {
        op()
    }
}
