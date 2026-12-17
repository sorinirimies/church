//! The one trait every pattern implements, and how they combine.
//!
//! A [`Policy`] runs an operation (a closure that makes a future) under some protective behaviour. Policies nest: `outer.then(inner)` runs the operation through `inner`,
//! which is run through `outer`. The usual order, outermost first, is retry, circuit breaker, rate limiter, bulkhead: a retry re-enters the breaker (which can refuse
//! it), and the bulkhead bounds concurrency on the real resource.

use crate::sync::{Box, Vec, isolate};
use alloc::sync::Arc;
use core::future::Future;
use core::pin::Pin;

/// A boxed future, so a policy can be used through a trait object.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// `policy.execute(op)`, boxed. Rust 1.90 and 1.91 reject an `async` block of a generic function that awaits `P::execute` directly (its `impl Future` return
/// type is not proven to outlive the block; rust-lang/rust#100013). The box is the workaround at those sites; rustc 1.92 accepts the direct form. Costs one allocation per call.
pub(crate) fn boxed_execute<'a, P, T, E, F, Fut>(
    policy: &'a P,
    op: F,
) -> BoxFuture<'a, Result<T, Rejected<E>>>
where
    P: Policy,
    F: Fn() -> Fut + Send + Sync + 'a,
    Fut: Future<Output = Result<T, Rejected<E>>> + Send + 'a,
    T: Send + 'a,
    E: Send + Sync + 'a,
{
    Box::pin(policy.execute(op))
}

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

impl<E: core::fmt::Display> core::fmt::Display for Rejected<E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Failed(e) => write!(f, "{e}"),
            Self::Full => write!(f, "no room: the bulkhead or limiter is full"),
            Self::RateLimited => write!(f, "rate limited"),
            Self::CircuitOpen => write!(f, "the circuit is open"),
            Self::TimedOut => write!(f, "timed out"),
        }
    }
}

impl<E: core::error::Error + 'static> core::error::Error for Rejected<E> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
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

    /// `self`, telling `listener` how every call ended and how long it took. The counterpart of per-pattern listeners: it works on any policy, and on
    /// a chain as on one pattern. A listener that panics is ignored.
    fn observed<L>(self, listener: L) -> Observed<Self, L>
    where
        L: Fn(Outcome, core::time::Duration) + Send + Sync,
    {
        Observed {
            policy: self,
            listener,
            timer: crate::runtime::TimerHandle::default(),
        }
    }

    /// `self`, counting every call by how it ended (`church_calls_total`, labelled `policy` = `name` and `outcome`) and timing it (`church_call_duration`) in `metrics`.
    /// A shorthand for [`observed`](Self::observed) with a [`Metrics`](crate::Metrics).
    fn metered(
        self,
        name: &'static str,
        metrics: Arc<dyn crate::Metrics>,
    ) -> Observed<Self, impl Fn(Outcome, core::time::Duration) + Send + Sync> {
        self.observed(move |outcome, elapsed| {
            crate::metrics::record_call(&*metrics, name, outcome, elapsed)
        })
    }

    /// This policy behind a pointer, with its type erased: see [`DynPolicy`].
    fn boxed(self) -> DynPolicy
    where
        Self: 'static,
    {
        DynPolicy::new(self)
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
            match boxed_execute(self, op).await {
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
        async move {
            let op = &op;
            boxed_execute(&self.outer, || self.inner.execute(op)).await
        }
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

/// How a call through a policy ended, for [`PolicyExt::observed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Outcome {
    /// The operation returned a value.
    Succeeded,
    /// The operation ran and failed with its own error.
    Failed,
    /// A bulkhead or limiter was full.
    Full,
    /// A rate limiter had no permit.
    RateLimited,
    /// A circuit breaker was open.
    CircuitOpen,
    /// The call did not finish in time.
    TimedOut,
}

impl Outcome {
    /// Whether a policy turned the call away (anything but the operation's own success or failure).
    #[must_use]
    pub fn is_refusal(self) -> bool {
        !matches!(self, Self::Succeeded | Self::Failed)
    }

    fn of<T, E>(result: &Result<T, Rejected<E>>) -> Self {
        match result {
            Ok(_) => Self::Succeeded,
            Err(Rejected::Failed(_)) => Self::Failed,
            Err(Rejected::Full) => Self::Full,
            Err(Rejected::RateLimited) => Self::RateLimited,
            Err(Rejected::CircuitOpen) => Self::CircuitOpen,
            Err(Rejected::TimedOut) => Self::TimedOut,
        }
    }
}

/// A policy that reports every call to a listener. Made by [`PolicyExt::observed`].
#[derive(Clone)]
pub struct Observed<P, L> {
    policy: P,
    listener: L,
    timer: crate::runtime::TimerHandle,
}

impl<P, L> Observed<P, L> {
    /// Use a timer for elapsed-time observations instead of the process-wide timer.
    #[must_use]
    pub fn with_timer(mut self, timer: impl crate::Timer) -> Self {
        self.timer = crate::runtime::TimerHandle::new(timer);
        self
    }
}

impl<P: core::fmt::Debug, L> core::fmt::Debug for Observed<P, L> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Observed")
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl<P, L> Policy for Observed<P, L>
where
    P: Policy,
    L: Fn(Outcome, core::time::Duration) + Send + Sync,
{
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
        async move {
            let started = self.timer.get().now();
            let result = boxed_execute(&self.policy, op).await;
            let (outcome, took) = (
                Outcome::of(&result),
                self.timer.get().now().saturating_sub(started),
            );
            isolate(|| {
                (self.listener)(outcome, took);
            });
            result
        }
    }
}

type AnyValue = Box<dyn core::any::Any + Send>;
type AnyError = Box<dyn core::any::Any + Send + Sync>;
type Erased = Result<AnyValue, Rejected<AnyError>>;
type ErasedOp<'a> = dyn Fn() -> BoxFuture<'a, Erased> + Send + Sync + 'a;

/// A policy with the types of the operation erased, so that it can live behind a pointer.
trait ErasedPolicy: Send + Sync {
    fn execute_erased<'a>(&'a self, op: &'a ErasedOp<'a>) -> BoxFuture<'a, Erased>;
}

impl<P: Policy> ErasedPolicy for P {
    fn execute_erased<'a>(&'a self, op: &'a ErasedOp<'a>) -> BoxFuture<'a, Erased> {
        Box::pin(self.execute(op))
    }
}

/// Policies one inside the other, the first outermost.
struct Chain(Vec<DynPolicy>);

impl ErasedPolicy for Chain {
    fn execute_erased<'a>(&'a self, op: &'a ErasedOp<'a>) -> BoxFuture<'a, Erased> {
        run_chain(&self.0, op)
    }
}

fn run_chain<'a>(policies: &'a [DynPolicy], op: &'a ErasedOp<'a>) -> BoxFuture<'a, Erased> {
    match policies.split_first() {
        None => op(),
        Some((outer, inner)) => Box::pin(async move {
            let rest = move || -> BoxFuture<'_, Erased> { run_chain(inner, op) };
            outer.0.execute_erased(&rest).await
        }),
    }
}

/// A policy whose type is not known until the program runs: chosen from configuration, or a chain built from a list.
///
/// [`Policy`] is generic over the operation, which is what lets `a.then(b)` compile to plain calls, and what keeps it from being a trait object. A
/// `DynPolicy` pays for one with a boxed future per policy and call, and asks that the operation's value and error be `'static`.
///
/// ```
/// use church_resilience::{Bulkhead, BulkheadConfig, DynPolicy, PolicyExt, Rejected, Retry, RetryConfig};
///
/// # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
/// let wanted = ["retry", "bulkhead"];   // say, from a configuration file
/// let chain = DynPolicy::combine(wanted.iter().map(|name| match *name {
///     "retry" => Retry::new(RetryConfig::default()).boxed(),
///     _ => Bulkhead::new(BulkheadConfig::default()).boxed(),
/// }));
/// let reply: Result<u32, Rejected<String>> = chain.execute(|| async { Ok(7) }).await;
/// assert_eq!(reply, Ok(7));
/// # });
/// ```
#[derive(Clone)]
pub struct DynPolicy(Arc<dyn ErasedPolicy>);

impl core::fmt::Debug for DynPolicy {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("DynPolicy").finish_non_exhaustive()
    }
}

impl DynPolicy {
    /// `policy`, with its type erased.
    #[must_use]
    pub fn new(policy: impl Policy + 'static) -> Self {
        Self(Arc::new(policy))
    }

    /// The policies one inside the other: the first is outermost, like `first.then(second).then(third)`. None at all is a policy that does nothing.
    #[must_use]
    pub fn combine(policies: impl IntoIterator<Item = Self>) -> Self {
        Self(Arc::new(Chain(policies.into_iter().collect())))
    }

    /// Run `op` under this policy.
    ///
    /// # Errors
    ///
    /// What the policy or the operation returns.
    pub async fn execute<T, E, F, Fut>(&self, op: F) -> Result<T, Rejected<E>>
    where
        F: Fn() -> Fut + Send + Sync,
        Fut: Future<Output = Result<T, Rejected<E>>> + Send,
        T: Send + 'static,
        E: Send + Sync + 'static,
    {
        let erased = || -> BoxFuture<'_, Erased> {
            let attempt = op();
            Box::pin(async move {
                match attempt.await {
                    Ok(value) => {
                        let boxed: AnyValue = Box::new(value);
                        Ok(boxed)
                    }
                    Err(Rejected::Failed(e)) => {
                        let boxed: AnyError = Box::new(e);
                        Err(Rejected::Failed(boxed))
                    }
                    Err(Rejected::Full) => Err(Rejected::Full),
                    Err(Rejected::RateLimited) => Err(Rejected::RateLimited),
                    Err(Rejected::CircuitOpen) => Err(Rejected::CircuitOpen),
                    Err(Rejected::TimedOut) => Err(Rejected::TimedOut),
                }
            })
        };
        // a policy returns what the operation made, or a refusal of its own: the types inside the boxes are the ones put in above
        match self.0.execute_erased(&erased).await {
            Ok(value) => Ok(*value
                .downcast::<T>()
                .expect("a policy returns the operation's own value")),
            Err(Rejected::Failed(e)) => Err(Rejected::Failed(
                *e.downcast::<E>()
                    .expect("a policy returns the operation's own error"),
            )),
            Err(Rejected::Full) => Err(Rejected::Full),
            Err(Rejected::RateLimited) => Err(Rejected::RateLimited),
            Err(Rejected::CircuitOpen) => Err(Rejected::CircuitOpen),
            Err(Rejected::TimedOut) => Err(Rejected::TimedOut),
        }
    }
}
