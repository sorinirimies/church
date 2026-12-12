//! Hedged requests: start the call; if it has not finished after `delay`, start a second identical one, and so on up to `max_hedges` extra; the first success wins and the
//! rest are dropped. If every attempt fails the last error is returned. Cuts the slow tail of a service whose calls are sometimes slow, at the cost of extra load, so the
//! operation must be safe to run more than once at the same time (an idempotent read). Ported from the Kotlin `hedge`.

use crate::policy::{Policy, Rejected};
use crate::sync::{Box, Vec, vec};
use core::future::Future;
use core::time::Duration;

/// Settings of a [`Hedge`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HedgeConfig {
    /// How long to wait for an attempt before starting the next one (the second starts after `delay`, the third after `2 * delay`, ...).
    pub delay: Duration,
    /// Extra attempts beyond the first.
    pub max_hedges: u32,
}

impl Default for HedgeConfig {
    fn default() -> Self {
        Self {
            delay: Duration::from_millis(100),
            max_hedges: 1,
        }
    }
}

/// A hedging policy.
#[derive(Debug, Clone, Copy)]
pub struct Hedge {
    config: HedgeConfig,
}

impl Hedge {
    /// A hedging policy.
    #[must_use]
    pub fn new(config: HedgeConfig) -> Self {
        Self {
            config: HedgeConfig {
                delay: config.delay.max(Duration::from_millis(1)),
                ..config
            },
        }
    }

    /// Use an instance timer for hedging without changing the copyable `Hedge` type.
    #[must_use]
    pub fn with_timer(self, timer: impl crate::Timer) -> TimedHedge {
        TimedHedge {
            hedge: self,
            timer: crate::runtime::TimerHandle::new(timer),
        }
    }
}

/// A hedge using its own timer; clones share the timer.
#[derive(Debug, Clone)]
pub struct TimedHedge {
    hedge: Hedge,
    timer: crate::runtime::TimerHandle,
}

impl Policy for TimedHedge {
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
        async move { run_hedge(self.hedge.config, op, &self.timer).await }
    }
}

impl Policy for Hedge {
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
            let timer = crate::runtime::TimerHandle::default();
            run_hedge(self.config, op, &timer).await
        }
    }
}

async fn run_hedge<'a, T, E, F, Fut>(
    cfg: HedgeConfig,
    op: F,
    clock: &'a crate::runtime::TimerHandle,
) -> Result<T, Rejected<E>>
where
    F: Fn() -> Fut + Send + Sync + 'a,
    Fut: Future<Output = Result<T, Rejected<E>>> + Send + 'a,
    T: Send + 'a,
    E: Send + Sync + 'a,
{
    // the attempts are polled together on this task (no spawning: the operation may borrow), each started at its own time
    let mut attempts: Attempts<'a, T, E> = vec![Box::pin(op())];
    let mut started = 1u32; // attempts started so far; at most 1 + max_hedges
    // while more attempts may still be started, a timer says when to start the next. It is set when an attempt starts and left alone when one
    // fails, so a failure does not push the next hedge back
    let hedge_timer = |started: u32| (started <= cfg.max_hedges).then(|| clock.sleep(cfg.delay));
    let mut timer = hedge_timer(started);
    loop {
        match poll_any(&mut attempts, timer.as_mut()).await {
            Step::Finished(Ok(v)) => return Ok(v),
            Step::Finished(Err(e)) => {
                // another attempt is still running: it may yet succeed
                if !attempts.is_empty() {
                    continue;
                }
                // none is running: start the next now if one is allowed, otherwise this was the last attempt and its error is the answer
                if started > cfg.max_hedges {
                    return Err(e);
                }
            }
            Step::TimeToHedge => {}
        }
        attempts.push(Box::pin(op()));
        started += 1;
        timer = hedge_timer(started);
    }
}

/// The attempts that are running, each a boxed future so they can be of the same type.
type Attempts<'a, T, E> =
    Vec<core::pin::Pin<Box<dyn Future<Output = Result<T, Rejected<E>>> + Send + 'a>>>;

enum Step<T, E> {
    Finished(Result<T, Rejected<E>>),
    TimeToHedge,
}

/// Wait for the first of the attempts to finish (removing it), or for the hedge timer when there is one.
async fn poll_any<'a, T, E>(
    attempts: &mut Attempts<'a, T, E>,
    mut timer: Option<&mut crate::policy::BoxFuture<'static, ()>>,
) -> Step<T, E> {
    core::future::poll_fn(|cx| {
        use core::task::Poll;
        for i in 0..attempts.len() {
            if let Poll::Ready(r) = attempts[i].as_mut().poll(cx) {
                drop(attempts.swap_remove(i));
                return Poll::Ready(Step::Finished(r));
            }
        }
        if let Some(t) = timer.as_mut()
            && t.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(Step::TimeToHedge);
        }
        Poll::Pending
    })
    .await
}
