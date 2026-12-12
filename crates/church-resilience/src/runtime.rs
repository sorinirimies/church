//! The timer the policies sleep on: see [`Timer`].

use crate::policy::BoxFuture;
use alloc::boxed::Box;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;

/// The two things a policy needs from an async runtime: to sleep, and to know how much time has passed. Everything else (the state of breakers and
/// limiters, the waiting of a bulkhead) is runtime-neutral.
///
/// With the `tokio` feature (on by default) tokio's timer is used and nothing needs doing. On another executor (smol, async-std, Embassy, your own),
/// give the crate a [`Timer`] once, before the first policy waits:
///
/// ```
/// use church_resilience::{BoxFuture, Timer, set_timer};
/// use core::time::Duration;
///
/// struct MyTimer;
///
/// impl Timer for MyTimer {
///     fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
///         // the executor's own sleep, e.g. `Box::pin(smol::Timer::after(duration).map(drop))`
/// #       let _ = duration;
///         Box::pin(async {})
///     }
///     fn now(&self) -> Duration {
///         // time since any fixed moment (the executor's monotonic clock)
/// #       Duration::ZERO
///     }
/// }
///
/// // once, at start-up (with the `tokio` feature this replaces tokio's timer)
/// set_timer(MyTimer);
/// ```
pub trait Timer: Send + Sync + 'static {
    /// A future that completes after `duration`.
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()>;

    /// The time since a fixed moment (any: only differences are used). It must not go back.
    fn now(&self) -> Duration;
}

/// Optional per-instance timer; an empty handle keeps the original global behavior.
#[derive(Clone, Default)]
pub(crate) struct TimerHandle(Option<alloc::sync::Arc<dyn Timer>>);

impl core::fmt::Debug for TimerHandle {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("TimerHandle")
            .field("custom", &self.0.is_some())
            .finish()
    }
}

impl TimerHandle {
    pub(crate) fn new(timer: impl Timer) -> Self {
        Self(Some(alloc::sync::Arc::new(timer)))
    }

    pub(crate) fn get(&self) -> &dyn Timer {
        match &self.0 {
            Some(timer) => timer.as_ref(),
            None => timer(),
        }
    }

    pub(crate) fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        self.get().sleep(duration)
    }
}

static TIMER: spin::Once<Box<dyn Timer>> = spin::Once::new();

/// Make `timer` the one every policy sleeps with. The first call wins; later calls (and the `tokio` default, once one is set) change nothing. Whether
/// this call set it.
pub fn set_timer(timer: impl Timer) -> bool {
    let mut set = false;
    TIMER.call_once(|| {
        set = true;
        Box::new(timer)
    });
    set
}

/// The timer in use: the one given to [`set_timer`], or with the `tokio` feature tokio's.
///
/// # Panics
///
/// Without the `tokio` feature, when no timer was set: a policy that must wait cannot.
pub(crate) fn timer() -> &'static dyn Timer {
    #[cfg(feature = "tokio")]
    {
        TIMER.call_once(|| Box::new(TokioTimer::new())).as_ref()
    }
    #[cfg(not(feature = "tokio"))]
    {
        TIMER
            .get()
            .expect("church-resilience: no timer. Without the `tokio` feature, call `church_resilience::set_timer` at start-up")
            .as_ref()
    }
}

/// The time on the timer in use for the no_std default clock.
#[cfg(not(feature = "std"))]
pub(crate) fn now() -> Duration {
    timer().now()
}

/// The operation did not finish in time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Elapsed;

/// `future`, or `Elapsed` when it has not finished after `duration`. The future is polled first, so one that is ready is never cut off.
pub(crate) async fn timeout<F: Future>(
    duration: Duration,
    future: F,
) -> Result<F::Output, Elapsed> {
    timeout_with(timer(), duration, future).await
}

/// Timeout on an explicitly supplied timer.
pub(crate) async fn timeout_with<F: Future>(
    timer: &dyn Timer,
    duration: Duration,
    future: F,
) -> Result<F::Output, Elapsed> {
    let mut future = core::pin::pin!(future);
    let mut deadline = timer.sleep(duration);
    core::future::poll_fn(|cx: &mut Context<'_>| {
        if let Poll::Ready(v) = future.as_mut().poll(cx) {
            return Poll::Ready(Ok(v));
        }
        match Pin::new(&mut deadline).poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(Elapsed)),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

/// Give other tasks a turn: pending once, ready the next time.
pub(crate) async fn yield_now() {
    let mut yielded = false;
    core::future::poll_fn(|cx: &mut Context<'_>| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

/// Tokio's timer. Its clock is tokio's, so paused time in tests moves it.
#[cfg(feature = "tokio")]
#[derive(Debug)]
pub struct TokioTimer {
    /// A day before the timer was made: every runtime's clock reads later than this, also one paused (which starts at the real time it was made, and
    /// may have been made before the timer was), so a reading never saturates at zero.
    origin: std::time::Instant,
}

#[cfg(feature = "tokio")]
impl TokioTimer {
    /// Tokio's timer.
    #[must_use]
    pub fn new() -> Self {
        let now = std::time::Instant::now();
        Self {
            origin: now.checked_sub(Duration::from_secs(86_400)).unwrap_or(now),
        }
    }
}

#[cfg(feature = "tokio")]
impl Default for TokioTimer {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "tokio")]
impl Timer for TokioTimer {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }

    fn now(&self) -> Duration {
        tokio::time::Instant::now()
            .into_std()
            .saturating_duration_since(self.origin)
    }
}
