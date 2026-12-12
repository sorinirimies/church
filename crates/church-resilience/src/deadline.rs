//! A [`Deadline`] through the policies: a limit that is the time **left** (not a fresh timeout of its own), and retries that do not start what cannot finish.
//!
//! A chain of calls each with its own timeout can take the sum of them, and a retry loop does not know that the caller gave up long ago. With one `Deadline` passed down, every
//! step is bounded by what remains of the same budget: [`DeadlineLimit`] bounds one call, and [`Retry::execute_by`](crate::Retry::execute_by) does not wait for a retry
//! that would begin after the deadline.

use crate::clock::SharedClock;
use crate::policy::{Policy, Rejected};
use church_clock::Deadline;
use core::future::Future;

/// Bounds a call by the time left until a [`Deadline`]: none left, and it is not even started ([`Rejected::TimedOut`]); some, and the call is dropped when it runs out.
/// Where [`TimeLimiter`](crate::TimeLimiter) gives every call the same time, this gives each the rest of one budget, so it composes down a chain.
#[derive(Clone)]
pub struct DeadlineLimit {
    deadline: Deadline,
    clock: SharedClock,
    timer: crate::runtime::TimerHandle,
}

impl core::fmt::Debug for DeadlineLimit {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("DeadlineLimit")
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl DeadlineLimit {
    /// A limit that ends at `deadline` on `clock`.
    #[must_use]
    pub fn new(deadline: Deadline, clock: SharedClock) -> Self {
        Self {
            deadline,
            clock,
            timer: crate::runtime::TimerHandle::default(),
        }
    }

    /// Use a timer for this limit. It must advance consistently with the deadline's clock.
    #[must_use]
    pub fn with_timer(mut self, timer: impl crate::Timer) -> Self {
        self.timer = crate::runtime::TimerHandle::new(timer);
        self
    }

    /// The deadline.
    #[must_use]
    pub fn deadline(&self) -> Deadline {
        self.deadline
    }

    /// The time left now.
    #[must_use]
    pub fn remaining(&self) -> core::time::Duration {
        self.deadline.remaining(&*self.clock)
    }
}

impl Policy for DeadlineLimit {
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
            let left = self.remaining();
            if left.is_zero() {
                return Err(Rejected::TimedOut);
            }
            match crate::runtime::timeout_with(self.timer.get(), left, op()).await {
                Ok(result) => result,
                Err(_elapsed) => Err(Rejected::TimedOut),
            }
        }
    }
}
