//! Bulkhead: at most `max_concurrent` calls run at once; up to `max_waiting` more wait for a slot; anything beyond that is refused at once. Slots are a `Semaphore` (async-lock's: fair, first come first served, on any executor) and the counts are atomics,
//! so a call costs about what a bare semaphore does: nothing here needs a transaction, because nothing else joins one. Ported from the Kotlin `Bulkhead`.

use crate::policy::{Policy, Rejected};
use crate::sync::AtomicU64;
use alloc::sync::Arc;
use async_lock::{Semaphore, SemaphoreGuard};
use core::future::Future;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;

/// Settings of a [`Bulkhead`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BulkheadConfig {
    /// Calls that run at the same time.
    pub max_concurrent: usize,
    /// Calls that may wait for a slot; more are refused.
    pub max_waiting: usize,
    /// How long a call waits for a slot before giving up; `None` waits as long as it takes.
    pub max_wait: Option<Duration>,
}

impl Default for BulkheadConfig {
    fn default() -> Self {
        Self {
            max_concurrent: 10,
            max_waiting: 10,
            max_wait: None,
        }
    }
}

/// What a bulkhead has counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BulkheadStatistics {
    /// Calls that asked to run.
    pub total: u64,
    /// Calls whose operation returned `Ok`.
    pub succeeded: u64,
    /// Calls whose operation returned `Err`.
    pub failed: u64,
    /// Calls refused (full, or waited too long).
    pub rejected: u64,
    /// Slots free right now.
    pub available: usize,
}

struct Inner {
    config: BulkheadConfig,
    slots: Semaphore,
    /// Calls running plus calls waiting: what the line capacity limits.
    in_line: AtomicUsize,
    total: AtomicU64,
    succeeded: AtomicU64,
    failed: AtomicU64,
    rejected: AtomicU64,
}

/// A bulkhead. Cheap to clone: clones share the same slots and counts.
#[derive(Clone)]
pub struct Bulkhead {
    inner: Arc<Inner>,
    timer: crate::runtime::TimerHandle,
}

impl core::fmt::Debug for Bulkhead {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Bulkhead")
            .field("config", &self.inner.config)
            .field("statistics", &self.statistics())
            .finish()
    }
}

impl Bulkhead {
    /// A bulkhead with these settings.
    #[must_use]
    pub fn new(config: BulkheadConfig) -> Self {
        let config = BulkheadConfig {
            max_concurrent: config.max_concurrent.clamp(1, usize::MAX >> 4),
            ..config
        };
        Self {
            inner: Arc::new(Inner {
                slots: Semaphore::new(config.max_concurrent),
                config,
                in_line: AtomicUsize::new(0),
                total: AtomicU64::new(0),
                succeeded: AtomicU64::new(0),
                failed: AtomicU64::new(0),
                rejected: AtomicU64::new(0),
            }),
            timer: crate::runtime::TimerHandle::default(),
        }
    }

    /// Use a timer for this handle's waiting timeout instead of the process-wide timer.
    #[must_use]
    pub fn with_timer(mut self, timer: impl crate::Timer) -> Self {
        self.timer = crate::runtime::TimerHandle::new(timer);
        self
    }

    /// The counts so far.
    #[must_use]
    pub fn statistics(&self) -> BulkheadStatistics {
        let i = &self.inner;
        BulkheadStatistics {
            total: i.total.load(Ordering::Relaxed),
            succeeded: i.succeeded.load(Ordering::Relaxed),
            failed: i.failed.load(Ordering::Relaxed),
            rejected: i.rejected.load(Ordering::Relaxed),
            available: i.slots.available_permits(),
        }
    }

    /// Reserve a place in line, or `None` when the line is full. One atomic step, so two callers cannot both take the last place. Everyone in line counts, the callers about to
    /// take a free slot too: otherwise two callers racing for the last slot are both let in, and the loser waits although no waiting is allowed.
    fn enter_line(&self) -> Option<Line<'_>> {
        let i = &self.inner;
        i.total.fetch_add(1, Ordering::Relaxed);
        let cap = i.config.max_concurrent.saturating_add(i.config.max_waiting);
        let mut n = i.in_line.load(Ordering::Acquire);
        let entered = loop {
            if n >= cap {
                break false;
            }
            match i
                .in_line
                .compare_exchange_weak(n, n + 1, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break true,
                Err(now) => n = now,
            }
        };
        if entered {
            Some(Line {
                inner: i,
                permit: None,
            })
        } else {
            i.rejected.fetch_add(1, Ordering::Relaxed);
            None
        }
    }
}

/// A place in line, and later the slot. Dropping it (finished, timed out or cancelled) leaves the line **first** and frees the slot after, so a call arriving in between is never
/// refused although a slot is free.
struct Line<'a> {
    inner: &'a Inner,
    permit: Option<SemaphoreGuard<'a>>,
}

impl Drop for Line<'_> {
    fn drop(&mut self) {
        self.inner.in_line.fetch_sub(1, Ordering::AcqRel);
        // `permit` is released after this, as a field
    }
}

impl Policy for Bulkhead {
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
            let Some(mut line) = self.enter_line() else {
                return Err(Rejected::Full);
            };
            let i = &self.inner;
            let permit = match i.config.max_wait {
                Some(wait) => {
                    match crate::runtime::timeout_with(self.timer.get(), wait, i.slots.acquire())
                        .await
                    {
                        Ok(p) => p,
                        Err(_) => {
                            i.rejected.fetch_add(1, Ordering::Relaxed);
                            return Err(Rejected::TimedOut);
                        }
                    }
                }
                None => i.slots.acquire().await,
            };
            line.permit = Some(permit);
            let result = op().await;
            // a call dropped before it finishes counts as neither succeeded nor failed
            match &result {
                Ok(_) => i.succeeded.fetch_add(1, Ordering::Relaxed),
                Err(_) => i.failed.fetch_add(1, Ordering::Relaxed),
            };
            result
        }
    }
}
