//! Bulkhead: at most `max_concurrent` calls run at once; up to `max_waiting` more wait for a slot; anything beyond that is refused at once. Waiting is by STM `retry`, so
//! a waiting call sleeps until a slot is released. Ported from the Kotlin `Bulkhead`.

use crate::policy::{Policy, Rejected};
use church_stm::{TVar, atomically, check};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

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

#[derive(Debug, Clone, Copy, Default)]
struct Counts {
    active: usize,
    waiting: usize,
    total: u64,
    succeeded: u64,
    failed: u64,
    rejected: u64,
}

/// A bulkhead. Cheap to clone: clones share the same slots and counts.
#[derive(Debug, Clone)]
pub struct Bulkhead {
    config: BulkheadConfig,
    state: Arc<TVar<Counts>>,
}

impl Bulkhead {
    /// A bulkhead with these settings.
    #[must_use]
    pub fn new(config: BulkheadConfig) -> Self {
        Self {
            config: BulkheadConfig {
                max_concurrent: config.max_concurrent.max(1),
                ..config
            },
            state: Arc::new(TVar::new(Counts::default())),
        }
    }

    /// The counts so far.
    #[must_use]
    pub fn statistics(&self) -> BulkheadStatistics {
        let c = self.state.read_atomic();
        BulkheadStatistics {
            total: c.total,
            succeeded: c.succeeded,
            failed: c.failed,
            rejected: c.rejected,
            available: self.config.max_concurrent.saturating_sub(c.active),
        }
    }

    /// Reserve a place in line, or `false` when the line is full. All in one transaction, so two callers cannot both take the last place.
    async fn enter_line(&self) -> bool {
        let cfg = self.config;
        atomically(|tx| {
            let mut c = tx.read(&self.state)?;
            c.total += 1;
            let room = c.active < cfg.max_concurrent || c.waiting < cfg.max_waiting;
            if room {
                c.waiting += 1;
            } else {
                c.rejected += 1;
            }
            tx.write(&self.state, c);
            Ok(room)
        })
        .await
    }

    /// Wait until a slot is free and take it (a transaction that retries until `active < max`).
    async fn take_slot(&self) {
        let max = self.config.max_concurrent;
        atomically(|tx| {
            let mut c = tx.read(&self.state)?;
            check(c.active < max)?;
            c.waiting -= 1;
            c.active += 1;
            tx.write(&self.state, c);
            Ok(())
        })
        .await;
    }

    /// Give up a place in line (a wait that timed out, or was cancelled).
    async fn leave_line(&self, rejected: bool) {
        atomically(|tx| {
            let mut c = tx.read(&self.state)?;
            c.waiting = c.waiting.saturating_sub(1);
            if rejected {
                c.rejected += 1;
            }
            tx.write(&self.state, c);
            Ok(())
        })
        .await;
    }

    async fn release(&self, ok: bool) {
        atomically(|tx| {
            let mut c = tx.read(&self.state)?;
            c.active = c.active.saturating_sub(1);
            if ok {
                c.succeeded += 1;
            } else {
                c.failed += 1;
            }
            tx.write(&self.state, c);
            Ok(())
        })
        .await;
    }
}

/// Puts a place in line back if the waiting call is dropped (cancelled) before it gets a slot.
struct LineGuard<'a> {
    bulkhead: &'a Bulkhead,
    armed: bool,
}

impl Drop for LineGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            // a dropped future cannot await: undo the reservation with a blocking transaction (short and never waits)
            let b = self.bulkhead;
            church_stm::atomically_blocking(|tx| {
                let mut c = tx.read(&b.state)?;
                c.waiting = c.waiting.saturating_sub(1);
                tx.write(&b.state, c);
                Ok(())
            });
        }
    }
}

/// Gives the slot back when the running call is dropped before it finishes.
struct SlotGuard<'a> {
    bulkhead: &'a Bulkhead,
    armed: bool,
}

impl Drop for SlotGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let b = self.bulkhead;
            church_stm::atomically_blocking(|tx| {
                let mut c = tx.read(&b.state)?;
                c.active = c.active.saturating_sub(1);
                tx.write(&b.state, c);
                Ok(())
            });
        }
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
            if !self.enter_line().await {
                return Err(Rejected::Full);
            }
            let mut line = LineGuard {
                bulkhead: self,
                armed: true,
            };
            let got = match self.config.max_wait {
                Some(wait) => tokio::time::timeout(wait, self.take_slot()).await.is_ok(),
                None => {
                    self.take_slot().await;
                    true
                }
            };
            line.armed = false;
            if !got {
                self.leave_line(true).await;
                return Err(Rejected::TimedOut);
            }
            let mut slot = SlotGuard {
                bulkhead: self,
                armed: true,
            };
            let result = op().await;
            slot.armed = false;
            self.release(result.is_ok()).await;
            result
        }
    }
}
