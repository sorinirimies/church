//! Named transaction sites with counters: how often a transaction **lost** to another one, how often it had to wait, how often it commit, so that a user can see
//! where STM is the bottleneck instead of guessing.
//!
//! ```
//! # #[cfg(feature = "std")] {
//! use church_stm::{Site, TVar};
//!
//! let counter = TVar::new(0);
//! let site = Site::new("increment");
//! site.atomically_blocking(|tx| tx.modify(&counter, |n| n + 1));
//! let stats = site.stats();
//! assert_eq!((stats.commits, stats.conflicts, stats.waits), (1, 0, 0));
//! # }
//! ```

use crate::run::Run;
use crate::sync::{Arc, AtomicU64, Ordering};
use crate::tx::{Stm, Tx};
use core::future::Future;

/// What a [`Site`] has counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SiteStats {
    /// Times the transaction's function ran (a conflict, a wait and a success each count).
    pub attempts: u64,
    /// Transactions that committed (or gave their result, for a failed [`atomically_try`](crate::atomically_try)).
    pub commits: u64,
    /// Attempts lost to another transaction: something read was committed over, so the function ran again. `conflicts / attempts` is how contended the site is.
    pub conflicts: u64,
    /// Times the transaction went to sleep in a [`retry`](crate::Tx::retry), until a variable it read changed.
    pub waits: u64,
    /// Attempts run alone, with no commit beside them, because the transaction had lost too often in a row (the starvation guard).
    pub alone: u64,
}

#[derive(Debug, Default)]
pub(crate) struct Counters {
    attempts: AtomicU64,
    commits: AtomicU64,
    conflicts: AtomicU64,
    waits: AtomicU64,
    alone: AtomicU64,
}

impl Counters {
    pub(crate) fn attempt(&self) {
        self.attempts.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn commit(&self) {
        self.commits.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn conflict(&self) {
        self.conflicts.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn wait(&self) {
        self.waits.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn alone(&self) {
        self.alone.fetch_add(1, Ordering::Relaxed);
    }
}

/// A named place in a program where transactions are run, with counters. Cheap to clone (the clones share the counters): keep one per place and run its
/// transactions through [`atomically`](Self::atomically), and read [`stats`](Self::stats) from a metrics endpoint or a test.
#[derive(Debug, Clone)]
pub struct Site {
    name: &'static str,
    counters: Arc<Counters>,
}

impl Site {
    /// A site called `name`.
    #[must_use]
    pub fn new(name: &'static str) -> Self {
        Self {
            name,
            counters: Arc::new(Counters::default()),
        }
    }

    /// The name given.
    #[must_use]
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// What has been counted so far.
    #[must_use]
    pub fn stats(&self) -> SiteStats {
        let c = &self.counters;
        SiteStats {
            attempts: c.attempts.load(Ordering::Relaxed),
            commits: c.commits.load(Ordering::Relaxed),
            conflicts: c.conflicts.load(Ordering::Relaxed),
            waits: c.waits.load(Ordering::Relaxed),
            alone: c.alone.load(Ordering::Relaxed),
        }
    }

    /// [`atomically`](crate::atomically), counted here.
    pub fn atomically<T, F>(&self, f: F) -> impl Future<Output = T> + use<T, F>
    where
        F: FnMut(&mut Tx) -> Stm<T>,
    {
        Run::counted(f, |_| true, Arc::clone(&self.counters))
    }

    /// [`atomically_try`](crate::atomically_try), counted here.
    pub fn atomically_try<T, E, F>(&self, f: F) -> impl Future<Output = Result<T, E>> + use<T, E, F>
    where
        F: FnMut(&mut Tx) -> Stm<Result<T, E>>,
    {
        Run::counted(f, Result::is_ok, Arc::clone(&self.counters))
    }

    /// [`atomically_blocking`](crate::atomically_blocking), counted here.
    #[cfg(feature = "std")]
    pub fn atomically_blocking<T, F>(&self, f: F) -> T
    where
        F: FnMut(&mut Tx) -> Stm<T>,
    {
        crate::run::block_on(self.atomically(f))
    }
}
