//! Software transactional memory for Rust: [`TVar`], [`atomically`], [`retry`](Tx::retry) and [`or_else`](Tx::or_else), for plain threads and for async code.
//!
//! A [`TVar`] is a shared variable. A transaction is a closure that reads and writes any number of them through a [`Tx`]; it takes effect all at once or not at all, and it
//! never sees a state that did not exist. No locks to order, no deadlocks, and operations compose: two transactions can be glued into one.
//!
//! ```
//! # #[cfg(feature = "std")]
//! # {
//! use church_stm::{atomically_blocking, check, TVar};
//!
//! let from = TVar::new(100);
//! let to = TVar::new(0);
//! atomically_blocking(|tx| {
//!     let balance = tx.read(&from)?;
//!     check(balance >= 30)?; // wait (retry) until there is enough
//!     tx.write(&from, balance - 30);
//!     tx.modify(&to, |b| b + 30)?;
//!     Ok(())
//! });
//! assert_eq!((from.read_atomic(), to.read_atomic()), (70, 30));
//! # }
//! ```
//!
//! # Waiting
//!
//! [`Tx::retry`] (or [`check`]) gives up the attempt and waits, without polling, until a variable the attempt read changes. [`Tx::or_else`] tries one transaction and, if it
//! retries, another: `take_from_a.or_else(take_from_b)` waits on both.
//!
//! # Rules
//!
//! A transaction that retries without having read any [`TVar`] could never be woken; it panics with a message saying so instead of sleeping forever.
//!
//! The closure may run several times and must not do anything the transaction cannot undo: no printing, no sending, no I/O. Put the effect after
//! the `atomically` call, using what it returned.
//!
//! # How it works, and what it costs
//!
//! Variables carry the version of the commit that wrote them; a transaction notes the clock when it starts and never reads anything newer (the scheme of
//! TL2). A commit locks only the variables it writes, checks its reads again and installs the writes: reads run in parallel, commits to different
//! variables run in parallel, and a commit never waits for a lock (it runs again instead), so commits cannot deadlock. That is simple and correct, and
//! fast enough for the control state of a program (counters, queues, admission, state machines); it is not a replacement for a lock-free data structure
//! on a hot path. A transaction that stops waiting (woken, finished or dropped) takes its waker back from every variable it read. A transaction that
//! keeps losing to others (a long read under a stream of writes) runs its next attempt alone with `std`, with no commit beside it. This does not bound a transaction
//! waiting in `retry` or a closure that does not finish; the run-alone path is not available without `std`.
//!
//! Do not start a transaction inside a transaction's closure: the inner one commits on its own, whatever becomes of the outer attempt.

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

mod chan;
mod containers;
mod helpers;
mod map;
mod run;
mod site;
mod sync;
mod tvar;
mod tx;

pub use chan::{TChan, TReceiver};
pub use containers::{TArray, TBQueue, TMVar, TMap, TQueue, TSet};
pub use helpers::{Counter, Gauge, RateWindow, Semaphore, StateMachine};
#[cfg(all(not(any(loom, shuttle)), feature = "std"))]
pub use run::atomically_timeout_blocking;
pub use run::{atomically, atomically_now, atomically_timeout, atomically_try};
#[cfg(any(loom, shuttle, feature = "std"))]
pub use run::{atomically_blocking, atomically_try_blocking};
pub use site::{Site, SiteStats};
pub use tvar::TVar;
pub use tx::{Abort, Stm, Tx, check};

/// The README's examples are compiled and run with the doc tests, so they cannot go stale.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
