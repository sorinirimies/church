//! Composable schedules and the retry and repeat runners built on them.
//!
//! A [`Schedule`] says how long to wait between rounds and when to stop; the `retry` and `repeat` runners use one for an async operation. Because schedules combine
//! (`exponential(..).jittered(0.1).and(recurs(5))`), the many named variants of retrying (constant, Fibonacci, capped, jittered, conditional) are one idea.
//!
//! ```
//! # #[cfg(feature = "runners")]
//! # {
//! use church_schedule::{Schedule, retry};
//! use std::time::Duration;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! // up to 3 retries, waiting 1 ms, 2 ms, 4 ms, each spread by 10 %
//! let schedule = Schedule::exponential(Duration::from_millis(1), 2.0).jittered(0.1).take(3);
//! let mut calls = 0;
//! let result: Result<u32, String> = retry(&schedule, || {
//!     calls += 1;
//!     let n = calls;
//!     async move { if n < 3 { Err(format!("attempt {n} failed")) } else { Ok(n) } }
//! })
//! .await;
//! assert_eq!(result, Ok(3));
//! # }
//! # }
//! ```

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

mod deadlines;
#[cfg(feature = "runners")]
mod repeat;
#[cfg(feature = "runners")]
mod retry;
mod rng;
mod runner;
mod schedule;
#[cfg(feature = "stream")]
mod stream;

pub use deadlines::{Deadlines, TimerId};
#[cfg(feature = "runners")]
pub use repeat::{
    repeat, repeat_and_collect, repeat_or_else, repeat_until, repeat_while, repeat_with_timeout,
};
#[cfg(feature = "runners")]
pub use retry::{
    Attempt, Retrier, RetryOutcome, retry, retry_if, retry_or_else, retry_with_history,
    retry_with_history_and_clock,
};
pub use rng::Rng;
pub use runner::{
    ConditionNotMet, repeat_or_else_with_sleep, repeat_until_with_sleep, repeat_while_with_sleep,
    repeat_with_deadline, repeat_with_sleep, retry_if_with_sleep, retry_or_else_with_sleep,
    retry_with_sleep,
};
pub use schedule::{Schedule, Stepper};
#[cfg(feature = "stream")]
pub use stream::{retry_stream, retry_stream_with_sleep};

/// The README's examples are compiled and run with the doc tests, so they cannot go stale.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
