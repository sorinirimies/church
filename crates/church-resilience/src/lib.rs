//! Composable resilience for async Rust, built on software transactional memory ([`church_stm`]): where several counters must change together, or a caller must wait
//! for room without polling, that is what the STM is for.
//!
//! The patterns are ported from [arrow-resilience-kit](https://github.com/sorinirimies/arrow-resilience-kit). Each implements [`Policy`], so they compose:
//! `retry.then(breaker).then(rate_limiter).then(bulkhead)`.

mod bulkhead;
mod clock;
mod policy;

pub use bulkhead::{Bulkhead, BulkheadConfig, BulkheadStatistics};
pub use clock::{Clock, ManualClock, SharedClock, SystemClock, system_clock};
pub use policy::{BoxFuture, Identity, Operation, Policy, PolicyExt, Rejected, Then};
