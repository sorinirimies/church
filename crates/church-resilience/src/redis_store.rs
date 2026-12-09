//! A [`SharedStateStore`] on Redis, so the distributed rate limiter and circuit breaker of every instance of a service share one budget and one view of a
//! dependency. Ported from the Kotlin `RedisSharedStateStore`: the same key prefix by default, the same values and the same compare-and-set script, so a
//! Rust and a Kotlin service pointed at one Redis share their state.
//!
//! ```no_run
//! use church_resilience::{DistributedRateLimiter, RedisSharedStateStore};
//! use std::sync::Arc;
//! use std::time::Duration;
//!
//! # async fn demo() -> Result<(), redis::RedisError> {
//! let store = Arc::new(RedisSharedStateStore::connect("redis://127.0.0.1/").await?);
//! // 100 calls a second for the whole fleet
//! let limiter = DistributedRateLimiter::new(store, "search", 100, Duration::from_secs(1));
//! if limiter.try_acquire().await? { /* call */ }
//! # Ok(())
//! # }
//! ```

use crate::shared_state::SharedStateStore;
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, RedisError, Script};
use std::sync::Arc;
use std::time::Duration;

/// The key prefix the Kotlin kit uses by default.
const DEFAULT_PREFIX: &str = "arrow-resilience:";

/// Set `KEYS[1]` to `ARGV[3]` if it holds `ARGV[2]` (or is absent, when `ARGV[1]` is `0`), with a time to live of `ARGV[4]` milliseconds when that is not 0.
/// Redis runs a script as one step, which is what makes this a compare-and-set. The same script as the Kotlin store's.
const CAS_SCRIPT: &str = r"
local cur = redis.call('GET', KEYS[1])
local match
if ARGV[1] == '1' then match = (cur == ARGV[2]) else match = (cur == false) end
if not match then return 0 end
if tonumber(ARGV[4]) > 0 then
  redis.call('SET', KEYS[1], ARGV[3], 'PX', ARGV[4])
else
  redis.call('SET', KEYS[1], ARGV[3])
end
return 1
";

/// A [`SharedStateStore`] kept in Redis. Cheap to clone: clones share the connection, which reconnects by itself after a failure.
///
/// A failing Redis shows as an `Err` of each operation; what the distributed patterns do then is their own setting
/// ([`OnStoreError`](crate::OnStoreError): let calls through, or refuse them).
#[derive(Clone)]
pub struct RedisSharedStateStore {
    connection: ConnectionManager,
    prefix: Arc<str>,
    ttl_ms: u64,
    cas: Arc<Script>,
}

impl std::fmt::Debug for RedisSharedStateStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisSharedStateStore")
            .field("prefix", &self.prefix)
            .field("ttl_ms", &self.ttl_ms)
            .finish_non_exhaustive()
    }
}

impl RedisSharedStateStore {
    /// Connect to the server at `url` (`redis://host:port/db`, `rediss://` for TLS when the `redis` crate is built with it).
    ///
    /// # Errors
    ///
    /// The address is not valid, or the server cannot be reached.
    pub async fn connect(url: &str) -> Result<Self, RedisError> {
        let client = redis::Client::open(url)?;
        Ok(Self::new(ConnectionManager::new(client).await?))
    }

    /// A store on a connection you already have (shared with the rest of the program, or configured your own way).
    #[must_use]
    pub fn new(connection: ConnectionManager) -> Self {
        Self {
            connection,
            prefix: Arc::from(DEFAULT_PREFIX),
            ttl_ms: 0,
            cas: Arc::new(Script::new(CAS_SCRIPT)),
        }
    }

    /// Put `prefix` before every key instead of `arrow-resilience:` (keep the default to share state with a Kotlin service that uses its default).
    #[must_use]
    pub fn with_prefix(mut self, prefix: &str) -> Self {
        self.prefix = Arc::from(prefix);
        self
    }

    /// Let every value expire `ttl` after it was last written, so the state of a key nobody uses any more does not stay in Redis for ever. Make it
    /// well longer than the longest window or reset timeout: an expired key reads as "no state", which is a fresh window or a closed breaker. A `ttl`
    /// under a millisecond is none.
    #[must_use]
    pub fn with_ttl(mut self, ttl: Duration) -> Self {
        self.ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
        self
    }

    fn key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }
}

impl SharedStateStore for RedisSharedStateStore {
    type Error = RedisError;

    async fn get(&self, key: &str) -> Result<Option<String>, RedisError> {
        self.connection.clone().get(self.key(key)).await
    }

    async fn set(&self, key: &str, value: &str) -> Result<(), RedisError> {
        let mut connection = self.connection.clone();
        if self.ttl_ms > 0 {
            connection.pset_ex(self.key(key), value, self.ttl_ms).await
        } else {
            connection.set(self.key(key), value).await
        }
    }

    async fn compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        new: &str,
    ) -> Result<bool, RedisError> {
        let swapped: i64 = self
            .cas
            .key(self.key(key))
            .arg(if expected.is_some() { "1" } else { "0" })
            .arg(expected.unwrap_or(""))
            .arg(new)
            .arg(self.ttl_ms)
            .invoke_async(&mut self.connection.clone())
            .await?;
        Ok(swapped == 1)
    }

    async fn remove(&self, key: &str) -> Result<(), RedisError> {
        self.connection.clone().del(self.key(key)).await
    }
}
