//! The Rust half of the interop check against the Kotlin kit; see `scripts/interop_kotlin.nu`. Same commands and same words as the Kotlin command line in `interop/kotlin`:
//!
//! ```text
//! interop rl-acquire <key> <max> <times>      take <times> requests from a 60 s budget of <max>; prints true/false, comma separated
//! interop breaker-fail <key> <threshold> <n>  make <n> failing calls through a breaker (60 s reset); prints nothing
//! interop breaker-state <key>                 prints Closed, Open or HalfOpen
//! ```
//!
//! The Redis address is in `CHURCH_REDIS_URL`; the default key prefix is used, which is the Kotlin store's default too.

use church_resilience::{
    CircuitBreakerConfig, CircuitState, DistributedCircuitBreaker, DistributedRateLimiter, Policy,
    RedisSharedStateStore, Rejected,
};
use std::sync::Arc;
use std::time::Duration;

fn arg(args: &[String], i: usize) -> Result<&str, String> {
    args.get(i)
        .map(String::as_str)
        .ok_or_else(|| format!("missing argument {i}"))
}

async fn run(args: Vec<String>) -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("CHURCH_REDIS_URL")?;
    let store = Arc::new(RedisSharedStateStore::connect(&url).await?);
    match arg(&args, 1)? {
        "rl-acquire" => {
            let limiter = DistributedRateLimiter::new(
                store,
                arg(&args, 2)?,
                arg(&args, 3)?.parse()?,
                Duration::from_secs(60),
            );
            let mut got = Vec::new();
            for _ in 0..arg(&args, 4)?.parse::<u32>()? {
                got.push(limiter.try_acquire().await?.to_string());
            }
            println!("{}", got.join(","));
        }
        "breaker-fail" => {
            let config = CircuitBreakerConfig {
                failure_threshold: arg(&args, 3)?.parse()?,
                reset_timeout: Duration::from_secs(60),
                ..CircuitBreakerConfig::default()
            };
            let breaker = DistributedCircuitBreaker::new(store, arg(&args, 2)?, config);
            for _ in 0..arg(&args, 4)?.parse::<u32>()? {
                let _ = breaker
                    .execute(|| async { Err::<(), _>(Rejected::Failed("boom")) })
                    .await;
            }
        }
        "breaker-state" => {
            let config = CircuitBreakerConfig {
                reset_timeout: Duration::from_secs(60),
                ..CircuitBreakerConfig::default()
            };
            let breaker = DistributedCircuitBreaker::new(store, arg(&args, 2)?, config);
            let word = match breaker.current_state().await? {
                CircuitState::Closed => "Closed",
                CircuitState::Open => "Open",
                CircuitState::HalfOpen => "HalfOpen",
            };
            println!("{word}");
        }
        other => return Err(format!("unknown command: {other}").into()),
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    if let Err(e) = run(std::env::args().collect()).await {
        eprintln!("interop: {e}");
        std::process::exit(1);
    }
}
