//! Seeded delivery simulation drives a circuit breaker on the same virtual timeline.
use church_actor::delivery::CoreConfig;
use church_clock::ManualClock;
use church_resilience::{CircuitBreaker, CircuitBreakerConfig, CircuitState, Policy, Rejected};
use church_schedule::Schedule;
use church_sim::Sim;
use std::sync::Arc;
use std::time::Duration;

async fn scenario(seed: u64) -> (u64, u64, usize, (u64, u64, u64)) {
    let mut sim = Sim::new(seed);
    sim.node_config(|| CoreConfig {
        resend: Schedule::constant(Duration::from_millis(10)).take(20),
        ..CoreConfig::default()
    });
    sim.add_node("a");
    sim.add_node("b").expose("sink");
    sim.link_all().duplicate_percent(30).delay_ms(1, 4);
    let clock = Arc::new(ManualClock::new());
    let breaker = CircuitBreaker::new(
        CircuitBreakerConfig {
            failure_threshold: 1,
            reset_timeout: Duration::from_millis(50),
            half_open_success_threshold: 1,
            half_open_max_calls: 1,
        },
        clock.clone(),
    );
    sim.partition("a", "b");
    sim.send("a", "b", "sink", vec![1]);
    sim.run_until(30);
    assert!(sim.received("b").is_empty());
    clock.set_ms(sim.now());
    let failed: Result<(), Rejected<&str>> = breaker
        .execute(|| async { Err(Rejected::Failed("partition")) })
        .await;
    assert!(failed.is_err());
    assert_eq!(breaker.state(), CircuitState::Open);
    sim.heal();
    assert!(sim.run_until_idle(1_000));
    let delivered_at = sim.now();
    clock.set_ms(delivered_at);
    let before: Result<(), Rejected<&str>> = breaker.execute(|| async { Ok(()) }).await;
    assert!(matches!(before, Err(Rejected::CircuitOpen)));
    sim.run_until(80);
    clock.set_ms(sim.now());
    let recovered: Result<(), Rejected<&str>> = breaker.execute(|| async { Ok(()) }).await;
    assert_eq!(recovered, Ok(()));
    assert_eq!(breaker.state(), CircuitState::Closed);
    assert_eq!(sim.acked("a"), 1);
    assert_eq!(sim.received("b").len(), 1);
    (
        delivered_at,
        sim.now(),
        sim.received("b").len(),
        sim.wire_counts(),
    )
}

#[tokio::test]
async fn seeded_partition_and_breaker_recovery_are_reproducible() {
    assert_eq!(scenario(42).await, scenario(42).await);
}
