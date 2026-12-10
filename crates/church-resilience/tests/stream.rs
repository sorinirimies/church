//! `through_policy`: a whole stream under one policy.
#![cfg(all(feature = "tokio", feature = "stream"))]

use church_resilience::{
    Bulkhead, BulkheadConfig, CircuitBreaker, CircuitBreakerConfig, CircuitState, ManualClock,
    Rejected, through_policy,
};
use futures_util::StreamExt;
use futures_util::stream;
use std::sync::Arc;
use std::time::Duration;

fn breaker(threshold: u32) -> CircuitBreaker {
    CircuitBreaker::new(
        CircuitBreakerConfig {
            failure_threshold: threshold,
            ..CircuitBreakerConfig::default()
        },
        Arc::new(ManualClock::new()),
    )
}

#[tokio::test]
async fn a_healthy_stream_passes_every_item_through() {
    let b = breaker(3);
    let items: Vec<_> = through_policy(b.clone(), || stream::iter((1..=5).map(Ok::<_, String>)))
        .collect()
        .await;
    assert_eq!(items, (1..=5).map(Ok).collect::<Vec<_>>());
    assert_eq!(b.state(), CircuitState::Closed);
}

#[tokio::test]
async fn a_stream_error_is_the_last_item_counts_as_a_failure_and_opens_the_breaker() {
    let b = breaker(2);
    for _ in 0..2 {
        let items: Vec<_> = through_policy(b.clone(), || {
            stream::iter(vec![Ok(1), Err("boom".to_string())])
        })
        .collect()
        .await;
        assert_eq!(
            items,
            vec![Ok(1), Err(Rejected::Failed("boom".to_string()))]
        );
    }
    assert_eq!(b.state(), CircuitState::Open);
    let refused: Vec<Result<u8, Rejected<String>>> =
        through_policy(b.clone(), || stream::iter(vec![Ok(1)]))
            .collect()
            .await;
    assert_eq!(
        refused,
        vec![Err(Rejected::CircuitOpen)],
        "refused: the stream is never read"
    );
}

#[tokio::test]
async fn dropping_the_consumer_early_stops_the_upstream_and_is_not_a_failure() {
    let b = breaker(1);
    let mut s = Box::pin(through_policy(b.clone(), || {
        stream::iter((0..1_000_000).map(Ok::<_, String>))
    }));
    assert_eq!(s.next().await, Some(Ok(0)));
    assert_eq!(s.next().await, Some(Ok(1)));
    drop(s);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        b.state(),
        CircuitState::Closed,
        "walking away is not an error"
    );
}

#[tokio::test]
async fn a_bulkhead_slot_is_held_until_the_stream_ends() {
    let bh = Bulkhead::new(BulkheadConfig {
        max_concurrent: 1,
        max_waiting: 0,
        max_wait: None,
    });
    let mut first = Box::pin(through_policy(bh.clone(), || {
        stream::iter((0..10).map(Ok::<_, String>))
    }));
    assert_eq!(first.next().await, Some(Ok(0)));
    let second: Vec<Result<u8, Rejected<String>>> =
        through_policy(bh.clone(), || stream::iter(vec![Ok(9)]))
            .collect()
            .await;
    assert_eq!(
        second,
        vec![Err(Rejected::Full)],
        "the first stream still holds the only slot"
    );
    while first.next().await.is_some() {}
    let third: Vec<_> = through_policy(bh, || stream::iter(vec![Ok::<_, String>(7)]))
        .collect()
        .await;
    assert_eq!(
        third,
        vec![Ok(7)],
        "the slot is free again once the first ended"
    );
}
