//! Bounded in-memory transport refuses excess frames without discarding queued frames.
use church_actor::{BoundedMemoryError, MemoryNetwork, NodeId, Transport};

#[tokio::test]
async fn bounded_inbox_refuses_full_and_recovers_after_receive() {
    let net = MemoryNetwork::bounded(2);
    let a = NodeId::new("a");
    let b = NodeId::new("b");
    let tx = net.endpoint(&a);
    let rx = net.endpoint(&b);
    tx.send(&b, vec![1]).await.expect("first");
    tx.send(&b, vec![2]).await.expect("second");
    assert_eq!(tx.send(&b, vec![3]).await, Err(BoundedMemoryError::Full));
    assert_eq!(
        net.try_inject(&a, &b, vec![4]),
        Err(BoundedMemoryError::Full)
    );
    assert_eq!(net.delivered(), 2);
    assert_eq!(
        rx.receive().await.expect("receive"),
        Some((a.clone(), vec![1]))
    );
    tx.send(&b, vec![5]).await.expect("space returned");
    assert_eq!(
        rx.receive().await.expect("receive"),
        Some((a.clone(), vec![2]))
    );
    assert_eq!(rx.receive().await.expect("receive"), Some((a, vec![5])));
}

#[tokio::test]
async fn bounded_duplicate_reports_full_after_enqueuing_first_copy() {
    let net = MemoryNetwork::bounded(1);
    let a = NodeId::new("a");
    let b = NodeId::new("b");
    let tx = net.endpoint(&a);
    let rx = net.endpoint(&b);
    net.duplicate_next(1);
    assert_eq!(tx.send(&b, vec![7]).await, Err(BoundedMemoryError::Full));
    assert_eq!(net.delivered(), 1);
    assert_eq!(rx.receive().await.expect("receive"), Some((a, vec![7])));
}
