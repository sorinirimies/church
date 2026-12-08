//! The bulkhead: the concurrency limit, the waiting line, refusal, timeout, cancellation, and use through the `Policy` trait.

use church_resilience::{Bulkhead, BulkheadConfig, Identity, Policy, PolicyExt, Rejected};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use tokio::sync::Notify;

type Op<'a, T> =
    &'a (dyn Fn() -> church_resilience::BoxFuture<'a, Result<T, Rejected<String>>> + Send + Sync);

fn cfg(c: usize, w: usize, wait: Option<Duration>) -> BulkheadConfig {
    BulkheadConfig {
        max_concurrent: c,
        max_waiting: w,
        max_wait: wait,
    }
}

#[tokio::test]
async fn at_most_the_limit_run_at_once_and_all_calls_finish() {
    let b = Bulkhead::new(cfg(3, 100, None));
    let (running, peak) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    let mut tasks = Vec::new();
    for _ in 0..30 {
        let (b, running, peak) = (b.clone(), Arc::clone(&running), Arc::clone(&peak));
        tasks.push(tokio::spawn(async move {
            let op = || -> church_resilience::BoxFuture<'_, Result<u32, Rejected<String>>> {
                let (running, peak) = (Arc::clone(&running), Arc::clone(&peak));
                Box::pin(async move {
                    let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    running.fetch_sub(1, Ordering::SeqCst);
                    Ok(1)
                })
            };
            Policy::execute(&b, &op).await
        }));
    }
    for t in tasks {
        assert_eq!(t.await.unwrap(), Ok(1));
    }
    assert!(
        peak.load(Ordering::SeqCst) <= 3,
        "peak {}",
        peak.load(Ordering::SeqCst)
    );
    let s = b.statistics();
    assert_eq!(
        (s.total, s.succeeded, s.failed, s.rejected, s.available),
        (30, 30, 0, 0, 3)
    );
}

#[tokio::test]
async fn when_the_slots_and_the_line_are_full_a_call_is_refused_at_once() {
    let b = Bulkhead::new(cfg(1, 1, None));
    let gate = Arc::new(Notify::new());
    let hold = |gate: Arc<Notify>| {
        let b = b.clone();
        tokio::spawn(async move {
            let op = || -> church_resilience::BoxFuture<'_, Result<(), Rejected<String>>> {
                let gate = Arc::clone(&gate);
                Box::pin(async move {
                    gate.notified().await;
                    Ok(())
                })
            };
            Policy::execute(&b, &op).await
        })
    };
    let running = hold(Arc::clone(&gate));
    tokio::time::sleep(Duration::from_millis(30)).await;
    let waiting = hold(Arc::clone(&gate));
    tokio::time::sleep(Duration::from_millis(30)).await;
    // one running, one waiting: the third finds no room
    let op = || -> church_resilience::BoxFuture<'_, Result<(), Rejected<String>>> {
        Box::pin(async { Ok(()) })
    };
    assert_eq!(Policy::execute(&b, &op).await, Err(Rejected::Full));
    assert_eq!(b.statistics().rejected, 1);
    gate.notify_waiters();
    tokio::time::sleep(Duration::from_millis(20)).await;
    gate.notify_waiters();
    assert_eq!(running.await.unwrap(), Ok(()));
    assert_eq!(waiting.await.unwrap(), Ok(()));
}

#[tokio::test]
async fn a_waiting_call_gives_up_after_the_wait_limit_and_frees_its_place_in_line() {
    let b = Bulkhead::new(cfg(1, 5, Some(Duration::from_millis(40))));
    let gate = Arc::new(Notify::new());
    let b2 = b.clone();
    let g2 = Arc::clone(&gate);
    let holder = tokio::spawn(async move {
        let op = || -> church_resilience::BoxFuture<'_, Result<(), Rejected<String>>> {
            let g = Arc::clone(&g2);
            Box::pin(async move {
                g.notified().await;
                Ok(())
            })
        };
        Policy::execute(&b2, &op).await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    let op = || -> church_resilience::BoxFuture<'_, Result<(), Rejected<String>>> {
        Box::pin(async { Ok(()) })
    };
    assert_eq!(Policy::execute(&b, &op).await, Err(Rejected::TimedOut));
    gate.notify_waiters();
    holder.await.unwrap().unwrap();
    // the place in line was given back: a later call is not refused for lack of room
    assert_eq!(Policy::execute(&b, &op).await, Ok(()));
    let s = b.statistics();
    assert_eq!((s.rejected, s.available), (1, 1));
}

#[tokio::test]
async fn a_call_dropped_while_running_gives_its_slot_back() {
    let b = Bulkhead::new(cfg(1, 0, None));
    let b2 = b.clone();
    let task = tokio::spawn(async move {
        let op = || -> church_resilience::BoxFuture<'_, Result<(), Rejected<String>>> {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(60)).await;
                Ok(())
            })
        };
        Policy::execute(&b2, &op).await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(b.statistics().available, 0);
    task.abort();
    let _ = task.await;
    assert_eq!(
        b.statistics().available,
        1,
        "the cancelled call freed its slot"
    );
}

#[tokio::test]
async fn an_operations_own_error_is_counted_as_a_failure_and_passed_through() {
    let b = Bulkhead::new(BulkheadConfig::default());
    let op = || -> church_resilience::BoxFuture<'_, Result<(), Rejected<String>>> {
        Box::pin(async { Err(Rejected::Failed("boom".to_string())) })
    };
    assert_eq!(
        Policy::execute(&b, &op).await,
        Err(Rejected::Failed("boom".into()))
    );
    let s = b.statistics();
    assert_eq!((s.failed, s.succeeded, s.available), (1, 0, 10));
}

#[tokio::test]
async fn policies_compose_with_then_and_identity_changes_nothing() {
    let outer = Bulkhead::new(cfg(2, 2, None));
    let inner = Bulkhead::new(cfg(1, 5, None));
    let both = outer.clone().then(inner.clone());
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    let op = move || -> church_resilience::BoxFuture<'_, Result<u32, Rejected<String>>> {
        let c = Arc::clone(&c);
        Box::pin(async move { Ok(c.fetch_add(1, Ordering::SeqCst)) })
    };
    let op_ref: Op<'_, u32> = &op;
    assert_eq!(Policy::execute(&both, op_ref).await, Ok(0));
    assert_eq!(Policy::execute(&both, op_ref).await, Ok(1));
    assert_eq!(
        (outer.statistics().total, inner.statistics().total),
        (2, 2),
        "the call went through both"
    );
    let plain = Identity.then(Identity);
    assert_eq!(Policy::execute(&plain, op_ref).await, Ok(2));
}
