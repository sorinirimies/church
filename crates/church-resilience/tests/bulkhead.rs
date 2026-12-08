//! The bulkhead: the concurrency limit, the waiting line, refusal, timeout, cancellation, and use through the `Policy` trait.

use church_resilience::{Bulkhead, BulkheadConfig, Identity, Policy, PolicyExt, Rejected};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use tokio::sync::Notify;

type Out<T> = Result<T, Rejected<String>>;

fn cfg(c: usize, w: usize, wait: Option<Duration>) -> BulkheadConfig {
    BulkheadConfig {
        max_concurrent: c,
        max_waiting: w,
        max_wait: wait,
    }
}

fn hold(b: &Bulkhead, gate: &Arc<Notify>) -> tokio::task::JoinHandle<Out<()>> {
    let (b, gate) = (b.clone(), Arc::clone(gate));
    tokio::spawn(async move {
        b.execute(move || {
            let gate = Arc::clone(&gate);
            async move {
                gate.notified().await;
                Ok(())
            }
        })
        .await
    })
}

#[tokio::test]
async fn at_most_the_limit_run_at_once_and_all_calls_finish() {
    let b = Bulkhead::new(cfg(3, 100, None));
    let (running, peak) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    let tasks: Vec<_> = (0..30)
        .map(|_| {
            let (b, running, peak) = (b.clone(), Arc::clone(&running), Arc::clone(&peak));
            tokio::spawn(async move {
                b.execute(move || {
                    let (running, peak) = (Arc::clone(&running), Arc::clone(&peak));
                    async move {
                        let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(now, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        running.fetch_sub(1, Ordering::SeqCst);
                        Ok::<u32, Rejected<String>>(1)
                    }
                })
                .await
            })
        })
        .collect();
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
    let running = hold(&b, &gate);
    tokio::time::sleep(Duration::from_millis(30)).await;
    let waiting = hold(&b, &gate);
    tokio::time::sleep(Duration::from_millis(30)).await;
    // one running, one waiting: the third finds no room
    let third: Out<()> = b.execute(|| async { Ok(()) }).await;
    assert_eq!(third, Err(Rejected::Full));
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
    let holder = hold(&b, &gate);
    tokio::time::sleep(Duration::from_millis(20)).await;
    let timed_out: Out<()> = b.execute(|| async { Ok(()) }).await;
    assert_eq!(timed_out, Err(Rejected::TimedOut));
    gate.notify_waiters();
    holder.await.unwrap().unwrap();
    // the place in line was given back: a later call is not refused for lack of room
    let later: Out<()> = b.execute(|| async { Ok(()) }).await;
    assert_eq!(later, Ok(()));
    let s = b.statistics();
    assert_eq!((s.rejected, s.available), (1, 1));
}

#[tokio::test]
async fn a_call_dropped_while_running_gives_its_slot_back() {
    let b = Bulkhead::new(cfg(1, 0, None));
    let b2 = b.clone();
    let task = tokio::spawn(async move {
        b2.execute(|| async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok::<(), Rejected<String>>(())
        })
        .await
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
    let r: Out<()> = b
        .execute(|| async { Err(Rejected::Failed("boom".to_string())) })
        .await;
    assert_eq!(r, Err(Rejected::Failed("boom".into())));
    let s = b.statistics();
    assert_eq!((s.failed, s.succeeded, s.available), (1, 0, 10));
}

#[tokio::test]
async fn policies_compose_with_then_and_identity_changes_nothing() {
    let outer = Bulkhead::new(cfg(2, 2, None));
    let inner = Bulkhead::new(cfg(1, 5, None));
    let both = outer.clone().then(inner.clone());
    let calls = Arc::new(AtomicU32::new(0));
    let run = |p: &dyn Fn() -> u32| p();
    let _ = run;
    for expected in 0..2 {
        let c = Arc::clone(&calls);
        let r: Out<u32> = both
            .execute(move || {
                let c = Arc::clone(&c);
                async move { Ok(c.fetch_add(1, Ordering::SeqCst)) }
            })
            .await;
        assert_eq!(r, Ok(expected));
    }
    assert_eq!(
        (outer.statistics().total, inner.statistics().total),
        (2, 2),
        "the call went through both"
    );
    let plain = Identity.then(Identity);
    let r: Out<u32> = plain.execute(|| async { Ok(9) }).await;
    assert_eq!(r, Ok(9));
}
