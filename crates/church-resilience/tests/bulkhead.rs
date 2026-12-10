//! The bulkhead: the concurrency limit, the waiting line, refusal, timeout, cancellation, and use through the `Policy` trait.
#![cfg(feature = "tokio")]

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_no_waiting_allowed_callers_racing_for_the_last_slot_are_refused_not_queued() {
    // every caller arrives at once; one gets the slot and holds it. The others must be refused at once: a caller that slipped into the line
    // (seeing the slot still free while the winner was taking it) would hang here until the gate opens
    for _ in 0..50 {
        let b = Bulkhead::new(cfg(1, 0, None));
        let gate = Arc::new(Notify::new());
        let start = Arc::new(tokio::sync::Barrier::new(8));
        let calls: Vec<_> = (0..8)
            .map(|_| {
                let (b, gate, start) = (b.clone(), Arc::clone(&gate), Arc::clone(&start));
                tokio::spawn(async move {
                    start.wait().await;
                    b.execute(move || {
                        let gate = Arc::clone(&gate);
                        async move {
                            gate.notified().await;
                            Ok::<(), Rejected<String>>(())
                        }
                    })
                    .await
                })
            })
            .collect();
        // give them up to five seconds (a loaded machine is slow, not wrong); a queued caller never finishes before the gate opens
        let answered = || calls.iter().filter(|c| c.is_finished()).count();
        for _ in 0..1_000 {
            if answered() == 7 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            answered(),
            7,
            "all but the one holding the slot were answered"
        );
        assert_eq!(b.statistics().rejected, 7);
        gate.notify_waiters();
        let mut ran = 0;
        for c in calls {
            match c.await.unwrap() {
                Ok(()) => ran += 1,
                Err(r) => assert_eq!(r, Rejected::Full),
            }
        }
        assert_eq!(ran, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn under_heavy_contention_the_counts_add_up_and_the_limit_is_never_exceeded() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let bh = Bulkhead::new(BulkheadConfig {
        max_concurrent: 4,
        max_waiting: 1000,
        max_wait: None,
    });
    let (now, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let tasks: Vec<_> = (0..16)
        .map(|_| {
            let (bh, now, peak) = (bh.clone(), Arc::clone(&now), Arc::clone(&peak));
            tokio::spawn(async move {
                for n in 0..200u32 {
                    let _ = bh
                        .execute(|| async {
                            let c = now.fetch_add(1, Ordering::SeqCst) + 1;
                            peak.fetch_max(c, Ordering::SeqCst);
                            tokio::task::yield_now().await;
                            now.fetch_sub(1, Ordering::SeqCst);
                            if n % 5 == 0 {
                                Err(Rejected::Failed(()))
                            } else {
                                Ok(n)
                            }
                        })
                        .await;
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    assert!(
        peak.load(Ordering::SeqCst) <= 4,
        "never more than 4 at once"
    );
    let s = bh.statistics();
    assert_eq!(
        (s.total, s.succeeded + s.failed, s.rejected, s.available),
        (3200, 3200, 0, 4)
    );
    assert_eq!(s.failed, 640);
}
