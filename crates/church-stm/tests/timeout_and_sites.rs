//! A transaction that waits for a while and then gives up, and named sites that count what happened to their transactions.
#![cfg(feature = "std")]

use church_stm::{
    Site, SiteStats, TQueue, TVar, atomically, atomically_blocking, atomically_timeout,
    atomically_timeout_blocking,
};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[tokio::test(start_paused = true)]
async fn a_transaction_that_waits_gives_up_when_the_timer_says_and_keeps_nothing() {
    let (ready, log) = (TVar::new(false), TVar::new(Vec::<u32>::new()));
    let t0 = tokio::time::Instant::now();
    let got = atomically_timeout(tokio::time::sleep(ms(500)), |tx| {
        tx.modify(&log, |mut l| {
            l.push(1);
            l
        })?;
        if !tx.read(&ready)? {
            return tx.retry();
        }
        Ok(())
    })
    .await;
    assert_eq!(got, None);
    assert_eq!(
        t0.elapsed(),
        ms(500),
        "at the moment the timer finished, not before and not after"
    );
    assert!(
        log.read_atomic().is_empty(),
        "what a waiting transaction wrote is not kept"
    );
}

#[tokio::test(start_paused = true)]
async fn a_transaction_woken_in_time_finishes_with_its_result() {
    let queue = Arc::new(TQueue::<u32>::new());
    let q = Arc::clone(&queue);
    tokio::spawn(async move {
        tokio::time::sleep(ms(200)).await;
        atomically(|tx| q.push(tx, 7)).await;
    });
    let t0 = tokio::time::Instant::now();
    let got = atomically_timeout(tokio::time::sleep(ms(500)), |tx| queue.pop(tx)).await;
    assert_eq!(got, Some(7));
    assert_eq!(
        t0.elapsed(),
        ms(200),
        "woken by the push, and the timer is dropped unfinished"
    );
}

#[tokio::test(start_paused = true)]
async fn a_transaction_that_can_finish_at_once_does_even_if_the_timer_is_already_over() {
    let v = TVar::new(5);
    let got = atomically_timeout(std::future::ready(()), |tx| tx.read(&v)).await;
    assert_eq!(
        got,
        Some(5),
        "tried first: a timer that is up does not take a result away"
    );
    // and a transaction that must wait is given up on at the first poll
    let never = TVar::new(false);
    let none = atomically_timeout(std::future::ready(()), |tx| {
        if !tx.read(&never)? {
            return tx.retry();
        }
        Ok(())
    })
    .await;
    assert_eq!(none, None);
}

#[tokio::test(start_paused = true)]
async fn after_a_timeout_nothing_is_left_watching_the_variable() {
    let (gate, hits) = (TVar::new(false), TVar::new(0u32));
    let _ = atomically_timeout(tokio::time::sleep(ms(10)), |tx| {
        tx.modify(&hits, |n| n + 1)?;
        if !tx.read(&gate)? {
            return tx.retry();
        }
        Ok(())
    })
    .await;
    // a write to the variable it waited on wakes no one and does not run the abandoned transaction again
    atomically(|tx| {
        tx.write(&gate, true);
        Ok(())
    })
    .await;
    tokio::task::yield_now().await;
    assert_eq!(
        hits.read_atomic(),
        0,
        "the abandoned transaction never committed"
    );
}

#[test]
fn the_blocking_form_waits_at_most_the_time_given_and_is_woken_early_by_a_writer() {
    let ready = TVar::new(false);
    let t0 = Instant::now();
    let got = atomically_timeout_blocking(ms(60), |tx| {
        if !tx.read(&ready)? {
            return tx.retry();
        }
        Ok(1)
    });
    let waited = t0.elapsed();
    assert_eq!(got, None);
    assert!(waited >= ms(60) && waited < ms(2_000), "{waited:?}");
    // woken by another thread well before the limit
    let r = ready.clone();
    let writer = std::thread::spawn(move || {
        std::thread::sleep(ms(30));
        atomically_blocking(|tx| {
            tx.write(&r, true);
            Ok(())
        });
    });
    let t1 = Instant::now();
    let got = atomically_timeout_blocking(Duration::from_secs(20), |tx| {
        if !tx.read(&ready)? {
            return tx.retry();
        }
        Ok(2)
    });
    assert_eq!(got, Some(2));
    assert!(t1.elapsed() < Duration::from_secs(10), "{:?}", t1.elapsed());
    writer.join().expect("joined");
    // a transaction that needs no waiting finishes at once, whatever the limit
    assert_eq!(
        atomically_timeout_blocking(Duration::ZERO, |tx| tx.read(&ready)),
        Some(true)
    );
}

#[test]
fn a_site_counts_attempts_and_commits_and_clones_share_the_counts() {
    let (counter, site) = (TVar::new(0), Site::new("increment"));
    assert_eq!(
        (site.name(), site.stats()),
        ("increment", SiteStats::default())
    );
    for _ in 0..5 {
        site.atomically_blocking(|tx| tx.modify(&counter, |n| n + 1));
    }
    let clone = site.clone();
    clone.atomically_blocking(|tx| tx.modify(&counter, |n| n + 1));
    assert_eq!(
        site.stats(),
        SiteStats {
            attempts: 6,
            commits: 6,
            conflicts: 0,
            waits: 0,
            alone: 0
        }
    );
    assert!(format!("{site:?}").contains("increment"));
}

#[tokio::test]
async fn a_site_counts_a_wait_a_failed_try_and_a_conflict_apart() {
    let (gate, site) = (TVar::new(false), Site::new("wait"));
    let g = gate.clone();
    let waiting = {
        let site = site.clone();
        tokio::spawn(async move {
            site.atomically(|tx| {
                if !tx.read(&g)? {
                    return tx.retry();
                }
                Ok(())
            })
            .await;
        })
    };
    while site.stats().waits == 0 {
        tokio::task::yield_now().await;
    }
    atomically(|tx| {
        tx.write(&gate, true);
        Ok(())
    })
    .await;
    waiting.await.expect("joined");
    let s = site.stats();
    assert_eq!((s.waits, s.commits), (1, 1));
    assert_eq!(s.attempts, 2, "once to find it must wait, once when woken");
    // a transaction that gives an error back counts as finished and keeps nothing
    let balance = TVar::new(10);
    let pay = Site::new("pay");
    let r: Result<(), &str> = pay
        .atomically_try(|tx| {
            let b = tx.read(&balance)?;
            tx.write(&balance, b - 20);
            Ok(if b < 20 { Err("overdrawn") } else { Ok(()) })
        })
        .await;
    assert_eq!(r, Err("overdrawn"));
    assert_eq!(balance.read_atomic(), 10);
    assert_eq!((pay.stats().commits, pay.stats().attempts), (1, 1));
}

#[test]
fn under_contention_a_site_sees_conflicts_and_the_counts_add_up() {
    let (hot, site) = (TVar::new(0u64), Site::new("hot"));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let (hot, site) = (hot.clone(), site.clone());
            std::thread::spawn(move || {
                for _ in 0..2_000 {
                    site.atomically_blocking(|tx| tx.modify(&hot, |n| n + 1));
                }
            })
        })
        .collect();
    for t in threads {
        t.join().expect("joined");
    }
    let s = site.stats();
    assert_eq!(hot.read_atomic(), 16_000, "no increment was lost");
    assert_eq!(s.commits, 16_000);
    assert_eq!(
        s.attempts,
        s.commits + s.conflicts + s.waits,
        "every attempt was a commit, a conflict or a wait"
    );
    assert!(
        s.conflicts > 0,
        "eight threads on one variable lose to each other: {s:?}"
    );
}
