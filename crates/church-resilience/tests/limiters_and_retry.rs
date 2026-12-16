//! Rate limiter, adaptive limiter, retry and its budget, on a hand-moved clock and paused tokio time.
#![cfg(feature = "tokio")]

use church_resilience::{
    AdaptiveLimiter, AdaptiveLimiterConfig, ManualClock, Policy, PolicyExt, RateLimiter,
    RateLimiterConfig, Rejected, Retry, RetryBudget, RetryBudgetConfig, RetryConfig,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use tokio::sync::Notify;

type Out<T> = Result<T, Rejected<String>>;

#[tokio::test(start_paused = true)]
async fn retry_hook_reports_admitted_waits_but_not_initial_or_terminal_calls() {
    use std::sync::Mutex;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let delay = Duration::from_millis(7);
    let retry =
        Retry::with_schedule(church_schedule::Schedule::constant(delay).take(2)).on_retry({
            let seen = seen.clone();
            move |number, delay| seen.lock().unwrap().push((number, delay))
        });
    let attempts = AtomicU32::new(0);
    let result: Out<()> = retry
        .execute(|| async {
            attempts.fetch_add(1, Ordering::Relaxed);
            Err(Rejected::Failed("try again".into()))
        })
        .await;
    assert_eq!(result, Err(Rejected::Failed("try again".into())));
    assert_eq!(attempts.load(Ordering::Relaxed), 3);
    assert_eq!(*seen.lock().unwrap(), [(1, delay), (2, delay)]);
    let result: Out<()> = retry
        .execute_if(
            |_| false,
            || async { Err(Rejected::Failed("permanent".into())) },
        )
        .await;
    assert!(result.is_err());
    assert_eq!(seen.lock().unwrap().len(), 2);
}

// ── rate limiter ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_burst_passes_then_calls_are_refused_and_tokens_refill_with_time() {
    let clock = ManualClock::new();
    let rl = RateLimiter::refusing(
        RateLimiterConfig {
            per_second: 2.0,
            burst: 3,
        },
        Arc::new(clock.clone()),
    );
    let go = || async {
        rl.execute(|| async { Ok::<u32, Rejected<String>>(1) })
            .await
    };
    for _ in 0..3 {
        assert_eq!(go().await, Ok(1));
    }
    assert_eq!(go().await, Err(Rejected::RateLimited));
    clock.advance_ms(500); // one token at 2 per second
    assert_eq!(go().await, Ok(1));
    assert_eq!(go().await, Err(Rejected::RateLimited));
    clock.advance_ms(60_000);
    for _ in 0..3 {
        assert!(rl.try_acquire(), "the bucket refills only up to the burst");
    }
    assert!(!rl.try_acquire());
    let s = rl.statistics();
    assert_eq!(
        (s.accepted, s.rejected, s.total),
        (7, 3, 10),
        "3 + 1 + 3 passed; 1 + 1 + 1 refused"
    );
}

#[test]
fn a_tiny_rate_refuses_without_calculating_an_unrepresentable_wait() {
    let limiter = RateLimiter::refusing(
        RateLimiterConfig {
            per_second: f64::MIN_POSITIVE,
            burst: 1,
        },
        Arc::new(ManualClock::new()),
    );
    assert!(limiter.try_acquire());
    assert!(!limiter.try_acquire());
    assert_eq!(limiter.statistics().rejected, 1);
}

#[test]
fn a_tiny_rate_saturates_the_requested_wait() {
    use church_resilience::{BoxFuture, Timer};
    use std::future::Future;
    use std::task::{Context, Waker};

    struct ExpectLongWait;
    impl Timer for ExpectLongWait {
        fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
            assert_eq!(duration, Duration::from_millis(u64::MAX));
            Box::pin(std::future::pending())
        }

        fn now(&self) -> Duration {
            Duration::ZERO
        }
    }

    let limiter = RateLimiter::waiting(
        RateLimiterConfig {
            per_second: f64::MIN_POSITIVE,
            burst: 1,
        },
        Arc::new(ManualClock::new()),
    )
    .with_timer(ExpectLongWait);
    assert!(limiter.try_acquire());
    let mut call = std::pin::pin!(limiter.execute(|| async { Ok::<_, Rejected<()>>(()) }));
    assert!(
        call.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
}

#[tokio::test(start_paused = true)]
async fn a_waiting_limiter_makes_the_call_wait_for_a_token() {
    // the clock follows tokio's paused time so the wait and the refill agree
    let rl = RateLimiter::waiting(
        RateLimiterConfig {
            per_second: 10.0,
            burst: 1,
        },
        church_resilience::tokio_clock(),
    );
    let start = tokio::time::Instant::now();
    for _ in 0..4 {
        let r: Out<u32> = rl.execute(|| async { Ok(1) }).await;
        assert_eq!(r, Ok(1));
    }
    let took = start.elapsed();
    assert!(
        took >= Duration::from_millis(290) && took <= Duration::from_millis(400),
        "3 waits of 100 ms: {took:?}"
    );
}

// ── adaptive limiter ──────────────────────────────────────────────────────────

fn adaptive(
    initial: u32,
    min: u32,
    max: u32,
    latency: Option<Duration>,
) -> (AdaptiveLimiter, ManualClock) {
    let clock = ManualClock::new();
    let l = AdaptiveLimiter::new(
        AdaptiveLimiterConfig {
            initial_limit: initial,
            min_limit: min,
            max_limit: max,
            increase_step: 1,
            decrease_factor: 0.5,
            latency_threshold: latency,
        },
        Arc::new(clock.clone()),
    );
    (l, clock)
}

#[tokio::test]
async fn the_limit_grows_on_success_and_is_cut_on_failure_within_its_bounds() {
    let (l, _) = adaptive(10, 2, 12, None);
    for _ in 0..5 {
        let r: Out<u32> = l.execute(|| async { Ok(1) }).await;
        r.unwrap();
    }
    assert_eq!(l.statistics().limit, 12, "capped at max");
    let _: Out<u32> = l
        .execute(|| async { Err(Rejected::Failed("x".to_string())) })
        .await;
    assert_eq!(l.statistics().limit, 6);
    for _ in 0..5 {
        let _: Out<u32> = l
            .execute(|| async { Err(Rejected::Failed("x".to_string())) })
            .await;
    }
    let s = l.statistics();
    assert_eq!((s.limit, s.overloads), (2, 6), "never below min");
}

#[tokio::test]
async fn a_refusal_from_another_policy_is_not_an_overload() {
    let (l, _) = adaptive(10, 1, 20, None);
    let _: Out<u32> = l.execute(|| async { Err(Rejected::Full) }).await;
    assert_eq!(l.statistics().overloads, 0);
}

#[tokio::test]
async fn a_refusal_from_an_inner_policy_neither_cuts_nor_raises_the_limit() {
    // behind an open breaker every call is refused at once; that is no sign the dependency has room for more
    let (l, _) = adaptive(10, 1, 20, None);
    for refusal in [Rejected::Full, Rejected::RateLimited, Rejected::CircuitOpen] {
        for _ in 0..5 {
            let r: Out<u32> = l
                .execute(|| {
                    let refusal = refusal.clone();
                    async move { Err(refusal) }
                })
                .await;
            assert!(r.is_err());
        }
    }
    let s = l.statistics();
    assert_eq!((s.limit, s.overloads, s.in_flight), (10, 0, 0));
    assert_eq!(s.total, 15, "they were admitted, and gave their slots back");
}

#[tokio::test]
async fn a_slow_success_counts_as_an_overload_when_a_latency_threshold_is_set() {
    let (l, clock) = adaptive(10, 1, 20, Some(Duration::from_millis(100)));
    let c = clock.clone();
    let r: Out<u32> = l
        .execute(move || {
            let c = c.clone();
            async move {
                c.advance_ms(250);
                Ok(1)
            }
        })
        .await;
    r.unwrap();
    assert_eq!((l.statistics().limit, l.statistics().overloads), (5, 1));
}

#[tokio::test]
async fn calls_over_the_limit_wait_for_a_slot_and_a_cancelled_one_gives_it_back() {
    let (l, _) = adaptive(1, 1, 1, None);
    let gate = Arc::new(Notify::new());
    let (l2, g2) = (l.clone(), Arc::clone(&gate));
    let holder = tokio::spawn(async move {
        l2.execute(move || {
            let g = Arc::clone(&g2);
            async move {
                g.notified().await;
                Ok::<u32, Rejected<String>>(1)
            }
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let l3 = l.clone();
    let waiter = tokio::spawn(async move {
        l3.execute(|| async { Ok::<u32, Rejected<String>>(2) })
            .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!waiter.is_finished(), "the limit is 1 and it is taken");
    gate.notify_waiters();
    assert_eq!(holder.await.unwrap(), Ok(1));
    assert_eq!(
        waiter.await.unwrap(),
        Ok(2),
        "woken by the release, not polling"
    );
    // a cancelled running call frees its slot
    let l4 = l.clone();
    let task = tokio::spawn(async move {
        l4.execute(|| async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok::<u32, Rejected<String>>(1)
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(l.statistics().in_flight, 1);
    task.abort();
    let _ = task.await;
    assert_eq!(l.statistics().in_flight, 0);
}

// ── retry and its budget ──────────────────────────────────────────────────────

fn quick(retries: u32) -> RetryConfig {
    RetryConfig {
        retries,
        base: Duration::from_millis(1),
        factor: 2.0,
        max_delay: Duration::from_millis(10),
        jitter: 0.0,
    }
}

/// An operation that fails `fail_times` times and then succeeds with the number of calls made so far.
fn flaky(
    fail_times: u32,
    calls: &Arc<AtomicU32>,
) -> impl Fn() -> std::future::Ready<Out<u32>> + Send + Sync + use<> {
    let calls = Arc::clone(calls);
    move || {
        let n = calls.fetch_add(1, Ordering::SeqCst);
        std::future::ready(if n < fail_times {
            Err(Rejected::Failed(format!("attempt {n}")))
        } else {
            Ok(n)
        })
    }
}

#[tokio::test]
async fn a_failing_call_is_retried_until_it_succeeds_or_the_retries_run_out() {
    let retry = Retry::new(quick(3));
    let calls = Arc::new(AtomicU32::new(0));
    assert_eq!(retry.execute(flaky(2, &calls)).await, Ok(2));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let calls = Arc::new(AtomicU32::new(0));
    assert_eq!(
        retry.execute(flaky(100, &calls)).await,
        Err(Rejected::Failed("attempt 3".into())),
        "the last error is returned"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        4,
        "one attempt and three retries"
    );
}

#[tokio::test]
async fn a_refusal_from_another_policy_is_not_retried() {
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    let r: Out<u32> = Retry::new(quick(5))
        .execute(move || {
            c.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err(Rejected::CircuitOpen))
        })
        .await;
    assert_eq!(r, Err(Rejected::CircuitOpen));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn the_budget_pays_for_retries_earns_from_successes_and_stops_retrying_when_empty() {
    let budget = RetryBudget::new(RetryBudgetConfig {
        max_tokens: 2.0,
        token_ratio: 0.5,
    });
    let retry = Retry::new(quick(10)).with_budget(budget.clone());
    let calls = Arc::new(AtomicU32::new(0));
    // two retries are paid for; the third is refused and the call fails with its last error
    assert_eq!(
        retry.execute(flaky(100, &calls)).await,
        Err(Rejected::Failed("attempt 2".into()))
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "one attempt and two paid retries"
    );
    assert!(budget.available() < 1.0);
    // successes earn tokens back, 0.5 each, up to the maximum
    for _ in 0..10 {
        let r: Out<u32> = retry.execute(|| async { Ok(1) }).await;
        r.unwrap();
    }
    assert!((budget.available() - 2.0).abs() < 1e-9);
}

#[tokio::test]
async fn retry_wraps_a_limiter_so_each_retry_goes_through_it_again() {
    let (l, _) = adaptive(5, 1, 5, None);
    let calls = Arc::new(AtomicU32::new(0));
    let composed = Retry::new(quick(3)).then(l.clone());
    assert_eq!(composed.execute(flaky(2, &calls)).await, Ok(2));
    assert_eq!(
        l.statistics().total,
        3,
        "every attempt was admitted by the limiter"
    );
}

#[tokio::test(start_paused = true)]
async fn any_schedule_can_drive_a_retry_and_a_waiting_budget_ends_it() {
    use church_schedule::Schedule;
    // Fibonacci delays, 10 ms base: 10, 10, 20, 30...; a budget of 45 ms of waiting allows the first three
    let schedule = Schedule::fibonacci(Duration::from_millis(10)).within(Duration::from_millis(45));
    let calls = Arc::new(AtomicU32::new(0));
    let start = tokio::time::Instant::now();
    let r = Retry::with_schedule(schedule)
        .execute(flaky(100, &calls))
        .await;
    assert_eq!(r, Err(Rejected::Failed("attempt 3".into())));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        4,
        "three retries fit the budget"
    );
    assert_eq!(start.elapsed(), Duration::from_millis(40), "10 + 10 + 20");
}

#[tokio::test(start_paused = true)]
async fn a_config_describes_a_capped_exponential_schedule_and_jitter_stays_in_its_band() {
    let cfg = RetryConfig {
        retries: 4,
        base: Duration::from_millis(100),
        factor: 2.0,
        max_delay: Duration::from_millis(250),
        jitter: 0.1,
    };
    let mut step = cfg.schedule().start();
    let delays: Vec<_> = (0..5).map(|_| step(&())).collect();
    for (d, nominal) in delays.iter().zip([100u64, 200, 250, 250]) {
        let d = d.expect("a retry").as_millis() as u64;
        assert!(
            d >= nominal * 9 / 10 && d <= nominal * 11 / 10,
            "{d} ms is within 10 % of {nominal}"
        );
    }
    assert_eq!(delays[4], None, "four retries");
}

#[tokio::test(start_paused = true)]
async fn a_call_that_waits_for_its_token_is_one_request_and_never_a_refusal() {
    let rl = RateLimiter::waiting(
        RateLimiterConfig {
            per_second: 10.0,
            burst: 1,
        },
        church_resilience::tokio_clock(),
    );
    for _ in 0..4 {
        let r: Out<u32> = rl.execute(|| async { Ok(1) }).await;
        assert_eq!(r, Ok(1));
    }
    // three of the four waited (and asked again after the wait): still four requests, four accepted, none refused
    let s = rl.statistics();
    assert_eq!((s.total, s.accepted, s.rejected), (4, 4, 0));
}

#[tokio::test(start_paused = true)]
async fn the_tokio_clock_moves_with_tokios_time_and_not_with_the_wall() {
    use church_resilience::{Clock, TokioClock, tokio_clock};
    let (clock, shared) = (TokioClock::default(), tokio_clock());
    assert_eq!((clock.now_ms(), shared.now_ms()), (0, 0));
    tokio::time::advance(Duration::from_millis(1_500)).await;
    assert_eq!((clock.now_ms(), shared.now_ms()), (1_500, 1_500));
    // a copy reads the same clock, and one made later starts at zero
    let copy = clock;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!((copy.now_ms(), TokioClock::new().now_ms()), (2_000, 0));
}

#[tokio::test(start_paused = true)]
async fn an_answer_that_is_not_good_enough_is_tried_again_and_the_last_one_is_given_when_retries_run_out()
 {
    let delay = Duration::from_millis(10);
    let retry = Retry::with_schedule(church_schedule::Schedule::constant(delay).take(3));
    let calls = AtomicU32::new(0);
    let poll = || async { Ok::<_, Rejected<String>>(calls.fetch_add(1, Ordering::SeqCst) + 1) };
    // ready on the third call: two retries, two waits
    let began = tokio::time::Instant::now();
    assert_eq!(retry.execute_until(|n| *n >= 3, poll).await, Ok(3));
    assert_eq!(
        (calls.load(Ordering::SeqCst), began.elapsed()),
        (3, delay * 2)
    );
    // good at once: one call, no wait
    calls.store(0, Ordering::SeqCst);
    assert_eq!(retry.execute_until(|_| true, poll).await, Ok(1));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    // never good: the first call and three retries, and the caller gets what the last one said
    calls.store(0, Ordering::SeqCst);
    assert_eq!(retry.execute_until(|_| false, poll).await, Ok(4));
    // failures between the answers are retried as ever, and a refusal from further in is not
    calls.store(0, Ordering::SeqCst);
    let flaky = || async {
        match calls.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(0),
            1 => Err(Rejected::Failed("down".to_string())),
            n => Ok(n),
        }
    };
    assert_eq!(retry.execute_until(|n| *n > 0, flaky).await, Ok(2));
    let refused: Out<u32> = retry
        .execute_until(|_| false, || async { Err(Rejected::Full) })
        .await;
    assert_eq!(refused, Err(Rejected::Full));

    // an answer that is not good enough earns the budget nothing and its retry is paid from it: with one token there is one retry
    let budget = RetryBudget::new(RetryBudgetConfig {
        max_tokens: 1.0,
        token_ratio: 1.0,
    });
    let retry = retry.with_budget(budget.clone());
    calls.store(0, Ordering::SeqCst);
    assert_eq!(retry.execute_until(|_| false, poll).await, Ok(2));
    assert!(budget.available() < 1.0);
    // and one that is good earns it back
    assert_eq!(retry.execute_until(|_| true, poll).await, Ok(3));
    assert!(budget.available() >= 1.0);
}
