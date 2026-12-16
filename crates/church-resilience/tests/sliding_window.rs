//! The sliding-window breaker and breaker listeners, on a hand-moved clock.
#![cfg(feature = "tokio")]

use church_resilience::{
    CircuitBreaker, CircuitBreakerConfig, CircuitState, ManualClock, Policy, PolicyExt, Rejected,
    SlidingWindowCircuitBreaker, SlidingWindowConfig,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type R = Result<u32, Rejected<String>>;

fn window(
    size: usize,
    min: usize,
    rate: f64,
    successes: u32,
    trials: u32,
) -> (SlidingWindowCircuitBreaker, ManualClock) {
    let clock = ManualClock::new();
    let b = SlidingWindowCircuitBreaker::new(
        SlidingWindowConfig {
            window_size: size,
            minimum_calls: min,
            failure_rate_threshold: rate,
            reset_timeout: Duration::from_secs(10),
            half_open_success_threshold: successes,
            half_open_max_calls: trials,
        },
        Arc::new(clock.clone()),
    );
    (b, clock)
}

async fn ok(b: &SlidingWindowCircuitBreaker) -> R {
    b.execute(|| async { Ok(1) }).await
}
async fn fail(b: &SlidingWindowCircuitBreaker) -> R {
    b.execute(|| async { Err(Rejected::Failed("down".to_string())) })
        .await
}

#[tokio::test]
async fn a_steady_one_in_three_failure_rate_trips_it_where_failures_in_a_row_never_would() {
    // the consecutive-failure breaker, threshold 5: one failure in three never strings five together
    let clock = ManualClock::new();
    let consecutive = CircuitBreaker::new(CircuitBreakerConfig::default(), Arc::new(clock.clone()));
    let (sliding, _) = window(12, 6, 0.3, 2, 3);
    for i in 0..60 {
        let failing = i % 3 == 2;
        let _: R = consecutive
            .execute(|| async move {
                if failing {
                    Err(Rejected::Failed("x".to_string()))
                } else {
                    Ok(1)
                }
            })
            .await;
        let _ = if failing {
            fail(&sliding).await
        } else {
            ok(&sliding).await
        };
    }
    assert_eq!(
        consecutive.state(),
        CircuitState::Closed,
        "never five in a row"
    );
    assert_eq!(
        sliding.state(),
        CircuitState::Open,
        "a third of the calls failing is above 30 %"
    );
}

#[tokio::test]
async fn nothing_is_decided_before_the_minimum_number_of_calls_and_old_calls_roll_out_of_the_window()
 {
    let (b, _) = window(4, 4, 0.5, 1, 1);
    for _ in 0..3 {
        let _ = fail(&b).await;
    }
    assert_eq!(
        b.state(),
        CircuitState::Closed,
        "three failures of three, but the minimum is four calls"
    );
    let s = b.statistics();
    assert_eq!((s.calls_in_window, s.failures_in_window), (3, 3));
    let _ = fail(&b).await;
    assert_eq!(b.state(), CircuitState::Open);
    // a window of 4 with a threshold above 50 %: successes push the old failures out
    let (b, _) = window(4, 4, 0.75, 1, 1);
    for _ in 0..3 {
        let _ = fail(&b).await; // 3 of 3, below the minimum
    }
    let _ = ok(&b).await; // 3 of 4 = 75 %: opens
    assert_eq!(b.state(), CircuitState::Open);
    let (b, _) = window(4, 4, 0.75, 1, 1);
    for call_ok in [true, false, true, true, false, true, true, true] {
        let _ = if call_ok {
            ok(&b).await
        } else {
            fail(&b).await
        };
    }
    let s = b.statistics();
    assert_eq!(
        (s.calls_in_window, s.failures_in_window),
        (4, 1),
        "only the last four calls count: false, true, true, true"
    );
    assert!((s.failure_rate - 0.25).abs() < 1e-9);
    assert_eq!(b.state(), CircuitState::Closed);
}

#[tokio::test]
async fn it_half_opens_after_the_timeout_closes_on_enough_successes_and_reopens_on_a_failure() {
    let (b, clock) = window(2, 2, 1.0, 2, 3);
    let _ = fail(&b).await;
    let _ = fail(&b).await;
    assert_eq!(b.state(), CircuitState::Open);
    assert_eq!(ok(&b).await, Err(Rejected::CircuitOpen));
    clock.advance_ms(10_000);
    assert!(ok(&b).await.is_ok());
    assert_eq!(b.state(), CircuitState::HalfOpen, "one success of two");
    assert!(ok(&b).await.is_ok());
    assert_eq!(b.state(), CircuitState::Closed);
    assert_eq!(
        b.statistics().calls_in_window,
        0,
        "closing empties the window"
    );
    // open again, and a failed trial reopens it with a fresh timeout
    let _ = fail(&b).await;
    let _ = fail(&b).await;
    clock.advance_ms(10_000);
    let _ = fail(&b).await;
    assert_eq!(b.state(), CircuitState::Open);
    clock.advance_ms(9_999);
    assert_eq!(ok(&b).await, Err(Rejected::CircuitOpen));
    clock.advance_ms(1);
    assert!(ok(&b).await.is_ok());
}

#[tokio::test]
async fn trial_calls_are_limited_and_another_policys_refusal_is_not_counted() {
    let (b, clock) = window(2, 2, 1.0, 5, 1);
    let _ = fail(&b).await;
    let _ = fail(&b).await;
    clock.advance_ms(10_000);
    let refused: Result<(), _> = b.execute(|| async { Err(Rejected::<String>::Full) }).await;
    assert_eq!(refused, Err(Rejected::Full));
    assert_eq!(
        b.state(),
        CircuitState::HalfOpen,
        "a refusal is neither success nor failure, and frees the trial slot"
    );
    assert!(ok(&b).await.is_ok(), "the slot was free again");
    // and a refusal while closed does not enter the window
    let (b, _) = window(10, 2, 0.5, 1, 1);
    for _ in 0..5 {
        let _: Result<(), _> = b
            .execute(|| async { Err(Rejected::<String>::RateLimited) })
            .await;
    }
    assert_eq!(b.statistics().calls_in_window, 0);
}

#[tokio::test]
async fn trip_and_reset_work_by_hand_and_nonsense_settings_are_made_safe() {
    let (b, _) = window(10, 2, 0.5, 1, 1);
    b.trip();
    assert_eq!(b.state(), CircuitState::Open);
    b.reset();
    assert_eq!(
        (b.state(), b.statistics().calls_in_window),
        (CircuitState::Closed, 0)
    );
    let s = SlidingWindowConfig {
        window_size: 0,
        minimum_calls: 99,
        failure_rate_threshold: f64::NAN,
        reset_timeout: Duration::ZERO,
        half_open_success_threshold: 0,
        half_open_max_calls: 0,
    }
    .sanitized();
    assert_eq!(
        (
            s.window_size,
            s.minimum_calls,
            s.half_open_success_threshold,
            s.half_open_max_calls
        ),
        (1, 1, 1, 1)
    );
    assert!(
        (s.failure_rate_threshold - 0.5).abs() < 1e-9
            && s.reset_timeout >= Duration::from_millis(1)
    );
    let tiny = SlidingWindowConfig {
        failure_rate_threshold: -3.0,
        ..SlidingWindowConfig::default()
    }
    .sanitized();
    assert!(
        tiny.failure_rate_threshold > 0.0,
        "a threshold of zero would open on nothing"
    );
    let d = SlidingWindowConfig::default();
    assert_eq!(
        (
            d.window_size,
            d.minimum_calls,
            d.half_open_success_threshold
        ),
        (100, 10, 2)
    );
    assert!(format!("{b:?}").contains("SlidingWindowCircuitBreaker"));
}

#[tokio::test]
async fn a_listener_hears_every_change_a_panicking_one_cannot_break_the_breaker_and_trip_reset_are_announced()
 {
    let (b, clock) = window(2, 2, 1.0, 1, 1);
    let seen: Arc<Mutex<Vec<(CircuitState, CircuitState)>>> = Arc::default();
    b.add_listener(|_, _| panic!("a bad listener"));
    let s2 = Arc::clone(&seen);
    b.add_listener(move |old, new| s2.lock().unwrap().push((old, new)));
    let _ = fail(&b).await;
    let _ = fail(&b).await; // closed -> open
    clock.advance_ms(10_000);
    let _ = ok(&b).await; // open -> half open -> closed
    b.trip();
    b.trip(); // already open: no second announcement
    b.reset();
    b.reset(); // already closed: none
    use CircuitState::{Closed, HalfOpen, Open};
    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            (Closed, Open),
            (Open, HalfOpen),
            (HalfOpen, Closed),
            (Closed, Open),
            (Open, Closed)
        ]
    );
}

#[tokio::test]
async fn the_consecutive_failure_breaker_announces_its_changes_too() {
    let clock = ManualClock::new();
    let b = CircuitBreaker::new(
        CircuitBreakerConfig {
            failure_threshold: 1,
            reset_timeout: Duration::from_secs(10),
            half_open_success_threshold: 1,
            half_open_max_calls: 1,
        },
        Arc::new(clock.clone()),
    );
    let seen: Arc<Mutex<Vec<(CircuitState, CircuitState)>>> = Arc::default();
    let s2 = Arc::clone(&seen);
    b.add_listener(move |o, n| s2.lock().unwrap().push((o, n)));
    let _: R = b
        .execute(|| async { Err(Rejected::Failed("x".to_string())) })
        .await;
    clock.advance_ms(10_000);
    let _: R = b.execute(|| async { Ok(1) }).await;
    b.trip();
    b.reset();
    use CircuitState::{Closed, HalfOpen, Open};
    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            (Closed, Open),
            (Open, HalfOpen),
            (HalfOpen, Closed),
            (Closed, Open),
            (Open, Closed)
        ]
    );
}

#[tokio::test]
async fn execute_or_fallback_answers_instead_of_a_policy_refusal_and_leaves_the_operations_failures_alone()
 {
    let (b, _) = window(2, 2, 1.0, 1, 1);
    b.trip();
    let r: R = b
        .execute_or_fallback(
            || async { Ok(1) },
            |why| async move {
                assert_eq!(why, Rejected::CircuitOpen);
                Ok(99)
            },
        )
        .await;
    assert_eq!(r, Ok(99), "the breaker is open: the fallback answers");
    b.reset();
    let r: R = b
        .execute_or_fallback(
            || async { Err(Rejected::Failed("own".to_string())) },
            |_| async { Ok(99) },
        )
        .await;
    assert_eq!(
        r,
        Err(Rejected::Failed("own".into())),
        "the operation's own error is not a refusal"
    );
    let r: R = b
        .execute_or_fallback(|| async { Ok(5) }, |_| async { Ok(99) })
        .await;
    assert_eq!(r, Ok(5));
}

#[tokio::test]
async fn a_trial_that_outlives_its_half_open_round_does_not_decide_the_next_one() {
    use tokio::sync::Notify;
    // one failure opens it, one success closes it, two trials at a time
    let (b, clock) = window(2, 1, 0.5, 1, 2);
    let _ = fail(&b).await;
    clock.advance_ms(10_000);
    let slow = |gate: &Arc<Notify>, answer: u32| {
        let (b, gate) = (b.clone(), Arc::clone(gate));
        tokio::spawn(async move {
            b.execute(move || {
                let g = Arc::clone(&gate);
                async move {
                    g.notified().await;
                    Ok::<u32, Rejected<String>>(answer)
                }
            })
            .await
        })
    };
    // round one: a slow trial starts, another fails and opens the breaker again
    let old_gate = Arc::new(Notify::new());
    let old_trial = slow(&old_gate, 1);
    tokio::time::sleep(Duration::from_millis(30)).await;
    let _ = fail(&b).await;
    assert_eq!(b.state(), CircuitState::Open);
    // round two: both slots taken
    clock.advance_ms(10_000);
    let new_gate = Arc::new(Notify::new());
    let new_trials = [slow(&new_gate, 2), slow(&new_gate, 2)];
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(b.state(), CircuitState::HalfOpen);
    old_gate.notify_waiters();
    assert_eq!(old_trial.await.unwrap(), Ok(1));
    assert_eq!(
        b.state(),
        CircuitState::HalfOpen,
        "a success from an earlier round must not close the breaker"
    );
    assert_eq!(
        ok(&b).await,
        Err(Rejected::CircuitOpen),
        "nor free a trial slot of this round"
    );
    new_gate.notify_waiters();
    for t in new_trials {
        assert_eq!(t.await.unwrap(), Ok(2));
    }
    assert_eq!(b.state(), CircuitState::Closed);
}

#[tokio::test(start_paused = true)]
async fn a_trial_that_is_dropped_frees_its_slot_without_counting() {
    let (b, clock) = window(2, 1, 0.5, 1, 1);
    let _ = fail(&b).await;
    clock.advance_ms(10_000);
    // the only trial slot is taken by a call that is then given up on
    let stuck = tokio::time::timeout(
        Duration::from_millis(10),
        b.execute(std::future::pending::<R>),
    )
    .await;
    assert!(stuck.is_err());
    assert_eq!(b.state(), CircuitState::HalfOpen, "no verdict");
    assert_eq!(ok(&b).await, Ok(1), "the slot was given back");
    assert_eq!(b.state(), CircuitState::Closed);
}

#[tokio::test]
async fn the_window_counts_as_a_plain_list_of_the_last_outcomes_would_at_every_size() {
    // sizes round the edges of a word of bits, and outcomes from a small generator; the model is the list itself
    for size in [1usize, 2, 7, 63, 64, 65, 100, 130] {
        let (b, _) = window(size, size, 1.0, 1, 1);
        let mut model = std::collections::VecDeque::new();
        let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ size as u64;
        for _ in 0..(size * 5 + 3) {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            // mostly successes, so a full window of failures (which opens it) stays rare but does happen at small sizes
            let good = !x.is_multiple_of(4);
            let _ = if good { ok(&b).await } else { fail(&b).await };
            model.push_back(good);
            if model.len() > size {
                model.pop_front();
            }
            if b.state() != CircuitState::Closed {
                // opened: every call in the window had failed. Closing it again forgets the window.
                assert!(model.len() == size && model.iter().all(|good| !good));
                b.reset();
                model.clear();
            }
            let s = b.statistics();
            let failed = model.iter().filter(|good| !**good).count();
            assert_eq!(
                (s.calls_in_window, s.failures_in_window),
                (model.len(), failed),
                "size {size}"
            );
            let rate = if model.is_empty() {
                0.0
            } else {
                failed as f64 / model.len() as f64
            };
            assert!((s.failure_rate - rate).abs() < 1e-12);
        }
    }
}

#[tokio::test]
async fn a_call_that_answers_too_slowly_counts_as_failed_and_its_answer_is_still_given() {
    let slow = Duration::from_millis(200);
    let (b, clock) = window(4, 4, 0.5, 1, 1);
    let b = b.slow_calls_fail(slow);
    // a call that takes `ms` on the breaker's clock and succeeds
    let take = |ms: u64| {
        let (b, clock) = (b.clone(), clock.clone());
        async move {
            b.execute(|| {
                clock.advance_ms(ms);
                async { Ok::<_, Rejected<String>>(1) }
            })
            .await
        }
    };
    // just under the limit is in time; at the limit is slow
    assert_eq!(take(199).await, Ok(1));
    assert_eq!(take(0).await, Ok(1));
    assert_eq!(
        take(200).await,
        Ok(1),
        "the slow answer is still the answer"
    );
    assert_eq!(b.statistics().failures_in_window, 1);
    assert_eq!(b.state(), CircuitState::Closed);
    // the second slow call is half of the window: open, though nothing ever failed
    assert_eq!(take(500).await, Ok(1));
    assert_eq!(b.state(), CircuitState::Open);
    assert_eq!(take(0).await, Err(Rejected::CircuitOpen));
    // a slow trial opens it again; one in time closes it
    clock.advance_ms(10_000);
    assert_eq!(take(200).await, Ok(1));
    assert_eq!(b.state(), CircuitState::Open);
    clock.advance_ms(10_000);
    assert_eq!(take(199).await, Ok(1));
    assert_eq!(b.state(), CircuitState::Closed);

    // the breaker that counts failures in a row times its calls the same way; one that was not asked to does not
    let config = CircuitBreakerConfig {
        failure_threshold: 2,
        ..CircuitBreakerConfig::default()
    };
    let clock = ManualClock::new();
    let (timed, plain) = (
        CircuitBreaker::new(config, Arc::new(clock.clone())).slow_calls_fail(slow),
        CircuitBreaker::new(config, Arc::new(clock.clone())),
    );
    for breaker in [&timed, &plain] {
        for _ in 0..2 {
            let r: R = breaker
                .execute(|| {
                    clock.advance_ms(200);
                    async { Ok(1) }
                })
                .await;
            assert_eq!(r, Ok(1));
        }
    }
    assert_eq!(
        (timed.state(), plain.state()),
        (CircuitState::Open, CircuitState::Closed)
    );
}
