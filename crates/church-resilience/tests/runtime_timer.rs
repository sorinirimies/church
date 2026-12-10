//! The timer the policies sleep on, with the `tokio` feature: tokio's is there with nothing done, the first `set_timer` wins and a second changes
//! nothing, and a policy's waiting follows the timer in use.
#![cfg(feature = "tokio")]

use church_resilience::{BoxFuture, Policy, Rejected, TimeLimiter, Timer, TokioTimer, set_timer};
use std::time::Duration;

struct Never;

impl Timer for Never {
    fn sleep(&self, _: Duration) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
    fn now(&self) -> Duration {
        Duration::ZERO
    }
}

#[tokio::test(start_paused = true)]
async fn tokio_timer_sleeps_on_tokio_time_and_never_goes_back() {
    let timer = TokioTimer::default();
    let before = timer.now();
    assert!(
        before >= Duration::from_secs(86_000),
        "a reading never saturates at zero"
    );
    timer.sleep(Duration::from_secs(5)).await; // paused time moves on its own
    let after = timer.now();
    assert!(after >= before + Duration::from_secs(5));
    assert!(format!("{timer:?}").contains("TokioTimer"));
}

#[tokio::test(start_paused = true)]
async fn the_first_timer_given_wins_and_the_later_ones_change_nothing() {
    // the policies have not waited yet in this test binary: the first call sets it
    assert!(
        set_timer(TokioTimer::new()),
        "the first call sets the timer"
    );
    assert!(!set_timer(Never), "the second does not");
    // the timer in use is still tokio's: a call of 1 s fits in 10 s (with `Never`, whose sleep ends at once, the limiter would cut it)
    let limiter = TimeLimiter::new(Duration::from_secs(10));
    let r: Result<u32, Rejected<String>> = limiter
        .execute(|| async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(7)
        })
        .await;
    assert_eq!(r, Ok(7));
}
