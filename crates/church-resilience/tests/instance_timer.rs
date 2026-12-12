//! Independent timers on time limiters do not set or use the global timer.
use church_clock::{Clock, Deadline};
use church_resilience::{
    BoxFuture, Bulkhead, BulkheadConfig, Chaos, ChaosConfig, DeadlineLimit, Failover, Hedge,
    HedgeConfig, Identity, ManualClock, Policy, PolicyExt, RateLimiter, RateLimiterConfig,
    Rejected, Retry, SlidingWindowRateConfig, SlidingWindowRateLimiter, TimeLimiter, Timer,
};
use church_schedule::Schedule;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

struct Immediate(Arc<AtomicUsize>);
impl Timer for Immediate {
    fn sleep(&self, _: Duration) -> BoxFuture<'static, ()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {})
    }
    fn now(&self) -> Duration {
        Duration::ZERO
    }
}

#[derive(Clone)]
struct Advancing {
    clock: ManualClock,
    waits: Arc<AtomicUsize>,
}
impl Timer for Advancing {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        self.waits.fetch_add(1, Ordering::SeqCst);
        self.clock
            .advance_ms(u64::try_from(duration.as_millis()).expect("duration"));
        Box::pin(async {})
    }
    fn now(&self) -> Duration {
        Duration::from_millis(self.clock.now_ms())
    }
}

#[tokio::test]
async fn each_limiter_uses_its_own_timer() {
    let (a, b) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let first = TimeLimiter::new(Duration::from_secs(5)).with_timer(Immediate(Arc::clone(&a)));
    let second = TimeLimiter::new(Duration::from_secs(5)).with_timer(Immediate(Arc::clone(&b)));
    let result: Result<(), Rejected<()>> = first
        .execute(|| async { core::future::pending().await })
        .await;
    assert_eq!(result, Err(Rejected::TimedOut));
    assert_eq!((a.load(Ordering::SeqCst), b.load(Ordering::SeqCst)), (1, 0));
    let result: Result<u32, Rejected<()>> = second.execute(|| async { Ok(7) }).await;
    assert_eq!(result, Ok(7));
    assert_eq!(b.load(Ordering::SeqCst), 1);
    assert_eq!(first.statistics().timed_out, 1);
}

#[tokio::test]
async fn retries_and_waiting_limiters_use_their_instance_timer() {
    let clock = ManualClock::new();
    let waits = Arc::new(AtomicUsize::new(0));
    let timer = Advancing {
        clock: clock.clone(),
        waits: Arc::clone(&waits),
    };
    let retry = Retry::with_schedule(Schedule::constant(Duration::from_millis(10)).take(2))
        .with_timer(timer.clone());
    let calls = AtomicUsize::new(0);
    let result: Result<usize, Rejected<()>> = retry
        .execute(|| async {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if n < 2 {
                Err(Rejected::Failed(()))
            } else {
                Ok(n)
            }
        })
        .await;
    assert_eq!(result, Ok(2));
    let limiter = RateLimiter::waiting(
        RateLimiterConfig {
            per_second: 1.0,
            burst: 1,
        },
        Arc::new(clock.clone()),
    )
    .with_timer(timer.clone());
    let first: Result<(), Rejected<()>> = limiter.execute(|| async { Ok(()) }).await;
    let second: Result<(), Rejected<()>> = limiter.execute(|| async { Ok(()) }).await;
    assert_eq!((first, second), (Ok(()), Ok(())));
    let window = SlidingWindowRateLimiter::waiting(
        SlidingWindowRateConfig {
            max_requests: 1,
            window: Duration::from_secs(1),
        },
        Arc::new(clock),
    )
    .with_timer(timer);
    let first: Result<(), Rejected<()>> = window.execute(|| async { Ok(()) }).await;
    let second: Result<(), Rejected<()>> = window.execute(|| async { Ok(()) }).await;
    assert_eq!((first, second), (Ok(()), Ok(())));
    assert_eq!(waits.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn deadline_and_bulkhead_wait_use_instance_timer() {
    let waits = Arc::new(AtomicUsize::new(0));
    let deadline = DeadlineLimit::new(Deadline::at_ms(100), Arc::new(ManualClock::new()))
        .with_timer(Immediate(Arc::clone(&waits)));
    let result: Result<(), Rejected<()>> = deadline
        .execute(|| async { core::future::pending().await })
        .await;
    assert_eq!(result, Err(Rejected::TimedOut));
    let bulkhead = Bulkhead::new(BulkheadConfig {
        max_concurrent: 1,
        max_waiting: 1,
        max_wait: Some(Duration::from_secs(1)),
    })
    .with_timer(Immediate(Arc::clone(&waits)));
    let other = bulkhead.clone();
    let result: Result<(), Rejected<()>> = bulkhead
        .execute(|| {
            let other = other.clone();
            async move { other.execute(|| async { Ok(()) }).await }
        })
        .await;
    assert_eq!(result, Err(Rejected::TimedOut));
    // Deadline and both bulkhead acquisitions construct a timer, including the immediately available slot.
    assert_eq!(waits.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn hedge_chaos_and_observer_use_instance_timers() {
    let waits = Arc::new(AtomicUsize::new(0));
    let clock = ManualClock::new();
    let timer = Advancing {
        clock: clock.clone(),
        waits: Arc::clone(&waits),
    };
    let hedge = Hedge::new(HedgeConfig {
        delay: Duration::from_millis(5),
        max_hedges: 1,
    })
    .with_timer(timer.clone());
    let calls = AtomicUsize::new(0);
    let result: Result<usize, Rejected<()>> = hedge
        .execute(|| async {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                core::future::pending().await
            } else {
                Ok(n)
            }
        })
        .await;
    assert_eq!(result, Ok(1));
    let observed_time = Arc::new(std::sync::Mutex::new(Duration::ZERO));
    let seen = Arc::clone(&observed_time);
    let observed = Identity
        .observed(move |_, duration| *seen.lock().expect("elapsed") = duration)
        .with_timer(timer.clone());
    let chaos = Chaos::seeded(
        ChaosConfig {
            latency: Duration::from_millis(7),
            ..ChaosConfig::default()
        },
        1,
        || (),
    );
    let chaos = chaos.with_timer(timer);
    let result: Result<(), Rejected<()>> = observed
        .execute(|| async {
            chaos
                .run(|| async { Ok(()) })
                .await
                .map_err(Rejected::Failed)
        })
        .await;
    assert_eq!(result, Ok(()));
    assert_eq!(
        *observed_time.lock().expect("elapsed"),
        Duration::from_millis(7)
    );
    assert_eq!(waits.load(Ordering::SeqCst), 2);
}

struct Never(Arc<AtomicUsize>);
impl Timer for Never {
    fn sleep(&self, _: Duration) -> BoxFuture<'static, ()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(core::future::pending())
    }
    fn now(&self) -> Duration {
        Duration::ZERO
    }
}

#[tokio::test]
async fn health_probe_uses_its_own_timer() {
    let waits = Arc::new(AtomicUsize::new(0));
    let failover = Failover::builder()
        .provider("one", || async { Ok::<_, ()>(1) })
        .build()
        .expect("provider");
    let handle = tokio::spawn(
        failover.health_probing_with_timer(Duration::from_secs(1), Never(Arc::clone(&waits))),
    );
    tokio::task::yield_now().await;
    assert_eq!(waits.load(Ordering::SeqCst), 1);
    handle.abort();
    let _ = handle.await;
}
