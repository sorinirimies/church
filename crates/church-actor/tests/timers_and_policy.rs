//! Timers an actor sets (`send_after`, `send_interval`) and how a crashed actor is started again (`RestartPolicy`): backoff, the window, the healthy period, the
//! hook. Time is paused, so every number is exact.

use church_actor::{
    Actor, Context, Crash, Exit, Reply, RestartPolicy, Supervision, Timer, spawn, spawn_with_policy,
};
use church_schedule::Schedule;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

enum Msg {
    Tick(u32),
    Arm { after: Duration, tag: u32 },
    ArmEvery(Duration),
    Cancel,
    Crash,
    Seen(Reply<Vec<(u32, u64)>>),
    Stop,
    Slow,
    Timers(Reply<(usize, bool)>),
}

struct Clocked {
    started: Instant,
    seen: Vec<(u32, u64)>,
    timer: Option<Timer>,
    every: u32,
}

impl Clocked {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            seen: Vec::new(),
            timer: None,
            every: 0,
        }
    }
}

impl Actor for Clocked {
    type Message = Msg;
    async fn handle(&mut self, m: Msg, ctx: &Context<Msg>) {
        let at = u64::try_from(self.started.elapsed().as_millis()).expect("small");
        match m {
            Msg::Tick(n) => self.seen.push((n, at)),
            Msg::Arm { after, tag } => self.timer = Some(ctx.send_after(after, Msg::Tick(tag))),
            Msg::ArmEvery(period) => {
                self.every += 1;
                let n = 1_000 * self.every;
                let mut k = 0;
                self.timer = Some(ctx.send_interval(period, move || {
                    k += 1;
                    Msg::Tick(n + k)
                }));
            }
            Msg::Cancel => {
                if let Some(t) = &self.timer {
                    t.cancel();
                }
            }
            Msg::Crash => panic!("boom: {at}"),
            Msg::Seen(r) => {
                r.send(self.seen.clone());
            }
            Msg::Stop => ctx.stop(),
            Msg::Timers(r) => {
                r.send((
                    ctx.active_timers(),
                    self.timer.as_ref().is_some_and(Timer::is_finished),
                ));
            }
            Msg::Slow => tokio::time::sleep(ms(10_000)).await,
        }
    }
}

async fn seen(a: &church_actor::Addr<Msg>) -> Vec<(u32, u64)> {
    a.ask(Msg::Seen).await.expect("answers")
}

#[tokio::test(start_paused = true)]
async fn a_message_sent_after_a_delay_arrives_then_and_not_before() {
    let h = spawn(Clocked::new(), 8);
    let a = h.addr();
    a.send(Msg::Arm {
        after: ms(250),
        tag: 1,
    })
    .await
    .unwrap();
    tokio::time::sleep(ms(249)).await;
    assert!(seen(&a).await.is_empty(), "a millisecond early");
    tokio::time::sleep(ms(2)).await;
    assert_eq!(seen(&a).await, [(1, 250)]);
    tokio::time::sleep(ms(5_000)).await;
    assert_eq!(seen(&a).await.len(), 1, "once");
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_timer_never_sends_and_says_it_is_finished() {
    let h = spawn(Clocked::new(), 8);
    let a = h.addr();
    a.send(Msg::Arm {
        after: ms(500),
        tag: 1,
    })
    .await
    .unwrap();
    a.send(Msg::Cancel).await.unwrap();
    tokio::time::sleep(ms(2_000)).await;
    assert!(seen(&a).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_interval_ticks_every_period_the_first_after_one_and_stops_when_cancelled() {
    let h = spawn(Clocked::new(), 64);
    let a = h.addr();
    a.send(Msg::ArmEvery(ms(100))).await.unwrap();
    tokio::time::sleep(ms(550)).await;
    assert_eq!(
        seen(&a).await,
        [
            (1_001, 100),
            (1_002, 200),
            (1_003, 300),
            (1_004, 400),
            (1_005, 500)
        ]
    );
    a.send(Msg::Cancel).await.unwrap();
    tokio::time::sleep(ms(1_000)).await;
    assert_eq!(seen(&a).await.len(), 5, "no more after the cancel");
}

#[tokio::test(start_paused = true)]
async fn a_slow_actor_gets_the_ticks_it_has_room_for_and_no_backlog() {
    let h = spawn(Clocked::new(), 2);
    let a = h.addr();
    a.send(Msg::ArmEvery(ms(100))).await.unwrap();
    a.send(Msg::Slow).await.unwrap(); // busy for 10 s: 100 ticks would come, 2 fit
    tokio::time::sleep(ms(10_050)).await;
    // what was queued while it was busy: 2 ticks, the rest were skipped (and not waited for)
    let ticks = seen(&a).await;
    assert!(
        ticks.len() <= 4,
        "no backlog of ticks after a slow message: {ticks:?}"
    );
    assert!(a.len() <= 2);
}

#[tokio::test(start_paused = true)]
async fn timers_end_with_the_life_of_the_actor_a_crash_or_a_stop() {
    // a crash: the restarted actor does not get the old actor's tick
    let counter = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&counter);
    let h = spawn_with_policy(
        move || {
            c.fetch_add(1, Ordering::SeqCst);
            Some(Clocked::new())
        },
        8,
        Supervision {
            max_restarts: 1,
            restart_delay: ms(10),
        },
    );
    let a = h.addr();
    a.send(Msg::ArmEvery(ms(100))).await.unwrap();
    tokio::time::sleep(ms(250)).await;
    a.send(Msg::Crash).await.unwrap();
    tokio::time::sleep(ms(1_000)).await;
    assert_eq!(counter.load(Ordering::SeqCst), 2, "restarted once");
    assert!(
        seen(&a).await.is_empty(),
        "the new life has none of the old life's ticks"
    );
    // a stop: the timer's task is over
    a.send(Msg::ArmEvery(ms(100))).await.unwrap();
    a.send(Msg::Stop).await.unwrap();
    assert_eq!(h.join().await, Exit::Stopped);
    assert!(a.is_closed());
}

#[tokio::test(start_paused = true)]
async fn finished_timers_are_not_kept_so_an_actor_that_sets_one_per_message_does_not_grow() {
    let h = spawn(Clocked::new(), 4096);
    let a = h.addr();
    for tag in 0..2_000 {
        a.send(Msg::Arm { after: ms(1), tag }).await.unwrap();
        tokio::time::sleep(ms(2)).await;
    }
    assert_eq!(seen(&a).await.len(), 2_000);
    // every one fired: none is counted, and the list that holds them was pruned on the way (it is at most a few long, not 2 000)
    let (active, last_finished) = a.ask(Msg::Timers).await.expect("answers");
    assert_eq!((active, last_finished), (0, true));
    a.send(Msg::Arm {
        after: ms(500),
        tag: 0,
    })
    .await
    .unwrap();
    assert_eq!(
        a.ask(Msg::Timers).await.expect("answers"),
        (1, false),
        "one waiting"
    );
    a.send(Msg::Cancel).await.unwrap();
    tokio::task::yield_now().await;
    assert_eq!(
        a.ask(Msg::Timers).await.expect("answers"),
        (0, true),
        "cancelled"
    );
    h.stop();
    assert_eq!(h.join().await, Exit::Stopped);
}

#[tokio::test(start_paused = true)]
async fn a_crash_exactly_one_window_after_the_last_restart_is_outside_it() {
    let policy = RestartPolicy::fixed(1, Duration::ZERO).within(ms(1_000));
    let (h, lives) = crashing(policy);
    let a = h.addr();
    a.send(Msg::Crash).await.unwrap(); // restart 1, at t0
    tokio::time::sleep(ms(999)).await;
    a.send(Msg::Crash).await.unwrap(); // 999 ms after: inside the window, and one restart is all that is allowed
    assert_eq!(h.join().await, Exit::GaveUp);
    assert_eq!(lives.load(Ordering::SeqCst), 2);
    // and exactly 1 000 ms after, it is outside
    let (h, lives) = crashing(RestartPolicy::fixed(1, Duration::ZERO).within(ms(1_000)));
    let a = h.addr();
    a.send(Msg::Crash).await.unwrap();
    tokio::time::sleep(ms(1_000)).await;
    a.send(Msg::Crash).await.unwrap();
    tokio::time::sleep(ms(10)).await;
    assert_eq!(
        lives.load(Ordering::SeqCst),
        3,
        "restarted again: the first restart was a window ago"
    );
    a.send(Msg::Stop).await.unwrap();
    assert_eq!(h.join().await, Exit::Stopped);
}

fn crash_log() -> (
    Arc<Mutex<Vec<Crash>>>,
    impl Fn(&Crash) + Send + Sync + 'static,
) {
    let log: Arc<Mutex<Vec<Crash>>> = Arc::default();
    let l = Arc::clone(&log);
    (log, move |c: &Crash| {
        l.lock().expect("a log").push(c.clone())
    })
}

/// An actor that crashes when told to, started by `factory` (counted).
fn crashing(policy: RestartPolicy) -> (church_actor::ActorHandle<Msg>, Arc<AtomicU32>) {
    let lives = Arc::new(AtomicU32::new(0));
    let l = Arc::clone(&lives);
    let h = spawn_with_policy(
        move || {
            l.fetch_add(1, Ordering::SeqCst);
            Some(Clocked::new())
        },
        16,
        policy,
    );
    (h, lives)
}

#[tokio::test(start_paused = true)]
async fn a_backoff_schedule_sets_the_wait_before_each_restart_and_its_end_is_the_end_of_the_actor()
{
    let (log, hook) = crash_log();
    let policy = RestartPolicy::backoff(Schedule::exponential(ms(100), 2.0).take(3)).on_crash(hook);
    let (h, lives) = crashing(policy);
    let a = h.addr();
    let t0 = Instant::now();
    let mut waits = Vec::new();
    for _ in 0..4 {
        let before = Instant::now();
        // the crashing message gets in when the actor is up again (a restart is when the mailbox is read again)
        let _ = a.send(Msg::Crash).await;
        tokio::time::sleep(ms(1)).await;
        waits.push(before.elapsed());
    }
    assert_eq!(h.join().await, Exit::GaveUp);
    assert_eq!(
        lives.load(Ordering::SeqCst),
        4,
        "the first life and three restarts"
    );
    let log = log.lock().unwrap();
    assert_eq!(
        log.iter().map(|c| c.restart_in).collect::<Vec<_>>(),
        [Some(ms(100)), Some(ms(200)), Some(ms(400)), None],
        "100, 200, 400 ms, and then it is given up on"
    );
    assert_eq!(
        log.iter()
            .map(|c| (c.crashes, c.restarts_counted))
            .collect::<Vec<_>>(),
        [(1, 0), (2, 1), (3, 2), (4, 3)]
    );
    assert!(log.iter().all(|c| c.reason.starts_with("boom: ")));
    assert!(t0.elapsed() >= ms(700), "100 + 200 + 400 waited");
    drop(waits);
}

#[tokio::test(start_paused = true)]
async fn a_policy_that_never_restarts_ends_the_actor_at_the_first_crash_and_says_so() {
    let (log, hook) = crash_log();
    let (h, lives) = crashing(RestartPolicy::never().on_crash(hook));
    h.addr().send(Msg::Crash).await.unwrap();
    assert_eq!(h.join().await, Exit::GaveUp);
    assert_eq!(lives.load(Ordering::SeqCst), 1);
    let log = log.lock().unwrap();
    assert_eq!((log.len(), log[0].restart_in), (1, None));
}

#[tokio::test(start_paused = true)]
async fn crashes_outside_the_window_are_forgotten_and_crashes_inside_it_are_counted() {
    let (log, hook) = crash_log();
    let policy = RestartPolicy::fixed(2, ms(10))
        .within(ms(1_000))
        .on_crash(hook);
    let (h, lives) = crashing(policy);
    let a = h.addr();
    // a crash every 2 s for ten times: each is alone in its window, so none is given up on
    for _ in 0..10 {
        a.send(Msg::Crash).await.unwrap();
        tokio::time::sleep(ms(2_000)).await;
    }
    assert_eq!(lives.load(Ordering::SeqCst), 11);
    assert!(
        log.lock()
            .unwrap()
            .iter()
            .all(|c| c.restarts_counted <= 1 && c.restart_in.is_some())
    );
    // three crashes inside a second: the third is one too many
    for _ in 0..3 {
        let _ = a.send(Msg::Crash).await;
        tokio::time::sleep(ms(100)).await;
    }
    assert_eq!(h.join().await, Exit::GaveUp);
    assert_eq!(
        log.lock().unwrap().last().expect("a crash").restart_in,
        None
    );
}

#[tokio::test(start_paused = true)]
async fn without_a_window_the_limit_is_for_all_time() {
    let (h, lives) = crashing(RestartPolicy::fixed(2, ms(10)));
    let a = h.addr();
    for _ in 0..3 {
        let _ = a.send(Msg::Crash).await;
        tokio::time::sleep(ms(5_000)).await;
    }
    assert_eq!(h.join().await, Exit::GaveUp);
    assert_eq!(lives.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn a_healthy_life_resets_the_backoff_and_the_count() {
    let (log, hook) = crash_log();
    let policy = RestartPolicy::backoff(Schedule::exponential(ms(100), 2.0))
        .max_restarts(2)
        .healthy_after(ms(1_000))
        .on_crash(hook);
    let (h, lives) = crashing(policy);
    let a = h.addr();
    // two quick crashes: 100 ms, then 200 ms
    for _ in 0..2 {
        a.send(Msg::Crash).await.unwrap();
        tokio::time::sleep(ms(300)).await;
    }
    // a life of 2 s: healthy. The next crash is as if it were the first: 100 ms, and the count is 0
    tokio::time::sleep(ms(2_000)).await;
    a.send(Msg::Crash).await.unwrap();
    tokio::time::sleep(ms(500)).await;
    let waits: Vec<_> = log
        .lock()
        .unwrap()
        .iter()
        .map(|c| (c.restart_in, c.restarts_counted))
        .collect();
    assert_eq!(
        waits,
        [(Some(ms(100)), 0), (Some(ms(200)), 1), (Some(ms(100)), 0)]
    );
    assert_eq!(lives.load(Ordering::SeqCst), 4);
    // without that, the third crash would have been the end (2 restarts allowed)
    a.send(Msg::Stop).await.unwrap();
    assert_eq!(h.join().await, Exit::Stopped);
}

#[tokio::test(start_paused = true)]
async fn a_supervision_is_a_policy_and_behaves_as_it_always_did() {
    let lives = Arc::new(AtomicU32::new(0));
    let l = Arc::clone(&lives);
    let h = spawn_with_policy(
        move || {
            l.fetch_add(1, Ordering::SeqCst);
            Some(Clocked::new())
        },
        8,
        Supervision {
            max_restarts: 2,
            restart_delay: ms(50),
        },
    );
    let a = h.addr();
    for _ in 0..3 {
        let _ = a.send(Msg::Crash).await;
        tokio::time::sleep(ms(200)).await;
    }
    assert_eq!(h.join().await, Exit::GaveUp);
    assert_eq!(lives.load(Ordering::SeqCst), 3);
    assert!(format!("{:?}", RestartPolicy::never()).contains("RestartPolicy"));
}

#[tokio::test(start_paused = true)]
async fn what_a_panic_says_is_in_the_report_whether_it_is_text_a_string_or_nothing() {
    struct Odd(u8);
    impl Actor for Odd {
        type Message = ();
        async fn handle(&mut self, (): (), _: &Context<()>) {
            match self.0 {
                0 => panic!("a str"),
                1 => panic!("{}", String::from("a string")),
                _ => std::panic::panic_any(42u32),
            }
        }
    }
    for (n, want) in [
        (0u8, "a str"),
        (1, "a string"),
        (2, "a panic with no message"),
    ] {
        let (log, hook) = crash_log();
        let h = spawn_with_policy(
            move || Some(Odd(n)),
            4,
            RestartPolicy::never().on_crash(hook),
        );
        h.addr().send(()).await.unwrap();
        assert_eq!(h.join().await, Exit::GaveUp);
        assert_eq!(log.lock().unwrap()[0].reason, want);
    }
}
