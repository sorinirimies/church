//! Actors: mailbox, ask, order, back-pressure, closing, crashes and supervision.

use church_actor::{
    Actor, AskError, Context, Exit, Reply, SendError, Supervision, spawn, spawn_supervised,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};

enum Msg {
    Add(u32),
    Get(Reply<u32>),
    Drop(Reply<u32>),
    Crash,
    Stop,
    Wait(Arc<Notify>),
}

#[derive(Default)]
struct Counter {
    total: u32,
    stopped: Option<Arc<AtomicU32>>,
}

impl Actor for Counter {
    type Message = Msg;

    async fn handle(&mut self, m: Msg, ctx: &Context<Msg>) {
        match m {
            Msg::Add(n) => self.total += n,
            Msg::Get(r) => {
                r.send(self.total);
            }
            Msg::Drop(r) => drop(r),
            Msg::Crash => panic!("boom"),
            Msg::Stop => ctx.stop(),
            Msg::Wait(n) => n.notified().await,
        }
    }

    async fn stopped(&mut self) {
        if let Some(s) = &self.stopped {
            s.store(self.total + 1, Ordering::SeqCst);
        }
    }
}

#[tokio::test]
async fn messages_are_handled_one_at_a_time_in_order_and_ask_gets_the_answer() {
    let h = spawn(Counter::default(), 16);
    let a = h.addr();
    for n in 1..=10 {
        a.send(Msg::Add(n)).await.unwrap();
    }
    assert_eq!(
        a.ask(Msg::Get).await,
        Ok(55),
        "all ten added before the question was answered"
    );
    assert_eq!((a.sent(), a.handled()), (11, 11));
    assert!(!a.is_closed() && a.is_empty() && a.crashes() == 0);
    assert!(format!("{a:?}").contains("Addr"));
    h.stop();
    assert_eq!(h.join().await, Exit::Stopped);
}

#[tokio::test]
async fn a_full_mailbox_refuses_try_send_with_the_message_and_makes_send_wait_for_room() {
    let h = spawn(Counter::default(), 2);
    let a = h.addr();
    let gate = Arc::new(Notify::new());
    a.send(Msg::Wait(Arc::clone(&gate))).await.unwrap(); // the actor takes this and waits
    tokio::time::sleep(Duration::from_millis(30)).await;
    a.try_send(Msg::Add(1)).unwrap();
    a.try_send(Msg::Add(2)).unwrap();
    assert_eq!(a.len(), 2);
    match a.try_send(Msg::Add(3)) {
        Err(SendError::Full(Msg::Add(3))) => {}
        other => panic!(
            "expected Full with the message back, got {:?}",
            other.is_ok()
        ),
    }
    // a blocking send waits; it completes once the actor frees room
    let a2 = a.clone();
    let waiting = tokio::spawn(async move { a2.send(Msg::Add(100)).await });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!waiting.is_finished(), "send is waiting for room");
    gate.notify_one();
    waiting.await.unwrap().unwrap();
    assert_eq!(a.ask(Msg::Get).await, Ok(103));
    assert_eq!(
        SendError::Full(1).to_string(),
        "the actor's mailbox is full"
    );
    assert_eq!(
        SendError::Closed(1).to_string(),
        "the actor's mailbox is closed"
    );
}

#[tokio::test]
async fn closing_lets_the_queued_messages_finish_refuses_new_ones_and_calls_stopped() {
    let stopped = Arc::new(AtomicU32::new(0));
    let h = spawn(
        Counter {
            total: 0,
            stopped: Some(Arc::clone(&stopped)),
        },
        8,
    );
    let a = h.addr();
    let gate = Arc::new(Notify::new());
    a.send(Msg::Wait(Arc::clone(&gate))).await.unwrap();
    a.send(Msg::Add(5)).await.unwrap();
    a.send(Msg::Add(6)).await.unwrap();
    a.close();
    assert!(a.is_closed());
    match a.send(Msg::Add(7)).await {
        Err(SendError::Closed(Msg::Add(7))) => {}
        _ => panic!("a send after close must hand the message back"),
    }
    assert!(matches!(
        a.try_send(Msg::Add(8)),
        Err(SendError::Closed(Msg::Add(8)))
    ));
    assert_eq!(a.ask(Msg::Get).await, Err(AskError::Closed));
    gate.notify_one();
    assert_eq!(h.join().await, Exit::Stopped);
    assert_eq!(
        stopped.load(Ordering::SeqCst),
        12,
        "stopped() ran after 5 + 6 were handled"
    );
}

#[tokio::test]
async fn an_actor_can_stop_itself_and_the_asker_of_a_dropped_reply_is_told() {
    let h = spawn(Counter::default(), 8);
    let a = h.addr();
    assert_eq!(a.ask(Msg::Drop).await, Err(AskError::NoReply));
    a.send(Msg::Stop).await.unwrap();
    assert_eq!(h.join().await, Exit::Stopped);
    assert_eq!(AskError::Closed.to_string(), "the actor is not running");
    assert_eq!(AskError::NoReply.to_string(), "the actor did not answer");
}

#[tokio::test]
async fn a_crash_without_supervision_ends_the_actor_and_closes_its_mailbox() {
    let h = spawn(Counter::default(), 8);
    let a = h.addr();
    a.send(Msg::Crash).await.unwrap();
    assert_eq!(h.join().await, Exit::GaveUp);
    assert!(a.is_closed());
    assert_eq!(a.crashes(), 1);
    assert!(a.send(Msg::Add(1)).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn a_supervised_actor_is_restarted_with_fresh_state_until_it_crashes_too_often() {
    let made = Arc::new(AtomicUsize::new(0));
    let m2 = Arc::clone(&made);
    let h = spawn_supervised(
        move || {
            m2.fetch_add(1, Ordering::SeqCst);
            Some(Counter::default())
        },
        8,
        Supervision {
            max_restarts: 2,
            restart_delay: Duration::from_secs(1),
        },
    );
    let a = h.addr();
    a.send(Msg::Add(10)).await.unwrap();
    a.send(Msg::Crash).await.unwrap();
    a.send(Msg::Add(1)).await.unwrap(); // queued behind the crash: handled by the second actor
    assert_eq!(
        a.ask(Msg::Get).await,
        Ok(1),
        "the state restarted from zero, the message after the crash was kept"
    );
    assert_eq!((made.load(Ordering::SeqCst), a.crashes()), (2, 1));
    a.send(Msg::Crash).await.unwrap();
    assert_eq!(a.ask(Msg::Get).await, Ok(0), "second restart");
    a.send(Msg::Crash).await.unwrap(); // the third crash is more than two restarts allow
    assert_eq!(h.join().await, Exit::GaveUp);
    assert_eq!((made.load(Ordering::SeqCst), a.crashes()), (3, 3));
    assert!(a.is_closed());
}

#[tokio::test]
async fn a_factory_with_nothing_to_give_ends_the_actor() {
    let h = spawn_supervised(|| None::<Counter>, 4, Supervision::default());
    assert_eq!(h.join().await, Exit::GaveUp);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_producers_lose_nothing_and_the_actor_never_runs_two_handlers_at_once() {
    struct Check {
        inside: Arc<AtomicUsize>,
        seen: mpsc::UnboundedSender<u32>,
    }
    impl Actor for Check {
        type Message = u32;
        async fn handle(&mut self, m: u32, _: &Context<u32>) {
            assert_eq!(
                self.inside.fetch_add(1, Ordering::SeqCst),
                0,
                "two handlers at once"
            );
            tokio::task::yield_now().await;
            self.inside.fetch_sub(1, Ordering::SeqCst);
            let _ = self.seen.send(m);
        }
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let h = spawn(
        Check {
            inside: Arc::default(),
            seen: tx,
        },
        8,
    );
    let producers: Vec<_> = (0..8u32)
        .map(|p| {
            let a = h.addr();
            tokio::spawn(async move {
                for i in 0..500u32 {
                    a.send(p * 1000 + i).await.unwrap();
                }
            })
        })
        .collect();
    for p in producers {
        p.await.unwrap();
    }
    h.stop();
    assert_eq!(h.join().await, Exit::Stopped);
    let mut got = Vec::new();
    while let Ok(v) = rx.try_recv() {
        got.push(v);
    }
    assert_eq!(got.len(), 4000);
    for p in 0..8u32 {
        let mine: Vec<u32> = got.iter().copied().filter(|v| v / 1000 == p).collect();
        assert!(
            mine.windows(2).all(|w| w[0] < w[1]),
            "one producer's messages stay in order"
        );
    }
}

#[tokio::test]
async fn a_send_that_is_given_up_while_waiting_for_room_queues_nothing() {
    let h = spawn(Counter::default(), 1);
    let a = h.addr();
    let gate = Arc::new(Notify::new());
    a.send(Msg::Wait(Arc::clone(&gate))).await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    a.send(Msg::Add(1)).await.unwrap(); // fills the one place
    let timed_out = tokio::time::timeout(Duration::from_millis(50), a.send(Msg::Add(1000))).await;
    assert!(
        timed_out.is_err(),
        "no room: the send was still waiting when it was dropped"
    );
    gate.notify_one();
    assert_eq!(
        a.ask(Msg::Get).await,
        Ok(1),
        "the abandoned 1000 never arrived"
    );
}

#[tokio::test]
async fn an_actor_can_send_to_itself_through_its_context() {
    struct Echo {
        out: mpsc::UnboundedSender<u32>,
    }
    impl Actor for Echo {
        type Message = u32;
        async fn handle(&mut self, n: u32, ctx: &Context<u32>) {
            let _ = self.out.send(n);
            if n > 0 {
                ctx.myself().try_send(n - 1).unwrap();
            } else {
                ctx.stop();
            }
        }
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let h = spawn(Echo { out: tx }, 4);
    h.addr().send(3).await.unwrap();
    assert_eq!(h.join().await, Exit::Stopped);
    let got: Vec<u32> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
    assert_eq!(got, vec![3, 2, 1, 0]);
}

#[test]
fn a_send_error_prints_which_refusal_it_is_without_needing_the_message_to_be_debug() {
    struct Opaque;
    assert_eq!(
        format!("{:?}", SendError::Full(Opaque)),
        "SendError::Full(..)"
    );
    assert_eq!(
        format!("{:?}", SendError::Closed(Opaque)),
        "SendError::Closed(..)"
    );
    let boxed: Box<dyn std::error::Error> = Box::new(SendError::Full(1));
    assert!(boxed.to_string().contains("full"));
}

#[tokio::test]
async fn questions_queued_behind_a_fatal_crash_are_answered_with_an_error_not_left_waiting() {
    // the actor is held up, then crashes for good with two questions behind the crash in its mailbox. They used to stay there for ever (the asker
    // holds the address, the address holds the mailbox), so the askers never heard
    let gate = Arc::new(Notify::new());
    let h = spawn(Counter::default(), 8);
    let a = h.addr();
    a.send(Msg::Wait(Arc::clone(&gate))).await.unwrap();
    a.send(Msg::Crash).await.unwrap();
    let asks: Vec<_> = (0..2)
        .map(|_| {
            let a = a.clone();
            tokio::spawn(async move { a.ask(Msg::Get).await })
        })
        .collect();
    while a.len() < 3 {
        tokio::task::yield_now().await;
    }
    gate.notify_one();
    assert_eq!(h.join().await, Exit::GaveUp);
    for ask in asks {
        let answer = tokio::time::timeout(Duration::from_secs(5), ask)
            .await
            .expect("the asker hears")
            .unwrap();
        assert_eq!(answer, Err(AskError::NoReply));
    }
    assert!(a.is_empty() && a.is_closed());
    assert_eq!(a.ask(Msg::Get).await, Err(AskError::Closed));
}

#[tokio::test(start_paused = true)]
async fn a_mailbox_says_whether_it_is_empty_and_how_many_wait() {
    let h = spawn(Counter::default(), 8);
    let a = h.addr();
    assert!(a.is_empty());
    let gate = Arc::new(Notify::new());
    a.send(Msg::Wait(Arc::clone(&gate))).await.unwrap();
    tokio::task::yield_now().await; // taken: the actor is busy with it
    a.send(Msg::Add(1)).await.unwrap();
    a.send(Msg::Add(1)).await.unwrap();
    assert_eq!((a.len(), a.is_empty()), (2, false));
    gate.notify_one();
    assert_eq!(a.ask(Msg::Get).await, Ok(2));
    assert!(a.is_empty());
}

/// Answers how much time the asker gave it, in ms, after working for as long as the message says.
struct Slow;

impl Actor for Slow {
    type Message = (u64, Reply<Option<u64>>);

    async fn handle(&mut self, (work_ms, reply): Self::Message, _: &Context<Self::Message>) {
        let left = reply
            .remaining()
            .map(|d| u64::try_from(d.as_millis()).expect("small"));
        tokio::time::sleep(Duration::from_millis(work_ms)).await;
        reply.send(left);
    }
}

#[tokio::test(start_paused = true)]
async fn a_question_asked_by_a_deadline_is_given_up_at_it_and_the_actor_can_read_it() {
    use church_actor::AskByError;
    let at = |ms: u64| tokio::time::Instant::now() + Duration::from_millis(ms);
    let h = spawn(Slow, 1);
    let a = h.addr();
    // answered in time: the actor saw how long it had; a plain ask carries no deadline
    assert_eq!(a.ask_by(|r| (10, r), at(100)).await, Ok(Some(100)));
    assert_eq!(a.ask(|r| (0, r)).await, Ok(None));
    // too slow: given up at the deadline, not when the answer comes
    let asked = tokio::time::Instant::now();
    assert_eq!(
        a.ask_by(|r| (500, r), at(100)).await,
        Err(AskByError::TimedOut)
    );
    assert_eq!(asked.elapsed(), Duration::from_millis(100));
    // the actor is still on that question and its mailbox holds one: the next cannot even be queued in time
    let queued = tokio::spawn({
        let a = a.clone();
        async move { a.ask(|r| (0, r)).await }
    });
    while a.is_empty() {
        tokio::task::yield_now().await;
    }
    let asked = tokio::time::Instant::now();
    assert_eq!(
        a.ask_by(|r| (0, r), at(50)).await,
        Err(AskByError::TimedOut)
    );
    assert_eq!(asked.elapsed(), Duration::from_millis(50));
    assert_eq!(queued.await.expect("ran"), Ok(None));
    // a deadline already past: nothing is sent
    let made = AtomicU32::new(0);
    let late = a
        .ask_by(
            |r| {
                made.fetch_add(1, Ordering::SeqCst);
                (0, r)
            },
            tokio::time::Instant::now(),
        )
        .await;
    assert_eq!(
        (late, made.load(Ordering::SeqCst)),
        (Err(AskByError::TimedOut), 0)
    );
    // the other endings are the ones of a plain ask
    a.close();
    assert_eq!(a.ask_by(|r| (0, r), at(100)).await, Err(AskByError::Closed));
    let h = spawn(Counter::default(), 8);
    assert_eq!(
        h.addr().ask_by(Msg::Drop, at(100)).await,
        Err(AskByError::NoReply)
    );
    assert_eq!(
        [
            AskByError::Closed,
            AskByError::NoReply,
            AskByError::TimedOut
        ]
        .map(|e| e.to_string()),
        [
            "the actor is not running",
            "the actor did not answer",
            "the actor did not answer in time"
        ]
    );
}
