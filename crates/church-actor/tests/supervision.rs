//! Supervision beyond one actor: groups (one-for-all, escalate) and the guard against a poison message with its dead letters. Time is paused.

use church_actor::{
    Actor, Context, DeadLetter, Exit, Group, Guard, RestartPolicy, Strategy, spawn_guarded,
    spawn_with_policy,
};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[derive(Clone, Debug, PartialEq)]
enum Msg {
    Work(u32),
    Poison(u32),
    Crash,
}

/// What a member did in its present life: cleared when a life begins, so a restart is seen as lost state.
type Done = Arc<Mutex<Vec<u32>>>;

struct Worker {
    done: Done,
}

fn worker(lives: &Arc<AtomicU32>, done: &Done) -> Option<Worker> {
    lives.fetch_add(1, Ordering::SeqCst);
    done.lock().expect("a list").clear();
    Some(Worker {
        done: Arc::clone(done),
    })
}

impl Actor for Worker {
    type Message = Msg;
    async fn handle(&mut self, m: Msg, _: &Context<Msg>) {
        match m {
            Msg::Work(n) => self.done.lock().expect("a list").push(n),
            Msg::Poison(n) => panic!("cannot handle {n}"),
            Msg::Crash => panic!("crash"),
        }
    }
}

fn done_of(d: &Done) -> Vec<u32> {
    d.lock().expect("a list").clone()
}

type Letters = Arc<Mutex<Vec<DeadLetter<Msg>>>>;

fn dead_letters() -> (Letters, impl Fn(DeadLetter<Msg>) + Send + Sync + 'static) {
    let log: Arc<Mutex<Vec<DeadLetter<Msg>>>> = Arc::default();
    let l = Arc::clone(&log);
    (log, move |d| l.lock().expect("a log").push(d))
}

fn fast(max: u32) -> RestartPolicy {
    RestartPolicy::fixed(max, ms(10))
}

#[tokio::test(start_paused = true)]
async fn a_poison_message_is_tried_the_allowed_number_of_times_then_set_aside_and_the_actor_goes_on()
 {
    let lives = Arc::new(AtomicU32::new(0));
    let (log, hook) = dead_letters();
    let l = Arc::clone(&lives);
    let done = Done::default();
    let d = Arc::clone(&done);
    let h = spawn_guarded(
        move || worker(&l, &d),
        16,
        fast(10),
        Guard::new(3).dead_letter(hook),
    );
    let a = h.addr();
    a.send(Msg::Work(1)).await.unwrap();
    a.send(Msg::Poison(7)).await.unwrap();
    a.send(Msg::Work(2)).await.unwrap();
    tokio::time::sleep(ms(500)).await;
    // handled three times (three crashes: three more lives), then set aside, and the message behind it was handled in the last life
    assert_eq!(lives.load(Ordering::SeqCst), 4);
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!((&log[0].message, log[0].attempts), (&Msg::Poison(7), 3));
    assert_eq!(log[0].reason, "cannot handle 7");
    assert_eq!(
        done_of(&done),
        [2],
        "work 1 was in the first life, which is gone"
    );
}

#[tokio::test(start_paused = true)]
async fn a_message_that_crashes_once_and_then_works_is_handled_by_the_next_life_and_not_set_aside()
{
    // crashes only in its first life
    struct Flaky(Arc<AtomicU32>, u32);
    impl Actor for Flaky {
        type Message = u32;
        async fn handle(&mut self, n: u32, _: &Context<u32>) {
            if self.1 == 1 && n == 5 {
                panic!("first life");
            }
            self.0.fetch_add(n, Ordering::SeqCst);
        }
    }
    let total = Arc::new(AtomicU32::new(0));
    let lives = Arc::new(AtomicU32::new(0));
    let (t, l) = (Arc::clone(&total), Arc::clone(&lives));
    let dead = Arc::new(AtomicU32::new(0));
    let d = Arc::clone(&dead);
    let h = spawn_guarded(
        move || Some(Flaky(Arc::clone(&t), l.fetch_add(1, Ordering::SeqCst) + 1)),
        8,
        fast(5),
        Guard::new(3).dead_letter(move |_| {
            d.fetch_add(1, Ordering::SeqCst);
        }),
    );
    h.addr().send(5).await.unwrap();
    h.addr().send(1).await.unwrap();
    tokio::time::sleep(ms(200)).await;
    assert_eq!(total.load(Ordering::SeqCst), 6, "5 was not lost");
    assert_eq!(dead.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn a_guard_of_one_sets_a_message_aside_at_its_first_crash_and_a_guard_of_zero_is_one() {
    for attempts in [1, 0] {
        let lives = Arc::new(AtomicU32::new(0));
        let (log, hook) = dead_letters();
        let l = Arc::clone(&lives);
        let d = Done::default();
        let h = spawn_guarded(
            move || worker(&l, &d),
            8,
            fast(5),
            Guard::new(attempts).dead_letter(hook),
        );
        h.addr().send(Msg::Poison(1)).await.unwrap();
        tokio::time::sleep(ms(100)).await;
        assert_eq!(lives.load(Ordering::SeqCst), 2);
        assert_eq!(log.lock().unwrap()[0].attempts, 1);
    }
}

#[tokio::test(start_paused = true)]
async fn the_message_being_retried_when_the_actor_is_given_up_on_is_set_aside_too() {
    let lives = Arc::new(AtomicU32::new(0));
    let (log, hook) = dead_letters();
    let l = Arc::clone(&lives);
    let d = Done::default();
    // one restart allowed, three attempts wanted: the actor is given up on after the second crash, with the message still to be retried
    let h = spawn_guarded(
        move || worker(&l, &d),
        8,
        fast(1),
        Guard::new(3).dead_letter(hook),
    );
    h.addr().send(Msg::Poison(9)).await.unwrap();
    assert_eq!(h.join().await, Exit::GaveUp);
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!((&log[0].message, log[0].attempts), (&Msg::Poison(9), 2));
}

#[tokio::test(start_paused = true)]
async fn without_a_guard_the_message_that_crashed_is_lost_as_before() {
    let lives = Arc::new(AtomicU32::new(0));
    let l = Arc::clone(&lives);
    let d = Done::default();
    let h = spawn_with_policy(move || worker(&l, &d), 8, fast(3));
    h.addr().send(Msg::Poison(1)).await.unwrap();
    tokio::time::sleep(ms(100)).await;
    assert_eq!(
        lives.load(Ordering::SeqCst),
        2,
        "one crash, one restart: not redelivered"
    );
}

fn spawn_in(
    g: &Group,
    lives: &Arc<AtomicU32>,
    done: &Done,
    max: u32,
) -> church_actor::ActorHandle<Msg> {
    let (l, d) = (Arc::clone(lives), Arc::clone(done));
    g.spawn(move || worker(&l, &d), 16, fast(max))
}

fn member(g: &Group, max: u32) -> (church_actor::ActorHandle<Msg>, Arc<AtomicU32>, Done) {
    let (lives, done) = (Arc::new(AtomicU32::new(0)), Done::default());
    (spawn_in(g, &lives, &done, max), lives, done)
}

#[tokio::test(start_paused = true)]
async fn one_for_one_restarts_only_the_one_that_crashed() {
    let g = Group::new(Strategy::OneForOne);
    let (a, la, _) = member(&g, 5);
    let (b, lb, db) = member(&g, 5);
    a.addr().send(Msg::Crash).await.unwrap();
    b.addr().send(Msg::Work(1)).await.unwrap();
    tokio::time::sleep(ms(200)).await;
    assert_eq!(
        (la.load(Ordering::SeqCst), lb.load(Ordering::SeqCst)),
        (2, 1)
    );
    assert_eq!(done_of(&db), [1], "the other kept its state");
    assert_eq!(g.has_failed(), None);
}

#[tokio::test(start_paused = true)]
async fn one_for_all_restarts_every_member_when_one_crashes_and_counts_only_the_crash() {
    let g = Group::new(Strategy::OneForAll);
    let members: Vec<_> = (0..3).map(|_| member(&g, 5)).collect();
    members[1].0.addr().send(Msg::Work(1)).await.unwrap();
    members[0].0.addr().send(Msg::Work(2)).await.unwrap();
    tokio::time::sleep(ms(50)).await;
    assert_eq!(
        (done_of(&members[1].2), done_of(&members[0].2)),
        (vec![1], vec![2])
    );
    members[2].0.addr().send(Msg::Crash).await.unwrap();
    tokio::time::sleep(ms(200)).await;
    let counts: Vec<_> = members.iter().map(|m| m.1.load(Ordering::SeqCst)).collect();
    assert_eq!(counts, [2, 2, 2], "all started again, once");
    // the state of the ones that did not crash went with the restart
    assert!(done_of(&members[1].2).is_empty() && done_of(&members[0].2).is_empty());
    // a sibling's restart is not a crash of its own: member 0 has all its 5 restarts, and uses them
    for _ in 0..5 {
        members[0].0.addr().send(Msg::Crash).await.unwrap();
        tokio::time::sleep(ms(100)).await;
    }
    assert_eq!(g.has_failed(), None);
}

#[tokio::test(start_paused = true)]
async fn a_member_that_does_not_crash_keeps_its_mailbox_through_a_group_restart() {
    let g = Group::new(Strategy::OneForAll);
    let (a, _, _) = member(&g, 5);
    let (b, lb, db) = member(&g, 5);
    a.addr().send(Msg::Crash).await.unwrap();
    for n in 1..=3 {
        b.addr().send(Msg::Work(n)).await.unwrap();
    }
    tokio::time::sleep(ms(200)).await;
    assert_eq!(lb.load(Ordering::SeqCst), 2);
    assert!(!b.addr().is_closed(), "still running, same mailbox");
    b.addr().send(Msg::Work(9)).await.unwrap();
    tokio::time::sleep(ms(10)).await;
    assert!(done_of(&db).contains(&9));
}

#[tokio::test(start_paused = true)]
async fn escalate_stops_the_others_when_one_is_given_up_on_and_says_which() {
    let g = Group::new(Strategy::Escalate);
    let members: Vec<_> = (0..3).map(|_| member(&g, 1)).collect();
    // a crash that is restarted is not an escalation
    members[1].0.addr().send(Msg::Crash).await.unwrap();
    tokio::time::sleep(ms(100)).await;
    assert_eq!(g.has_failed(), None);
    assert_eq!(members[1].1.load(Ordering::SeqCst), 2);
    // the second crash of member 1 is one too many
    members[1].0.addr().send(Msg::Crash).await.unwrap();
    assert_eq!(g.failed().await, 1);
    let mut exits = Vec::new();
    for (h, _, _) in members {
        exits.push(h.join().await);
    }
    assert_eq!(exits, [Exit::Escalated, Exit::GaveUp, Exit::Escalated]);
}

#[tokio::test(start_paused = true)]
async fn a_member_waiting_to_restart_is_stopped_by_an_escalation_too() {
    let g = Group::new(Strategy::Escalate);
    let (la, da) = (Arc::new(AtomicU32::new(0)), Done::default());
    let (l, d) = (Arc::clone(&la), Arc::clone(&da));
    // a restarts after a long wait; b has no restarts
    let a = g.spawn(
        move || worker(&l, &d),
        8,
        RestartPolicy::fixed(5, ms(60_000)),
    );
    let (b, _, _) = member(&g, 0);
    a.addr().send(Msg::Crash).await.unwrap();
    tokio::time::sleep(ms(100)).await;
    b.addr().send(Msg::Crash).await.unwrap();
    assert_eq!(b.join().await, Exit::GaveUp);
    assert_eq!(
        a.join().await,
        Exit::Escalated,
        "not left sleeping for a minute"
    );
    assert_eq!(la.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn one_for_one_and_one_for_all_report_a_give_up_but_do_not_stop_the_others() {
    for strategy in [Strategy::OneForOne, Strategy::OneForAll] {
        let g = Group::new(strategy);
        let (a, _, _) = member(&g, 0);
        let (b, _, _) = member(&g, 5);
        a.addr().send(Msg::Crash).await.unwrap();
        assert_eq!(g.failed().await, 0);
        assert_eq!(g.has_failed(), Some(0), "and it stays said");
        assert_eq!(a.join().await, Exit::GaveUp);
        assert!(!b.addr().is_closed());
        assert!(format!("{g:?}").contains("Group"));
    }
}

#[tokio::test(start_paused = true)]
async fn a_group_member_can_have_a_guard_too() {
    let g = Group::new(Strategy::OneForOne);
    let (lives, done) = (Arc::new(AtomicU32::new(0)), Done::default());
    let (log, hook) = dead_letters();
    let (l, d) = (Arc::clone(&lives), Arc::clone(&done));
    let h = g.spawn_guarded(
        move || worker(&l, &d),
        8,
        fast(5),
        Guard::new(2).dead_letter(hook),
    );
    h.addr().send(Msg::Poison(3)).await.unwrap();
    tokio::time::sleep(ms(200)).await;
    assert_eq!(log.lock().unwrap().len(), 1);
    assert_eq!(lives.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn a_factory_that_panics_or_has_no_actor_left_gives_the_actor_up_and_tells_the_group() {
    for panics in [true, false] {
        let g = Group::new(Strategy::Escalate);
        let (lives, done) = (Arc::new(AtomicU32::new(0)), Done::default());
        // the first life is made; a second one cannot be
        let a = g.spawn(
            move || {
                if lives.load(Ordering::SeqCst) == 0 {
                    worker(&lives, &done)
                } else if panics {
                    panic!("no second life")
                } else {
                    None
                }
            },
            8,
            RestartPolicy::fixed(5, ms(10)),
        );
        let (b, _, _) = member(&g, 5);
        let addr = a.addr().clone();
        addr.send(Msg::Crash).await.unwrap();
        let failed = tokio::time::timeout(ms(60_000), g.failed())
            .await
            .expect("the group is told, not left waiting");
        assert_eq!(failed, 0);
        assert_eq!(a.join().await, Exit::GaveUp, "panics: {panics}");
        assert!(addr.is_closed());
        assert_eq!(b.join().await, Exit::Escalated);
    }
}
