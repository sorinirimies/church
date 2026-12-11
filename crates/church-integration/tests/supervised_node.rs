//! Supervised actors behind a real node, used from another node. A coordinator exposes actors that live in a supervision group; a client sends to them over the
//! network. A message that crashes its actor is tried again and then set aside, the group restarts together, and when an actor is given up on and the group
//! escalates, the client learns that what it sends to the dead ones is not delivered, while an actor outside the group goes on answering.

use church_actor::{
    Actor, Codec, CodecError, Confirmation, Context, DeadLetter, Exit, FnCodec, Group, Guard,
    MemoryNetwork, Node, NodeConfig, NodeId, Reply, RestartPolicy, Strategy, spawn,
};
use church_schedule::Schedule;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[derive(Clone, Debug, PartialEq)]
enum Msg {
    Work(u8),
    Poison(u8),
    Crash,
}

fn msg() -> impl Codec<Msg> {
    FnCodec::new(
        |m: &Msg| match m {
            Msg::Work(n) => vec![0, *n],
            Msg::Poison(n) => vec![1, *n],
            Msg::Crash => vec![2, 0],
        },
        |b: &[u8]| match b {
            [0, n] => Ok(Msg::Work(*n)),
            [1, n] => Ok(Msg::Poison(*n)),
            [2, _] => Ok(Msg::Crash),
            _ => Err(CodecError("no such message".into())),
        },
    )
}

/// A member: counts its lives and keeps what it handled in this life.
struct Member {
    done: Arc<Mutex<Vec<u8>>>,
}

fn member(lives: &Arc<AtomicU32>, done: &Arc<Mutex<Vec<u8>>>) -> Option<Member> {
    lives.fetch_add(1, Ordering::SeqCst);
    done.lock().expect("a list").clear();
    Some(Member {
        done: Arc::clone(done),
    })
}

impl Actor for Member {
    type Message = Msg;
    async fn handle(&mut self, m: Msg, _: &Context<Msg>) {
        match m {
            Msg::Work(n) => self.done.lock().expect("a list").push(n),
            Msg::Poison(n) => panic!("cannot handle {n}"),
            Msg::Crash => panic!("crash"),
        }
    }
}

struct Health;

impl Actor for Health {
    type Message = Reply<u8>;
    async fn handle(&mut self, r: Reply<u8>, _: &Context<Reply<u8>>) {
        r.send(1);
    }
}

struct Site {
    client: Node<church_actor::MemoryTransport>,
    coord: Node<church_actor::MemoryTransport>,
    keep: Vec<Box<dyn std::any::Any + Send>>,
}

fn site() -> Site {
    let net = MemoryNetwork::new();
    let config = || NodeConfig {
        resend: Schedule::constant(ms(50)).take(6),
        ..NodeConfig::default()
    };
    let (cid, kid) = (NodeId::new("coord"), NodeId::new("client"));
    let coord = Node::new(cid.clone(), net.endpoint(&cid), config());
    let client = Node::new(kid.clone(), net.endpoint(&kid), config());
    let keep: Vec<Box<dyn std::any::Any + Send>> =
        vec![Box::new(coord.start()), Box::new(client.start())];
    Site {
        client,
        coord,
        keep,
    }
}

async fn send(site: &Site, actor: &str, m: Msg) -> Confirmation {
    site.client
        .remote(&NodeId::new("coord"), actor, msg())
        .send_confirmed(&m)
        .await
        .expect("sent")
}

#[tokio::test(start_paused = true)]
async fn a_poison_message_from_the_network_is_set_aside_and_the_group_restarts_around_it() {
    let mut s = site();
    let group = Group::new(Strategy::OneForAll);
    let (ledger_lives, ledger_done) = (
        Arc::new(AtomicU32::new(0)),
        Arc::<Mutex<Vec<u8>>>::default(),
    );
    let (index_lives, index_done) = (
        Arc::new(AtomicU32::new(0)),
        Arc::<Mutex<Vec<u8>>>::default(),
    );
    let letters: Arc<Mutex<Vec<DeadLetter<Msg>>>> = Arc::default();
    let policy = || RestartPolicy::fixed(10, ms(10));
    let (l, d, seen) = (
        Arc::clone(&ledger_lives),
        Arc::clone(&ledger_done),
        Arc::clone(&letters),
    );
    let ledger = group.spawn_guarded(
        move || member(&l, &d),
        16,
        policy(),
        Guard::new(2).dead_letter(move |letter| seen.lock().expect("a list").push(letter)),
    );
    let (l, d) = (Arc::clone(&index_lives), Arc::clone(&index_done));
    let index = group.spawn(move || member(&l, &d), 16, policy());
    s.coord.expose("ledger", &ledger.addr(), msg());
    s.coord.expose("index", &index.addr(), msg());
    s.keep.push(Box::new(ledger));
    s.keep.push(Box::new(index));

    // all three arrive and are acknowledged, the poison one included: it reached the actor's mailbox, which is what delivery promises
    assert_eq!(
        send(&s, "index", Msg::Work(10)).await,
        Confirmation::Delivered
    );
    assert_eq!(
        send(&s, "ledger", Msg::Work(1)).await,
        Confirmation::Delivered
    );
    assert_eq!(
        send(&s, "ledger", Msg::Poison(2)).await,
        Confirmation::Delivered
    );
    assert_eq!(
        send(&s, "ledger", Msg::Work(3)).await,
        Confirmation::Delivered
    );
    tokio::time::sleep(ms(500)).await;

    // the poison message crashed the ledger twice (two attempts), then was set aside; each crash restarted the index with it
    let letters = letters.lock().expect("a list");
    assert_eq!(letters.len(), 1);
    assert_eq!(
        (&letters[0].message, letters[0].attempts),
        (&Msg::Poison(2), 2)
    );
    assert_eq!(
        ledger_lives.load(Ordering::SeqCst),
        3,
        "the first life and two restarts"
    );
    assert_eq!(
        index_lives.load(Ordering::SeqCst),
        3,
        "restarted with it, each time"
    );
    assert_eq!(
        *ledger_done.lock().expect("a list"),
        [3],
        "what came after the poison one is handled by the last life"
    );
    assert!(
        index_done.lock().expect("a list").is_empty(),
        "the index lost its state with the restarts"
    );
    assert_eq!(group.has_failed(), None);
}

#[tokio::test(start_paused = true)]
async fn when_the_group_escalates_the_client_finds_what_it_sends_to_the_dead_actors_undelivered() {
    let s = site();
    let group = Group::new(Strategy::Escalate);
    let (ledger_lives, ledger_done) = (
        Arc::new(AtomicU32::new(0)),
        Arc::<Mutex<Vec<u8>>>::default(),
    );
    let (index_lives, index_done) = (
        Arc::new(AtomicU32::new(0)),
        Arc::<Mutex<Vec<u8>>>::default(),
    );
    let (l, d) = (Arc::clone(&ledger_lives), Arc::clone(&ledger_done));
    let ledger = group.spawn(move || member(&l, &d), 16, RestartPolicy::fixed(1, ms(10)));
    let (l, d) = (Arc::clone(&index_lives), Arc::clone(&index_done));
    let index = group.spawn(move || member(&l, &d), 16, RestartPolicy::fixed(5, ms(10)));
    // an actor of the coordinator outside the group
    let health = spawn(Health, 4);
    s.coord.expose("ledger", &ledger.addr(), msg());
    s.coord.expose("index", &index.addr(), msg());
    s.coord.expose_ask(
        "health",
        &health.addr(),
        FnCodec::new(|_: &u8| vec![0], |_: &[u8]| Ok(0u8)),
        FnCodec::new(
            |n: &u8| vec![*n],
            |b: &[u8]| b.first().copied().ok_or_else(|| CodecError("empty".into())),
        ),
        |_, r| r,
    );

    // the ledger crashes: restarted once; crashes again: given up on, and the group stops the index with it
    assert_eq!(
        send(&s, "ledger", Msg::Crash).await,
        Confirmation::Delivered
    );
    tokio::time::sleep(ms(100)).await;
    assert_eq!(group.has_failed(), None, "one restart was allowed");
    assert_eq!(
        send(&s, "ledger", Msg::Crash).await,
        Confirmation::Delivered
    );
    let failed = tokio::time::timeout(ms(60_000), group.failed()).await;
    assert_eq!(failed, Ok(0), "the group reports the failure");
    assert_eq!(ledger.join().await, Exit::GaveUp);
    let index_exit = tokio::time::timeout(ms(60_000), index.join()).await;
    assert_eq!(
        index_exit,
        Ok(Exit::Escalated),
        "the index is stopped with it, not left running"
    );

    // the client sends to the actor that is gone: the mailbox is closed, nothing is acknowledged, and after its resends the message is given up on
    let started = tokio::time::Instant::now();
    assert_eq!(
        send(&s, "index", Msg::Work(1)).await,
        Confirmation::Undelivered
    );
    assert!(
        started.elapsed() >= ms(300),
        "the client tried for its whole schedule: {:?}",
        started.elapsed()
    );
    assert!(s.client.stats().undelivered >= 1);
    assert_eq!(s.client.outstanding(), 0, "and holds nothing for it");
    // an actor outside the group is not affected, and answers across the network
    let asked = s
        .client
        .remote_ask(
            &NodeId::new("coord"),
            "health",
            FnCodec::new(|_: &u8| vec![0], |_: &[u8]| Ok(0u8)),
            FnCodec::new(
                |n: &u8| vec![*n],
                |b: &[u8]| b.first().copied().ok_or_else(|| CodecError("empty".into())),
            ),
        )
        .ask(&0, ms(500))
        .await;
    assert_eq!(asked, Ok(1));
}
