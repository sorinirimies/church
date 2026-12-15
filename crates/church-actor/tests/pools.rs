//! Pools, remote pools with failover, a failing-over transport and versioned codecs. Time is paused where it matters, so every number is exact.

use church_actor::{
    Actor, Codec, CodecError, Failover, FailoverError, FnCodec, MemoryNetwork, MemoryTransport,
    MonitorConfig, Node, NodeConfig, NodeId, Pick, Pool, RemoteAskError, RemotePool, Reply,
    SendError, Transport, Versioned, spawn,
};
use church_schedule::Schedule;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};
use tokio::time::Instant;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn id(s: &str) -> NodeId {
    NodeId::new(s)
}

/// A worker: tells which one it is when it gets a message, and can be held up.
struct Worker {
    me: usize,
    out: mpsc::UnboundedSender<(usize, u32)>,
    hold: Option<Arc<Notify>>,
}

impl Actor for Worker {
    type Message = u32;
    async fn handle(&mut self, n: u32, _: &church_actor::Context<u32>) {
        if let Some(h) = &self.hold {
            h.notified().await;
        }
        let _ = self.out.send((self.me, n));
    }
}

fn workers(
    n: usize,
    capacity: usize,
) -> (
    Vec<church_actor::ActorHandle<u32>>,
    mpsc::UnboundedReceiver<(usize, u32)>,
) {
    let (tx, rx) = mpsc::unbounded_channel();
    let hs = (0..n)
        .map(|me| {
            spawn(
                Worker {
                    me,
                    out: tx.clone(),
                    hold: None,
                },
                capacity,
            )
        })
        .collect();
    (hs, rx)
}

async fn drain(rx: &mut mpsc::UnboundedReceiver<(usize, u32)>, n: usize) -> Vec<(usize, u32)> {
    let mut got = Vec::new();
    for _ in 0..n {
        got.push(
            tokio::time::timeout(ms(1_000), rx.recv())
                .await
                .expect("in time")
                .expect("a message"),
        );
    }
    got
}

#[tokio::test(start_paused = true)]
async fn round_robin_gives_each_member_its_turn_and_a_clone_shares_the_turn() {
    let (hs, mut rx) = workers(3, 8);
    let pool = Pool::new(hs.iter().map(|h| h.addr()), Pick::RoundRobin);
    let clone = pool.clone();
    for n in 0..6 {
        if n % 2 == 0 {
            pool.send(n).await.expect("sent")
        } else {
            clone.send(n).await.expect("sent")
        }
    }
    let got = drain(&mut rx, 6).await;
    let mut per: Vec<usize> = (0..3)
        .map(|w| got.iter().filter(|g| g.0 == w).count())
        .collect();
    per.sort_unstable();
    assert_eq!(per, [2, 2, 2], "each got two: {got:?}");
    assert_eq!(pool.size(), (3, 3));
    assert!(format!("{pool:?}").contains("Pool"));
}

#[tokio::test(start_paused = true)]
async fn least_loaded_sends_to_the_one_with_the_shortest_queue_and_skips_the_closed() {
    let (tx, _rx) = mpsc::unbounded_channel();
    let hold = Arc::new(Notify::new());
    // member 0 is stuck on its first message: its queue grows; 1 and 2 are free
    let busy = spawn(
        Worker {
            me: 0,
            out: tx.clone(),
            hold: Some(Arc::clone(&hold)),
        },
        64,
    );
    let free: Vec<_> = (1..3)
        .map(|me| {
            spawn(
                Worker {
                    me,
                    out: tx.clone(),
                    hold: None,
                },
                64,
            )
        })
        .collect();
    let mut addrs = vec![busy.addr()];
    addrs.extend(free.iter().map(|h| h.addr()));
    let pool = Pool::new(addrs, Pick::LeastLoaded);
    for n in 0..10 {
        pool.send(n).await.expect("sent");
        tokio::task::yield_now().await;
    }
    assert!(
        busy.addr().len() <= 2,
        "the stuck member got at most the first two: {}",
        busy.addr().len()
    );
    // a closed member is not chosen
    free[0].addr().close();
    tokio::task::yield_now().await;
    assert_eq!(pool.size(), (3, 2));
    let (closed_before, other_before) = (free[0].addr().sent(), free[1].addr().sent());
    for n in 10..20 {
        pool.send(n).await.expect("sent");
        tokio::task::yield_now().await;
    }
    assert_eq!(
        free[0].addr().sent(),
        closed_before,
        "nothing was sent to the closed member"
    );
    assert!(
        free[1].addr().sent() > other_before,
        "the live free member took the work"
    );
    drop(busy);
}

#[tokio::test(start_paused = true)]
async fn try_send_passes_over_a_full_or_closed_member_and_gives_the_message_back_when_none_can_take_it()
 {
    let (tx, _rx) = mpsc::unbounded_channel();
    let hold = Arc::new(Notify::new());
    let stuck = |me| {
        spawn(
            Worker {
                me,
                out: tx.clone(),
                hold: Some(Arc::clone(&hold)),
            },
            1,
        )
    };
    let (a, b, c) = (stuck(0), stuck(1), stuck(2));
    let pool = Pool::new([a.addr(), b.addr(), c.addr()], Pick::RoundRobin);
    c.addr().close();
    // each live member takes one in the handler and one in the queue: 4 in all, the 5th has no room
    for n in 0..4 {
        pool.try_send(n).expect("room");
        tokio::task::yield_now().await;
    }
    assert!(
        matches!(pool.try_send(99), Err(SendError::Full(99))),
        "full everywhere that is open"
    );
    a.addr().close();
    b.addr().close();
    assert!(
        matches!(pool.try_send(98), Err(SendError::Closed(98))),
        "nothing is running"
    );
    assert!(matches!(pool.send(97).await, Err(SendError::Closed(97))));
    let empty = Pool::<u32>::new([], Pick::RoundRobin);
    assert!(matches!(empty.try_send(1), Err(SendError::Closed(1))));
    assert!(matches!(
        empty.send_keyed(1, 1).await,
        Err(SendError::Closed(1))
    ));
    assert_eq!(empty.size(), (0, 0));
    hold.notify_waiters();
}

#[tokio::test(start_paused = true)]
async fn a_key_always_goes_to_the_same_member_and_does_not_move_when_that_member_is_closed() {
    let (hs, mut rx) = workers(4, 16);
    let pool = Pool::new(hs.iter().map(|h| h.addr()), Pick::RoundRobin);
    for round in 0..3 {
        for key in 0..8u64 {
            pool.send_keyed(key, u32::try_from(key).expect("small") + round * 100)
                .await
                .expect("sent");
        }
    }
    let got = drain(&mut rx, 24).await;
    for key in 0..8u32 {
        let owners: std::collections::BTreeSet<usize> = got
            .iter()
            .filter(|g| g.1 % 100 == key)
            .map(|g| g.0)
            .collect();
        assert_eq!(
            owners.len(),
            1,
            "key {key} was handled by one member: {owners:?}"
        );
        assert_eq!(
            owners.into_iter().next(),
            Some(usize::try_from(u64::from(key) % 4).expect("small"))
        );
    }
    // the member of key 1 is closed: that key fails, and is not given to another
    hs[1].addr().close();
    assert!(matches!(
        pool.send_keyed(1, 1).await,
        Err(SendError::Closed(1))
    ));
    assert!(
        pool.send_keyed(2, 2).await.is_ok(),
        "the other keys are not affected"
    );
}

#[tokio::test(start_paused = true)]
async fn an_ask_goes_to_a_running_member_and_fails_when_none_is() {
    struct Echo(u32);
    impl Actor for Echo {
        type Message = Reply<u32>;
        async fn handle(&mut self, r: Reply<u32>, _: &church_actor::Context<Reply<u32>>) {
            r.send(self.0);
        }
    }
    let hs: Vec<_> = (0..3).map(|i| spawn(Echo(i), 4)).collect();
    let pool = Pool::new(hs.iter().map(|h| h.addr()), Pick::RoundRobin);
    hs[0].addr().close();
    let mut answers = Vec::new();
    for _ in 0..4 {
        answers.push(pool.ask(|r| r).await.expect("answered"));
    }
    assert!(
        answers.iter().all(|a| *a != 0),
        "never the closed one: {answers:?}"
    );
    hs[1].addr().close();
    hs[2].addr().close();
    assert_eq!(pool.ask(|r| r).await, Err(church_actor::AskError::Closed));
}

fn number() -> impl Codec<u32> {
    FnCodec::new(
        |n: &u32| n.to_le_bytes().to_vec(),
        |b: &[u8]| {
            <[u8; 4]>::try_from(b)
                .map(u32::from_le_bytes)
                .map_err(|_| CodecError("not 4 bytes".into()))
        },
    )
}

struct Service {
    me: u32,
    asked: Arc<AtomicU32>,
    answer: bool,
}

impl Actor for Service {
    type Message = (u32, Reply<u32>);
    async fn handle(
        &mut self,
        (n, reply): Self::Message,
        _: &church_actor::Context<Self::Message>,
    ) {
        self.asked.fetch_add(1, Ordering::SeqCst);
        if self.answer {
            reply.send(n * 10 + self.me);
        }
    }
}

struct Site {
    client: Node<MemoryTransport>,
    net: MemoryNetwork,
    asked: Vec<Arc<AtomicU32>>,
    _keep: Vec<Box<dyn std::any::Any + Send>>,
}

fn site(answering: &[bool]) -> Site {
    let net = MemoryNetwork::new();
    let config = || NodeConfig {
        resend: Schedule::constant(ms(20)).take(5),
        ..NodeConfig::default()
    };
    let client = Node::new(id("client"), net.endpoint(&id("client")), config());
    let mut keep: Vec<Box<dyn std::any::Any + Send>> = vec![Box::new(client.start())];
    let mut asked = Vec::new();
    for (i, answer) in answering.iter().enumerate() {
        let name = id(&format!("s{i}"));
        let node = Node::new(name.clone(), net.endpoint(&name), config());
        let count = Arc::new(AtomicU32::new(0));
        let actor = spawn(
            Service {
                me: u32::try_from(i).expect("small"),
                asked: Arc::clone(&count),
                answer: *answer,
            },
            8,
        );
        node.expose_ask("svc", &actor.addr(), number(), number(), |q, r| (q, r));
        keep.push(Box::new(node.start()));
        keep.push(Box::new(actor));
        asked.push(count);
    }
    Site {
        client,
        net,
        asked,
        _keep: keep,
    }
}

fn remote_pool(s: &Site, n: usize) -> RemotePool<MemoryTransport, u32, u32> {
    RemotePool::new(
        (0..n).map(|i| {
            s.client
                .remote_ask(&id(&format!("s{i}")), "svc", number(), number())
        }),
        Pick::RoundRobin,
    )
}

#[tokio::test(start_paused = true)]
async fn a_remote_pool_spreads_questions_and_each_answer_is_the_asked_nodes() {
    let s = site(&[true, true, true]);
    let pool = remote_pool(&s, 3);
    let mut from = Vec::new();
    for _ in 0..6 {
        from.push(pool.ask(&1, ms(500)).await.expect("answered") % 10);
    }
    from.sort_unstable();
    assert_eq!(from, [0, 0, 1, 1, 2, 2], "each node answered twice");
    assert!(format!("{pool:?}").contains("RemotePool"));
}

#[tokio::test(start_paused = true)]
async fn a_member_that_does_not_answer_is_failed_over_from_within_the_one_budget() {
    // s0 takes the question and never answers; s1 answers
    let s = site(&[false, true]);
    let pool = remote_pool(&s, 2);
    let t0 = Instant::now();
    // the first question goes to s0 (round robin), which gives no answer: the actor drops the reply, which the node reports at once
    let r = pool
        .ask(&4, ms(1_000))
        .await
        .expect("the second node answered");
    assert_eq!(r, 41, "answered by s1");
    assert!(
        t0.elapsed() < ms(100),
        "the failure was reported at once and the next member asked: {:?}",
        t0.elapsed()
    );
    assert_eq!(s.asked[0].load(Ordering::SeqCst), 1);
    assert_eq!(s.asked[1].load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_member_that_is_unreachable_is_given_up_on_and_the_next_gets_what_time_is_left() {
    let s = site(&[true, true]);
    let pool = remote_pool(&s, 2);
    s.net.partition(&id("client"), &id("s0"));
    let t0 = Instant::now();
    // s0 is cut off: its question is never acknowledged. The budget is 1 s: it is spent on s0 up to the deadline, so s1 gets nothing... unless the pool asks it sooner
    let r = pool.ask(&4, ms(1_000)).await;
    // the question to s0 goes unacknowledged until its resends run out (5 resends of 20 ms: 120 ms), then s1 is asked with what is left
    assert_eq!(r, Ok(41));
    let took = t0.elapsed();
    assert!(
        took >= ms(100) && took < ms(300),
        "s0 took its resends, then s1 answered: {took:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_refusal_is_not_tried_on_another_node_and_with_no_members_nothing_is_delivered() {
    let s = site(&[true]);
    // a question with a deadline that has passed is Expired, at once, whoever is asked
    let pool = remote_pool(&s, 1);
    assert_eq!(
        pool.ask_by(&1, Instant::now()).await,
        Err(RemoteAskError::Expired)
    );
    let none = RemotePool::<MemoryTransport, u32, u32>::new([], Pick::RoundRobin);
    assert_eq!(
        none.ask(&1, ms(100)).await,
        Err(RemoteAskError::Undelivered)
    );
}

#[tokio::test(start_paused = true)]
async fn a_member_a_monitor_says_is_down_is_not_asked_until_it_is_back() {
    let s = site(&[true, true]);
    let monitor_config = MonitorConfig {
        interval: ms(200),
        timeout: ms(50),
        down_after: 2,
    };
    let pool = remote_pool(&s, 2).monitored(|peer| s.client.monitor(peer, monitor_config));
    // let the monitors learn that both are up, then cut s0 off
    tokio::time::sleep(ms(500)).await;
    s.net.partition(&id("client"), &id("s0"));
    tokio::time::sleep(ms(2_000)).await;
    let before = s.asked[0].load(Ordering::SeqCst);
    let t0 = Instant::now();
    for _ in 0..6 {
        assert_eq!(
            pool.ask(&1, ms(1_000)).await.expect("answered") % 10,
            1,
            "only s1 answers"
        );
    }
    assert!(
        t0.elapsed() < ms(100),
        "s0 was not waited for: {:?}",
        t0.elapsed()
    );
    assert_eq!(
        s.asked[0].load(Ordering::SeqCst),
        before,
        "s0 was not even asked"
    );
    // it comes back, and is asked again
    s.net.heal();
    tokio::time::sleep(ms(2_000)).await;
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..6 {
        seen.insert(pool.ask(&1, ms(1_000)).await.expect("answered") % 10);
    }
    assert_eq!(seen.len(), 2, "both answer again: {seen:?}");
}

#[tokio::test(start_paused = true)]
async fn when_every_member_is_down_they_are_all_tried_rather_than_refusing() {
    let s = site(&[true, true]);
    let monitor_config = MonitorConfig {
        interval: ms(200),
        timeout: ms(50),
        down_after: 2,
    };
    let pool = remote_pool(&s, 2).monitored(|peer| s.client.monitor(peer, monitor_config));
    tokio::time::sleep(ms(500)).await;
    s.net.partition(&id("client"), &id("s0"));
    s.net.partition(&id("client"), &id("s1"));
    tokio::time::sleep(ms(2_000)).await;
    s.net.heal();
    // both are marked down, but the network has mended: the question is tried anyway, and answered
    let r = pool.ask(&2, ms(1_000)).await;
    assert!(r.is_ok(), "{r:?}");
}

/// A transport that fails when told to, around the in-memory one.
struct Switch {
    inner: MemoryTransport,
    up: Arc<std::sync::atomic::AtomicBool>,
    sent: Arc<AtomicU32>,
}

#[derive(Debug)]
struct Down;

impl std::fmt::Display for Down {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("link down")
    }
}

impl std::error::Error for Down {}

impl Transport for Switch {
    type Error = Down;
    async fn send(&self, to: &NodeId, frame: Vec<u8>) -> Result<(), Down> {
        if !self.up.load(Ordering::SeqCst) {
            return Err(Down);
        }
        self.sent.fetch_add(1, Ordering::SeqCst);
        self.inner.send(to, frame).await.map_err(|_| Down)
    }
    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, Down> {
        if !self.up.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.inner.receive().await.map_err(|_| Down)
    }
}

fn switch(
    net: &MemoryNetwork,
    name: &str,
) -> (Switch, Arc<std::sync::atomic::AtomicBool>, Arc<AtomicU32>) {
    let up = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let sent = Arc::new(AtomicU32::new(0));
    (
        Switch {
            inner: net.endpoint(&id(name)),
            up: Arc::clone(&up),
            sent: Arc::clone(&sent),
        },
        up,
        sent,
    )
}

#[tokio::test(start_paused = true)]
async fn a_failover_transport_falls_back_to_the_second_and_goes_back_when_the_sticky_time_is_over()
{
    // two networks: "fast" and "slow"; the receiver listens on both
    let (fast, slow) = (MemoryNetwork::new(), MemoryNetwork::new());
    let (a1, a1_up, a1_sent) = switch(&fast, "a");
    let (a2, _a2_up, a2_sent) = switch(&slow, "a");
    let (b1, _, _) = switch(&fast, "b");
    let (b2, _, _) = switch(&slow, "b");
    let sender = Failover::new(a1, a2, ms(1_000));
    let receiver = Failover::new(b1, b2, ms(1_000));
    sender
        .send(&id("b"), vec![1])
        .await
        .expect("by the primary");
    assert_eq!(
        receiver.receive().await.expect("a frame"),
        Some((id("a"), vec![1]))
    );
    assert_eq!(
        (
            a1_sent.load(Ordering::SeqCst),
            a2_sent.load(Ordering::SeqCst),
            sender.failed_over()
        ),
        (1, 0, 0)
    );
    // the primary link goes down: the next frame goes by the secondary, and it arrives
    a1_up.store(false, Ordering::SeqCst);
    sender
        .send(&id("b"), vec![2])
        .await
        .expect("by the secondary");
    assert_eq!(
        receiver.receive().await.expect("a frame"),
        Some((id("a"), vec![2]))
    );
    assert_eq!(sender.failed_over(), 1);
    // the primary is back, but the secondary goes first for the sticky time: the dead link is not tried on every frame
    a1_up.store(true, Ordering::SeqCst);
    sender.send(&id("b"), vec![3]).await.expect("sent");
    assert_eq!(
        (
            a1_sent.load(Ordering::SeqCst),
            a2_sent.load(Ordering::SeqCst)
        ),
        (1, 2),
        "still by the secondary"
    );
    assert_eq!(
        receiver.receive().await.expect("a frame").map(|f| f.1),
        Some(vec![3])
    );
    tokio::time::sleep(ms(1_001)).await;
    sender.send(&id("b"), vec![4]).await.expect("sent");
    assert_eq!(
        a1_sent.load(Ordering::SeqCst),
        2,
        "the primary again, after the sticky time"
    );
    assert!(format!("{sender:?}").contains("Failover"));
}

#[tokio::test(start_paused = true)]
async fn a_failover_that_fails_both_ways_says_both_and_a_receive_ends_only_when_both_have() {
    let net = MemoryNetwork::new();
    let (a1, a1_up, _) = switch(&net, "a1");
    let (a2, a2_up, _) = switch(&net, "a2");
    let f = Failover::new(a1, a2, Duration::ZERO);
    a1_up.store(false, Ordering::SeqCst);
    a2_up.store(false, Ordering::SeqCst);
    let err = f.send(&id("x"), vec![1]).await.expect_err("both are down");
    assert!(matches!(err, FailoverError::Both(Down, Down)));
    assert_eq!(
        err.to_string(),
        "both transports failed: link down; link down"
    );
    assert_eq!(
        FailoverError::<Down, Down>::Primary(Down).to_string(),
        "primary transport: link down"
    );
    assert_eq!(
        FailoverError::<Down, Down>::Secondary(Down).to_string(),
        "secondary transport: link down"
    );
    // with a zero sticky time the primary is tried first every time: a recovered primary is used at once
    a1_up.store(true, Ordering::SeqCst);
    f.send(&id("x"), vec![2]).await.expect("by the primary");
    assert_eq!(f.failed_over(), 0);
    // the secondary being down while the primary is up is not an error for a send
    a2_up.store(false, Ordering::SeqCst);
    f.send(&id("x"), vec![3]).await.expect("by the primary");
}

#[test]
fn a_versioned_codec_writes_the_current_version_reads_older_ones_and_refuses_the_rest() {
    let current = FnCodec::new(
        |m: &(String, u8)| format!("{}:{}", m.0, m.1).into_bytes(),
        |b: &[u8]| {
            let s = String::from_utf8_lossy(b);
            let (name, age) = s
                .split_once(':')
                .ok_or_else(|| CodecError("no age".into()))?;
            Ok((
                name.to_string(),
                age.parse().map_err(|_| CodecError("age".into()))?,
            ))
        },
    );
    let codec = Versioned::new(3, current)
        .older(2, |b| Ok((String::from_utf8_lossy(b).into_owned(), 1)))
        .older(1, |b| Ok((String::from_utf8_lossy(b).into_owned(), 0)))
        // registering a version again replaces it
        .older(1, |b| Ok((String::from_utf8_lossy(b).into_owned(), 9)));
    let bytes = codec.encode(&("ann".to_string(), 30));
    assert_eq!(bytes[0], 3);
    assert_eq!(
        codec.decode(&bytes).expect("current"),
        ("ann".to_string(), 30)
    );
    assert_eq!(codec.decode(&[2, b'b']).expect("v2"), ("b".to_string(), 1));
    assert_eq!(codec.decode(&[1, b'c']).expect("v1"), ("c".to_string(), 9));
    assert!(
        codec
            .decode(&[9, b'x'])
            .expect_err("unknown")
            .0
            .contains("version 9")
    );
    assert!(
        codec
            .decode(&[])
            .expect_err("empty")
            .0
            .contains("no version")
    );
    // what a version reads wrongly is that version's error, not a guess
    assert!(codec.decode(&[3, b'n', b'o']).is_err());
    assert!(format!("{codec:?}").contains("Versioned"));
}

#[tokio::test(start_paused = true)]
async fn nodes_of_two_versions_talk_through_a_versioned_codec() {
    // a new node writes version 2 (name and a count), an old one wrote version 1 (the name only): the new node reads both
    let codec = |version_written: u8| {
        Versioned::new(
            version_written,
            FnCodec::new(
                move |m: &(String, u32)| {
                    if version_written == 2 {
                        format!("{}:{}", m.0, m.1).into_bytes()
                    } else {
                        m.0.clone().into_bytes()
                    }
                },
                move |b: &[u8]| {
                    let s = String::from_utf8_lossy(b);
                    if version_written == 2 {
                        let (n, c) = s
                            .split_once(':')
                            .ok_or_else(|| CodecError("count".into()))?;
                        Ok((
                            n.to_string(),
                            c.parse().map_err(|_| CodecError("count".into()))?,
                        ))
                    } else {
                        Ok((s.into_owned(), 0))
                    }
                },
            ),
        )
        .older(1, |b| Ok((String::from_utf8_lossy(b).into_owned(), 0)))
    };
    let net = MemoryNetwork::new();
    let config = || NodeConfig {
        resend: Schedule::constant(ms(20)).take(5),
        ..NodeConfig::default()
    };
    let (old, new) = (
        Node::new(id("old"), net.endpoint(&id("old")), config()),
        Node::new(id("new"), net.endpoint(&id("new")), config()),
    );
    let (tx, mut rx) = mpsc::unbounded_channel::<(String, u32)>();
    struct Sink(mpsc::UnboundedSender<(String, u32)>);
    impl Actor for Sink {
        type Message = (String, u32);
        async fn handle(&mut self, m: (String, u32), _: &church_actor::Context<(String, u32)>) {
            let _ = self.0.send(m);
        }
    }
    let actor = spawn(Sink(tx), 8);
    new.expose("people", &actor.addr(), codec(2));
    let _running = (old.start(), new.start());
    // the old node writes version 1: the new one reads it
    old.remote(&id("new"), "people", codec(1))
        .send_confirmed(&("ann".to_string(), 5))
        .await
        .expect("sent");
    assert_eq!(
        rx.recv().await,
        Some(("ann".to_string(), 0)),
        "the count a version-1 message never had is filled in"
    );
    // and a newer node's version-2 message is read as it is
    let newer = Node::new(id("newer"), net.endpoint(&id("newer")), config());
    let _r = newer.start();
    newer
        .remote(&id("new"), "people", codec(2))
        .send_confirmed(&("bob".to_string(), 7))
        .await
        .expect("sent");
    assert_eq!(rx.recv().await, Some(("bob".to_string(), 7)));
}

/// A transport whose receives are written down beforehand: each ends at its time (ms after the start) with its result; after the last, nothing ever comes.
struct Scripted {
    start: Instant,
    receives: std::sync::Mutex<std::collections::VecDeque<(u64, Received)>>,
}

type Received = Result<Option<(NodeId, Vec<u8>)>, Down>;

fn scripted(receives: Vec<(u64, Received)>) -> Scripted {
    Scripted {
        start: Instant::now(),
        receives: std::sync::Mutex::new(receives.into()),
    }
}

impl Transport for Scripted {
    type Error = Down;
    async fn send(&self, _: &NodeId, _: Vec<u8>) -> Result<(), Down> {
        Ok(())
    }
    async fn receive(&self) -> Received {
        // the entry is taken only when its time has come: a receive dropped while it waits loses nothing
        let at = self.receives.lock().expect("a script").front().map(|r| r.0);
        let Some(at) = at else {
            return std::future::pending().await;
        };
        tokio::time::sleep_until(self.start + Duration::from_millis(at)).await;
        let next = self.receives.lock().expect("a script").pop_front();
        next.expect("still there").1
    }
}

#[tokio::test(start_paused = true)]
async fn a_failover_receive_reports_the_errors_of_both_sides_whichever_failed_first() {
    let frame = || (id("x"), vec![7]);
    let receive = |primary, secondary| async {
        tokio::time::timeout(
            Duration::from_secs(60),
            Failover::new(scripted(primary), scripted(secondary), Duration::ZERO).receive(),
        )
        .await
        .expect("an answer, not a wait for ever")
    };
    // both ended in peace: the end
    let ended = receive(vec![(10, Ok(None))], vec![(20, Ok(None))]).await;
    assert!(matches!(ended, Ok(None)));
    // one failed and the other still gives frames: the frame
    let got = receive(vec![(10, Err(Down))], vec![(20, Ok(Some(frame())))]).await;
    assert_eq!(got.expect("a frame"), Some(frame()));
    let got = receive(vec![(20, Ok(Some(frame())))], vec![(10, Err(Down))]).await;
    assert_eq!(got.expect("a frame"), Some(frame()));
    // one failed and the other ended: the error of the one that failed, whichever it was
    let err = receive(vec![(10, Err(Down))], vec![(20, Ok(None))]).await;
    assert!(matches!(err, Err(FailoverError::Primary(Down))));
    let err = receive(vec![(20, Err(Down))], vec![(10, Ok(None))]).await;
    assert!(matches!(err, Err(FailoverError::Primary(Down))));
    let err = receive(vec![(20, Ok(None))], vec![(10, Err(Down))]).await;
    assert!(matches!(err, Err(FailoverError::Secondary(Down))));
    let err = receive(vec![(10, Ok(None))], vec![(20, Err(Down))]).await;
    assert!(matches!(err, Err(FailoverError::Secondary(Down))));
    // both failed: both errors, in either order
    let err = receive(vec![(10, Err(Down))], vec![(20, Err(Down))]).await;
    assert!(matches!(err, Err(FailoverError::Both(Down, Down))));
    let err = receive(vec![(20, Err(Down))], vec![(10, Err(Down))]).await;
    assert!(matches!(err, Err(FailoverError::Both(Down, Down))));
}

#[tokio::test(start_paused = true)]
async fn during_the_sticky_time_a_failed_secondary_falls_back_to_the_primary() {
    let net = MemoryNetwork::new();
    let (a1, a1_up, a1_sent) = switch(&net, "a1");
    let (a2, a2_up, a2_sent) = switch(&net, "a2");
    let _receiver = net.endpoint(&id("b"));
    let f = Failover::new(a1, a2, Duration::from_secs(1));
    // the primary fails once: the secondary goes first from now on
    a1_up.store(false, Ordering::SeqCst);
    f.send(&id("b"), vec![1]).await.expect("by the secondary");
    assert_eq!(f.failed_over(), 1);
    // now the secondary is the one that is down and the primary is back: the frame goes by the primary, inside the sticky time
    a1_up.store(true, Ordering::SeqCst);
    a2_up.store(false, Ordering::SeqCst);
    f.send(&id("b"), vec![2]).await.expect("by the primary");
    assert_eq!(
        (
            a1_sent.load(Ordering::SeqCst),
            a2_sent.load(Ordering::SeqCst),
            f.failed_over()
        ),
        (1, 1, 1)
    );
    // and with both down it is both, in the order primary, secondary
    a1_up.store(false, Ordering::SeqCst);
    let err = f.send(&id("b"), vec![3]).await.expect_err("both are down");
    assert!(matches!(err, FailoverError::Both(Down, Down)));
}
