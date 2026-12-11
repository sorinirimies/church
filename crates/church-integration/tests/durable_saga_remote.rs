//! A durable saga whose steps are questions to services on other nodes, cut off by a crash at every point and resumed by the next life. What the services did is
//! what the saga says it did: a step in the log is not asked again, the one that was in flight may be (so the services are idempotent), and when a later
//! step is refused, what was done is undone on every node, also when the crash came in the middle of the undoing.
//!
//! The crash is real: after the chosen event every further remote call hangs, and the task is aborted. (A log that only refuses writes would let the saga go on
//! compensating, which a dead process does not.)

use church_actor::{
    Actor, Asker, Codec, CodecError, Context, FnCodec, MemoryNetwork, MemoryTransport, Node,
    NodeConfig, NodeId, Reply, spawn,
};
use church_saga::{DurableSaga, LogEvent, MemoryLog, SagaLog};
use church_schedule::Schedule;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
enum Ask {
    Do(u32),
    Undo(u32),
}

fn ask_codec() -> impl Codec<Ask> {
    FnCodec::new(
        |a: &Ask| match a {
            Ask::Do(n) => [&[0u8][..], &n.to_le_bytes()].concat(),
            Ask::Undo(n) => [&[1u8][..], &n.to_le_bytes()].concat(),
        },
        |b: &[u8]| {
            let n = <[u8; 4]>::try_from(b.get(1..).unwrap_or_default())
                .map(u32::from_le_bytes)
                .map_err(|_| CodecError("not 4 bytes".into()))?;
            match b.first() {
                Some(0) => Ok(Ask::Do(n)),
                Some(1) => Ok(Ask::Undo(n)),
                _ => Err(CodecError("no such question".into())),
            }
        },
    )
}

type Answer = Result<u32, String>;

fn answer_codec() -> impl Codec<Answer> {
    FnCodec::new(
        |a: &Answer| match a {
            Ok(n) => [&[0u8][..], &n.to_le_bytes()].concat(),
            Err(e) => [&[1u8][..], e.as_bytes()].concat(),
        },
        |b: &[u8]| match b.split_first() {
            Some((0, n)) => <[u8; 4]>::try_from(n)
                .map(|n| Ok(u32::from_le_bytes(n)))
                .map_err(|_| CodecError("not 4 bytes".into())),
            Some((1, e)) => Ok(Err(String::from_utf8_lossy(e).into_owned())),
            _ => Err(CodecError("no such answer".into())),
        },
    )
}

/// What a service did, seen from outside: how often it was asked, and what it holds.
#[derive(Default)]
struct Stats {
    do_asks: AtomicU32,
    undo_asks: AtomicU32,
    held: Mutex<HashSet<u32>>,
}

impl Stats {
    fn held(&self) -> usize {
        self.held.lock().expect("a set").len()
    }
}

struct Service {
    stats: Arc<Stats>,
    refuse: Option<u32>,
}

impl Actor for Service {
    type Message = (Ask, Reply<Answer>);
    async fn handle(&mut self, (ask, reply): Self::Message, _: &Context<Self::Message>) {
        let mut held = self.stats.held.lock().expect("a set");
        let answer = match ask {
            Ask::Do(n) => {
                self.stats.do_asks.fetch_add(1, Ordering::SeqCst);
                if Some(n) == self.refuse {
                    Err(format!("order {n} refused"))
                } else {
                    held.insert(n); // idempotent: a question asked twice changes nothing
                    Ok(u32::try_from(held.len()).expect("small"))
                }
            }
            Ask::Undo(n) => {
                self.stats.undo_asks.fetch_add(1, Ordering::SeqCst);
                held.remove(&n);
                Ok(u32::try_from(held.len()).expect("small"))
            }
        };
        drop(held);
        reply.send(answer);
    }
}

const SERVICES: [&str; 3] = ["stock", "payments", "shipping"];

struct World {
    shop: Node<MemoryTransport>,
    stats: Vec<Arc<Stats>>,
    _keep: Vec<Box<dyn std::any::Any + Send>>,
}

fn world(shipping_refuses: Option<u32>) -> World {
    let net = MemoryNetwork::new();
    let config = || NodeConfig {
        resend: Schedule::constant(Duration::from_millis(20)).take(20),
        ..NodeConfig::default()
    };
    let (mut keep, mut stats): (Vec<Box<dyn std::any::Any + Send>>, Vec<Arc<Stats>>) =
        (Vec::new(), Vec::new());
    for name in SERVICES {
        let id = NodeId::new(name);
        let node = Node::new(id.clone(), net.endpoint(&id), config());
        let s = Arc::new(Stats::default());
        let actor = spawn(
            Service {
                stats: Arc::clone(&s),
                refuse: if name == "shipping" {
                    shipping_refuses
                } else {
                    None
                },
            },
            64,
        );
        node.expose_ask(
            "service",
            &actor.addr(),
            ask_codec(),
            answer_codec(),
            |q, r| (q, r),
        );
        keep.push(Box::new(node.start()));
        keep.push(Box::new(actor));
        stats.push(s);
    }
    let id = NodeId::new("shop");
    let shop = Node::new(id.clone(), net.endpoint(&id), config());
    keep.push(Box::new(shop.start()));
    World {
        shop,
        stats,
        _keep: keep,
    }
}

type Service3 = Asker<MemoryTransport, Ask, Answer>;

/// What a life of the shop has: askers for the services, and whether it is dead (after which no remote call is ever answered).
#[derive(Clone)]
struct Life {
    askers: Vec<Service3>,
    dead: Arc<AtomicBool>,
}

impl Life {
    fn new(world: &World) -> Self {
        Self {
            askers: SERVICES
                .iter()
                .map(|s| {
                    world
                        .shop
                        .remote_ask(&NodeId::new(s), "service", ask_codec(), answer_codec())
                })
                .collect(),
            dead: Arc::default(),
        }
    }

    async fn call(&self, service: usize, ask: Ask) -> Result<u32, String> {
        if self.dead.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        match self.askers[service].ask(&ask, Duration::from_secs(5)).await {
            Ok(answer) => answer,
            Err(e) => Err(e.to_string()),
        }
    }

    fn saga(&self, log: Arc<dyn SagaLog>) -> DurableSaga<'static, u32, u32, String> {
        let step = |life: &Self, service: usize| {
            let (a, u) = (life.clone(), life.clone());
            (
                move |order: u32| async move { a.call(service, Ask::Do(order)).await.map(|_| order) },
                move |order: u32| async move { u.call(service, Ask::Undo(order)).await.map(|_| ()) },
            )
        };
        let (do0, undo0) = step(self, 0);
        let (do1, undo1) = step(self, 1);
        let (do2, undo2) = step(self, 2);
        DurableSaga::start("order-7", log, "stock", do0, undo0)
            .expect("a readable log")
            .then("payments", do1, undo1)
            .then("shipping", do2, undo2)
    }
}

/// A log that is where the process dies: at event number `crash_at` it either refuses the write (the work was done, the record was not) or takes it, and in both
/// cases the process is dead from then on.
struct CrashingLog {
    inner: Arc<MemoryLog>,
    appends: AtomicU32,
    crash_at: u32,
    before_write: bool,
    dead: Arc<AtomicBool>,
}

impl SagaLog for CrashingLog {
    fn append(&self, run: &str, event: &LogEvent) -> Result<(), String> {
        if self.dead.load(Ordering::SeqCst) {
            return Err("the process is dead".into());
        }
        if self.appends.fetch_add(1, Ordering::SeqCst) == self.crash_at {
            self.dead.store(true, Ordering::SeqCst);
            if self.before_write {
                return Err("the process died before the write".into());
            }
        }
        self.inner.append(run, event)
    }
    fn read(&self, run: &str) -> Result<Vec<LogEvent>, String> {
        self.inner.read(run)
    }
}

fn counts(w: &World) -> Vec<(u32, u32, usize)> {
    w.stats
        .iter()
        .map(|s| {
            (
                s.do_asks.load(Ordering::SeqCst),
                s.undo_asks.load(Ordering::SeqCst),
                s.held(),
            )
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn an_order_cut_off_at_every_event_is_finished_by_the_next_life_without_asking_for_what_is_done()
 {
    for refuses in [None, Some(7)] {
        for before_write in [false, true] {
            for crash_at in 0..7u32 {
                let w = world(refuses);
                let inner = Arc::new(MemoryLog::new());
                let shared: Arc<dyn SagaLog> = inner.clone();
                let life1 = Life::new(&w);
                let log: Arc<dyn SagaLog> = Arc::new(CrashingLog {
                    inner: Arc::clone(&inner),
                    appends: AtomicU32::new(0),
                    crash_at,
                    before_write,
                    dead: Arc::clone(&life1.dead),
                });
                let first = tokio::spawn({
                    let saga = life1.saga(log);
                    async move { saga.run(7).await.map(|o| o.is_success()) }
                });
                tokio::time::sleep(Duration::from_secs(30)).await;
                let finished_alone = first.is_finished();
                first.abort();
                let what =
                    format!("refuse {refuses:?}, before_write {before_write}, crash at {crash_at}");
                let logged: Vec<String> = inner
                    .read("order-7")
                    .expect("read")
                    .iter()
                    .filter_map(|e| match e {
                        LogEvent::Done { step, .. } => Some(step.clone()),
                        _ => None,
                    })
                    .collect();
                let after_first = counts(&w);

                // the next life, with a log that works
                let life2 = Life::new(&w);
                let outcome = life2
                    .saga(Arc::clone(&shared))
                    .run(7)
                    .await
                    .expect("resumes");
                let after_second = counts(&w);

                // a step in the log was never asked for again
                for (i, name) in SERVICES.iter().enumerate() {
                    if logged.iter().any(|s| s == name) {
                        assert_eq!(
                            after_second[i].0, after_first[i].0,
                            "{name} was done and logged, and was asked to do it again ({what})"
                        );
                    }
                    assert!(
                        after_second[i].0 <= 2,
                        "{name} asked more than twice ({what})"
                    );
                }
                match refuses {
                    None => {
                        assert!(outcome.is_success(), "{what}: {outcome:?}");
                        assert_eq!(
                            after_second.iter().map(|c| c.2).collect::<Vec<_>>(),
                            [1, 1, 1],
                            "every service holds the order ({what})"
                        );
                    }
                    Some(_) => {
                        assert_eq!(outcome.failure().expect("fails").step, "shipping", "{what}");
                        assert_eq!(
                            after_second.iter().map(|c| c.2).collect::<Vec<_>>(),
                            [0, 0, 0],
                            "what was done is undone on every node ({what}): {after_second:?}"
                        );
                    }
                }
                // a third life finds everything finished and asks nobody anything
                let third = Life::new(&w)
                    .saga(Arc::clone(&shared))
                    .run(7)
                    .await
                    .expect("resumes");
                assert_eq!(
                    counts(&w),
                    after_second,
                    "a finished order asked nothing ({what})"
                );
                assert_eq!(third.is_success(), outcome.is_success());
                let _ = finished_alone;
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_process_that_dies_after_the_last_event_leaves_nothing_to_do() {
    let w = world(None);
    let inner = Arc::new(MemoryLog::new());
    let life1 = Life::new(&w);
    let log: Arc<dyn SagaLog> = Arc::new(CrashingLog {
        inner: Arc::clone(&inner),
        appends: AtomicU32::new(0),
        crash_at: 2, // the last of the three Done events, written
        before_write: false,
        dead: Arc::clone(&life1.dead),
    });
    let first = tokio::spawn({
        let saga = life1.saga(log);
        async move { saga.run(7).await.map(|o| o.is_success()) }
    });
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(
        first.is_finished(),
        "all three steps were done and written: the run was over"
    );
    let before = counts(&w);
    let outcome = Life::new(&w).saga(inner).run(7).await.expect("resumes");
    assert!(outcome.is_success());
    assert_eq!(counts(&w), before, "nothing was asked");
}
