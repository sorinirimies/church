//! What a message costs: 10 000 messages into one actor from one sender and from eight, next to a tokio `mpsc` channel doing the same work; an `ask`
//! round trip; and 10 000 messages between two nodes over the in-memory network (numbered, acknowledged, de-duplicated).

use church_actor::{
    Actor, CodecError, Context, FnCodec, MemoryNetwork, Node, NodeConfig, NodeId, Reply, spawn,
};
use criterion::Criterion;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const MESSAGES: u64 = 10_000;

enum Msg {
    Add(u64),
    Total(Reply<u64>),
}

#[derive(Default)]
struct Sum(u64, Arc<AtomicU64>);

impl Actor for Sum {
    type Message = Msg;
    async fn handle(&mut self, m: Msg, _: &Context<Msg>) {
        match m {
            Msg::Add(n) => {
                self.0 += n;
                self.1.fetch_add(1, Ordering::Relaxed);
            }
            Msg::Total(reply) => {
                reply.send(self.0);
            }
        }
    }
}

fn delivery_core(c: &mut Criterion) {
    use church_actor::delivery::{Core, CoreConfig, Inbox, Verdict};
    use church_actor::{Frame, Kind};
    use criterion::BatchSize;
    struct Sink;
    impl Inbox for Sink {
        fn accepts(&self, _: &str) -> bool {
            true
        }
        fn deliver(&mut self, _: &NodeId, _: &str, payload: &[u8]) -> Verdict {
            std::hint::black_box(payload);
            Verdict::Delivered
        }
    }
    let mut group = c.benchmark_group("delivery core only");
    for ordered in [false, true] {
        let from = NodeId::new("sender");
        let mut core = Core::new(
            NodeId::new("receiver"),
            1,
            CoreConfig {
                ordered,
                ..CoreConfig::default()
            },
        );
        let mut frame = Frame {
            kind: Kind::Data,
            session: 1,
            seq: 0,
            low: 1,
            actor: "sink".into(),
            payload: vec![7; 1_400],
        };
        group.bench_function(
            if ordered {
                "ordered receive and ACK"
            } else {
                "receive and ACK"
            },
            |b| {
                b.iter_batched(
                    || {
                        frame.seq += 1;
                        frame.encode()
                    },
                    |bytes| {
                        core.on_frame(0, &from, &bytes, &mut Sink);
                        core.poll_transmit().expect("incoming frame acknowledged")
                    },
                    BatchSize::SmallInput,
                );
            },
        );
    }
    group.finish();
}

fn dedupe_persistence(c: &mut Criterion) {
    use church_actor::delivery::{Core, CoreConfig, Inbox, Verdict};
    use church_actor::{DedupeStore, FileDedupeStore, Frame, IncrementalDedupeStore};
    struct Sink;
    impl Inbox for Sink {
        fn accepts(&self, _: &str) -> bool {
            true
        }
        fn deliver(&mut self, _: &NodeId, _: &str, _: &[u8]) -> Verdict {
            Verdict::Delivered
        }
    }
    let dir = std::env::temp_dir().join(format!("church-dedupe-bench-{}", std::process::id()));
    std::fs::create_dir(&dir).expect("fresh benchmark directory");
    let receiver = NodeId::new("receiver");
    let snapshot_store = FileDedupeStore::new(dir.join("full"));
    let store =
        IncrementalDedupeStore::open(dir.join("incremental"), 128).expect("incremental store");
    let mut full = Core::new(receiver.clone(), 1, CoreConfig::default());
    let mut single = Core::new(receiver, 1, CoreConfig::default());
    for i in 0..128 {
        let peer = NodeId::new(&format!("sender-{i}"));
        let bytes = Frame::data(1, 1, "sink", vec![1]).with_low(1).encode();
        full.on_frame(0, &peer, &bytes, &mut Sink);
        let mut seed = Core::new(NodeId::new("receiver"), 1, CoreConfig::default());
        seed.on_frame(0, &peer, &bytes, &mut Sink);
        store
            .save_sender(&peer, &seed.export_dedupe())
            .expect("seed sender");
    }
    let peer = NodeId::new("sender-0");
    let mut group = c.benchmark_group("sync one dedupe update out of 128 senders");
    for incremental in [false, true] {
        let mut seq = 1;
        group.bench_function(
            if incremental {
                "sender record"
            } else {
                "full snapshot"
            },
            |b| {
                b.iter(|| {
                    seq += 1;
                    let core = if incremental { &mut single } else { &mut full };
                    let bytes = Frame::data(1, seq, "sink", vec![1]).with_low(seq).encode();
                    core.on_frame(0, &peer, &bytes, &mut Sink);
                    let _ = core.poll_transmit();
                    let snapshot = core.take_dedupe_if_changed().expect("changed");
                    if incremental {
                        store.save_sender(&peer, &snapshot).expect("sync record");
                    } else {
                        snapshot_store.save(&snapshot).expect("sync snapshot");
                    }
                })
            },
        );
    }
    group.finish();
    drop(store);
    std::fs::remove_dir_all(dir).expect("clean benchmark files");
}

fn bench(c: &mut Criterion) {
    delivery_core(c);
    dedupe_persistence(c);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_time()
        .build()
        .expect("a runtime");
    let mut g = c.benchmark_group("10000 messages");
    g.sample_size(20);

    for senders in [1u64, 8] {
        g.bench_function(format!("actor, {senders} sender(s)"), |b| {
            b.iter(|| {
                rt.block_on(async {
                    let h = spawn(Sum::default(), 1024);
                    let tasks: Vec<_> = (0..senders)
                        .map(|_| {
                            let a = h.addr();
                            tokio::spawn(async move {
                                for n in 0..MESSAGES / senders {
                                    a.send(Msg::Add(n)).await.expect("open");
                                }
                            })
                        })
                        .collect();
                    for t in tasks {
                        t.await.expect("a sender");
                    }
                    // the answer comes after everything before it
                    h.addr().ask(Msg::Total).await.expect("a total")
                })
            });
        });
        g.bench_function(format!("tokio mpsc, {senders} sender(s)"), |b| {
            b.iter(|| {
                rt.block_on(async {
                    let (tx, mut rx) = tokio::sync::mpsc::channel::<u64>(1024);
                    let receiver = tokio::spawn(async move {
                        let mut total = 0u64;
                        while let Some(n) = rx.recv().await {
                            total += n;
                        }
                        total
                    });
                    let tasks: Vec<_> = (0..senders)
                        .map(|_| {
                            let tx = tx.clone();
                            tokio::spawn(async move {
                                for n in 0..MESSAGES / senders {
                                    tx.send(n).await.expect("open");
                                }
                            })
                        })
                        .collect();
                    drop(tx);
                    for t in tasks {
                        t.await.expect("a sender");
                    }
                    receiver.await.expect("the receiver")
                })
            });
        });
    }

    g.bench_function("between two nodes (in-memory network)", |b| {
        let codec = || {
            FnCodec::new(
                |m: &Msg| match m {
                    Msg::Add(n) => n.to_le_bytes().to_vec(),
                    Msg::Total(_) => Vec::new(),
                },
                |b: &[u8]| {
                    <[u8; 8]>::try_from(b)
                        .map(|b| Msg::Add(u64::from_le_bytes(b)))
                        .map_err(|_| CodecError("not 8 bytes".into()))
                },
            )
        };
        b.iter(|| {
            rt.block_on(async {
                let net = MemoryNetwork::new();
                let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
                let a = Node::new(ida.clone(), net.endpoint(&ida), NodeConfig::default());
                let b = Node::new(idb.clone(), net.endpoint(&idb), NodeConfig::default());
                let sum = Sum::default();
                let handled = Arc::clone(&sum.1);
                let actor = spawn(sum, 4096);
                b.expose("sum", &actor.addr(), codec());
                let _running = (a.start(), b.start());
                let to_b = a.remote(&idb, "sum", codec());
                for n in 0..MESSAGES {
                    to_b.send(&Msg::Add(n)).await.expect("open");
                }
                while handled.load(Ordering::Relaxed) < MESSAGES {
                    tokio::task::yield_now().await;
                }
            });
        });
    });
    g.finish();

    c.bench_function("ask round trip", |b| {
        let h = rt.block_on(async { spawn(Sum::default(), 16) });
        let a = h.addr();
        b.iter(|| rt.block_on(a.ask(Msg::Total)).expect("a total"));
    });
}

#[allow(
    missing_docs,
    reason = "criterion_group! generates a public function that cannot carry docs"
)]
mod entry {
    use super::bench;
    criterion::criterion_group!(group, bench);
}

criterion::criterion_main!(entry::group);
