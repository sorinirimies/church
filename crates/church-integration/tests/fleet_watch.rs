//! A coordinator watching a fleet over real UDP: its registry actor is supervised with a backoff and survives a crash, a heartbeat timer drives it, a monitor tells it
//! when a worker goes quiet and when it is back, and the worker comes back by starting its node again. Real sockets and real time, with wide margins.

use church_actor::{
    Actor, Context, Crash, MonitorConfig, Node, NodeConfig, NodeId, PeerState, Reply,
    RestartPolicy, Segmented, UdpTransport, spawn_with_policy,
};
use church_schedule::Schedule;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

enum Msg {
    State(NodeId, PeerState),
    Beat,
    Crash,
    Report(Reply<(BTreeMap<String, PeerState>, u32)>),
}

/// The coordinator's registry: who is up, and how many beats of its own timer it has had in this life.
struct Registry {
    peers: BTreeMap<String, PeerState>,
    beats: u32,
}

impl Actor for Registry {
    type Message = Msg;
    async fn handle(&mut self, m: Msg, ctx: &Context<Msg>) {
        match m {
            Msg::State(peer, state) => {
                self.peers.insert(peer.to_string(), state);
            }
            Msg::Beat => {
                self.beats += 1;
                if self.beats == 1 {
                    // the heartbeat is set going from inside the actor, and ends with this life
                    ctx.send_interval(ms(50), || Msg::Beat);
                }
            }
            Msg::Crash => panic!("the registry crashed"),
            Msg::Report(r) => {
                r.send((self.peers.clone(), self.beats));
            }
        }
    }
}

async fn udp_node(name: &str) -> (Arc<UdpTransport>, Node<Segmented<Arc<UdpTransport>>>) {
    let id = NodeId::new(name);
    let udp = Arc::new(
        UdpTransport::bind(id.clone(), "127.0.0.1:0")
            .await
            .expect("a socket"),
    );
    let config = NodeConfig {
        resend: Schedule::constant(ms(50)).take(20),
        ..NodeConfig::default()
    };
    (
        Arc::clone(&udp),
        Node::new(id, Segmented::new(udp, 1_200), config),
    )
}

async fn until(what: &str, mut ok: impl AsyncFnMut() -> bool) {
    for _ in 0..400 {
        if ok().await {
            return;
        }
        tokio::time::sleep(ms(25)).await;
    }
    panic!("never: {what}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_coordinator_sees_a_worker_go_quiet_and_come_back_and_survives_its_own_crash() {
    let (cudp, coordinator) = udp_node("coord").await;
    let (wudp, worker) = udp_node("worker").await;
    cudp.add_peer(
        NodeId::new("worker"),
        wudp.local_addr().expect("an address"),
    );
    wudp.add_peer(NodeId::new("coord"), cudp.local_addr().expect("an address"));
    let _coordinator_task = coordinator.start();
    let mut worker_task = Some(worker.start());

    // the registry, supervised: a short backoff, and a note of every crash
    let crashes: Arc<Mutex<Vec<Crash>>> = Arc::default();
    let seen = Arc::clone(&crashes);
    let lives = Arc::new(AtomicU32::new(0));
    let l = Arc::clone(&lives);
    let registry = spawn_with_policy(
        move || {
            l.fetch_add(1, Ordering::SeqCst);
            Some(Registry {
                peers: BTreeMap::new(),
                beats: 0,
            })
        },
        64,
        RestartPolicy::backoff(Schedule::exponential(ms(20), 2.0).capped(ms(200)))
            .max_restarts(5)
            .within(Duration::from_secs(60))
            .on_crash(move |c| seen.lock().expect("a log").push(c.clone())),
    );
    let addr = registry.addr();
    addr.send(Msg::Beat).await.expect("a beat");

    // a monitor feeds the registry what it learns
    let mut monitor = coordinator.monitor(
        &NodeId::new("worker"),
        MonitorConfig {
            interval: ms(100),
            timeout: ms(60),
            down_after: 2,
        },
    );
    let feed = addr.clone();
    let feeder = tokio::spawn(async move {
        while let Some(state) = monitor.changed().await {
            if feed
                .send(Msg::State(NodeId::new("worker"), state))
                .await
                .is_err()
            {
                return;
            }
        }
    });
    let state_of = |a: church_actor::Addr<Msg>| async move {
        a.ask(Msg::Report)
            .await
            .expect("the registry answers")
            .0
            .get("worker")
            .copied()
    };

    until("the worker is up", async || {
        state_of(addr.clone()).await == Some(PeerState::Up)
    })
    .await;

    // the worker stops: its socket is still there and nobody reads it
    worker_task.take().expect("a task").stop();
    until("the worker is down", async || {
        state_of(addr.clone()).await == Some(PeerState::Down)
    })
    .await;

    // the registry crashes now, while the worker is down: it comes back (empty, after a backoff) and learns nothing new until the state changes
    addr.send(Msg::Crash).await.expect("a crash");
    until("the registry was restarted", async || {
        lives.load(Ordering::SeqCst) == 2 && addr.ask(Msg::Report).await.is_ok()
    })
    .await;
    let (peers, _) = addr.ask(Msg::Report).await.expect("answers");
    assert!(
        peers.is_empty(),
        "a new life has the state of a new life: {peers:?}"
    );
    {
        let crashes = crashes.lock().expect("a log");
        assert_eq!(crashes.len(), 1);
        assert_eq!(crashes[0].reason, "the registry crashed");
        assert_eq!(crashes[0].restart_in, Some(ms(20)));
    }

    // the worker comes back: started again, it answers what was waiting at its socket
    worker_task = Some(worker.start());
    until("the worker is up again", async || {
        state_of(addr.clone()).await == Some(PeerState::Up)
    })
    .await;

    // the first life's heartbeat did not carry over: the new life has had no beat in all this time (it sets its timer going when it is told to)
    let (_, beats) = addr.ask(Msg::Report).await.expect("answers");
    assert_eq!(beats, 0, "a restarted actor has none of the old timers");
    addr.send(Msg::Beat).await.expect("a beat");
    until("the new life's heartbeat is running", async || {
        addr.ask(Msg::Report).await.expect("answers").1 >= 4
    })
    .await;
    drop(worker_task);
    feeder.abort();
}
