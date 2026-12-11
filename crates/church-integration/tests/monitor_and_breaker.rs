//! A node that goes away, seen two ways at once: by traffic (a circuit breaker around the calls to it) and by probes (a monitor). Both run on one clock (tokio's,
//! paused), so every time here is exact. They agree that the node is gone, and they recover on their own terms: the monitor as soon as a probe is answered, the
//! breaker only after its reset time and a trial call. That the monitor says Up while the breaker still refuses is what the two are for.

use church_actor::{
    Actor, Codec, CodecError, Context, FnCodec, MemoryNetwork, MonitorConfig, Node, NodeConfig,
    NodeId, PeerState, RemoteAskError, Reply, spawn,
};
use church_clock::Clock;
use church_resilience::{CircuitBreaker, CircuitBreakerConfig, CircuitState, Policy, Rejected};
use church_schedule::Schedule;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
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

struct Echo(Arc<AtomicU32>);

impl Actor for Echo {
    type Message = (u32, Reply<u32>);
    async fn handle(&mut self, (n, reply): Self::Message, _: &Context<Self::Message>) {
        self.0.fetch_add(1, Ordering::SeqCst);
        reply.send(n);
    }
}

/// The one clock of the test: tokio's (paused) time since the test began. `system_clock()` is the wall clock and would never move under paused time, so a
/// breaker built on it would never reach its reset time; the node, the monitor and the breaker all read this one instead.
struct TokioClock(Instant);

impl Clock for TokioClock {
    fn now_ms(&self) -> u64 {
        u64::try_from(self.0.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Call {
    Ok,
    TimedOut,
    Refused,
}

type CallLog = Arc<Mutex<Vec<(u64, Call, CircuitState)>>>;

/// One call every 500 ms from `coord` to the echo actor of `peer`, through `breaker`, each written to `log` with the time it ended and the state of the breaker then.
fn spawn_traffic(
    coord: &Node<church_actor::MemoryTransport>,
    peer: &NodeId,
    breaker: &Arc<CircuitBreaker>,
    log: &CallLog,
    t0: Instant,
) -> tokio::task::JoinHandle<()> {
    let (breaker, log, coord, peer) = (
        Arc::clone(breaker),
        Arc::clone(log),
        coord.clone(),
        peer.clone(),
    );
    tokio::spawn(async move {
        let asker = coord.remote_ask(&peer, "echo", number(), number());
        loop {
            tokio::time::sleep(ms(500)).await;
            let result = breaker
                .execute(|| {
                    let asker = asker.clone();
                    async move {
                        match asker.ask(&1, ms(300)).await {
                            Ok(n) => Ok(n),
                            Err(RemoteAskError::TimedOut | RemoteAskError::Undelivered) => {
                                Err(Rejected::TimedOut)
                            }
                            Err(e) => Err(Rejected::Failed(e.to_string())),
                        }
                    }
                })
                .await;
            let call = match result {
                Ok(_) => Call::Ok,
                Err(Rejected::CircuitOpen) => Call::Refused,
                Err(_) => Call::TimedOut,
            };
            let at = u64::try_from(t0.elapsed().as_millis()).expect("small");
            log.lock().expect("a log").push((at, call, breaker.state()));
        }
    })
}

#[tokio::test(start_paused = true)]
async fn traffic_and_probes_agree_a_node_is_gone_and_recover_each_on_its_own_terms() {
    let net = MemoryNetwork::new();
    let config = || NodeConfig {
        resend: Schedule::constant(ms(50)).take(4),
        ..NodeConfig::default()
    };
    let (a, b) = (NodeId::new("coord"), NodeId::new("worker"));
    let (coord, worker) = (
        Node::new(a.clone(), net.endpoint(&a), config()),
        Node::new(b.clone(), net.endpoint(&b), config()),
    );
    let served = Arc::new(AtomicU32::new(0));
    let echo = spawn(Echo(Arc::clone(&served)), 16);
    worker.expose_ask("echo", &echo.addr(), number(), number(), |q, r| (q, r));
    let (_h1, _h2) = (coord.start(), worker.start());

    let breaker = Arc::new(CircuitBreaker::new(
        CircuitBreakerConfig {
            failure_threshold: 2,
            reset_timeout: ms(10_000),
            half_open_success_threshold: 1,
            half_open_max_calls: 1,
        },
        Arc::new(TokioClock(Instant::now())),
    ));
    let mut monitor = coord.monitor(
        &b,
        MonitorConfig {
            interval: ms(1_000),
            timeout: ms(200),
            down_after: 2,
        },
    );

    // the traffic: one call every 500 ms through the breaker, written down with the time it happened
    let t0 = Instant::now();
    let log: CallLog = Arc::default();
    let traffic = spawn_traffic(&coord, &b, &breaker, &log, t0);

    // healthy: the monitor says Up, calls go through, the breaker is closed
    assert_eq!(monitor.changed().await, Some(PeerState::Up));
    tokio::time::sleep(ms(2_000)).await;
    assert!(
        log.lock()
            .expect("a log")
            .iter()
            .all(|c| c.1 == Call::Ok && c.2 == CircuitState::Closed)
    );

    // the node is cut off
    let cut = u64::try_from(t0.elapsed().as_millis()).expect("small");
    net.partition(&a, &b);
    let mut down_at = None;
    while down_at.is_none() {
        let change = tokio::time::timeout(ms(60_000), monitor.changed())
            .await
            .expect("the monitor reports the node down within a minute");
        if change == Some(PeerState::Down) {
            down_at = Some(u64::try_from(t0.elapsed().as_millis()).expect("small"));
        }
    }
    let down_at = down_at.expect("down");
    // the breaker opened by traffic: two timed-out calls in a row
    let opened_at = log
        .lock()
        .expect("a log")
        .iter()
        .find(|c| c.2 == CircuitState::Open)
        .map(|c| c.0)
        .expect("the breaker opened");
    assert!(
        opened_at > cut && opened_at <= down_at,
        "traffic noticed first or together: opened at {opened_at}, monitor down at {down_at}, cut at {cut}"
    );
    // from then on the calls are refused at once, and the node is not asked: what it served does not grow
    let served_when_open = served.load(Ordering::SeqCst);
    let sent_when_open = coord.stats().sent;
    tokio::time::sleep(ms(3_000)).await;
    assert_eq!(served.load(Ordering::SeqCst), served_when_open);
    // only the monitor's probes went out: one a second
    let probes = coord.stats().sent - sent_when_open;
    assert!(
        (2..=4).contains(&probes),
        "3 s of probes at 1 a second: {probes}"
    );
    let refused = log
        .lock()
        .expect("a log")
        .iter()
        .filter(|c| c.1 == Call::Refused)
        .count();
    assert!(refused >= 4, "calls refused while open: {refused}");

    // the node comes back: the monitor sees it at its next probe, the breaker is still open until its reset time has passed
    net.heal();
    let healed = u64::try_from(t0.elapsed().as_millis()).expect("small");
    let back = tokio::time::timeout(ms(60_000), monitor.changed())
        .await
        .expect("the monitor reports the node up again within a minute");
    assert_eq!(back, Some(PeerState::Up));
    let up_at = u64::try_from(t0.elapsed().as_millis()).expect("small");
    assert!(
        up_at - healed <= 1_100,
        "the next probe: {}",
        up_at - healed
    );
    let still_open = breaker.state() == CircuitState::Open && up_at < opened_at + 10_000;
    assert!(
        still_open,
        "the monitor says Up while the breaker still refuses"
    );
    // after the reset time the first call is the trial: it goes through and the breaker closes
    tokio::time::sleep(ms(opened_at + 10_000 + 1_000 - up_at)).await;
    assert_eq!(breaker.state(), CircuitState::Closed);
    let last = log.lock().expect("a log").last().copied().expect("calls");
    assert_eq!(last.1, Call::Ok);
    assert!(
        served.load(Ordering::SeqCst) > served_when_open,
        "asked again"
    );
    traffic.abort();
}
