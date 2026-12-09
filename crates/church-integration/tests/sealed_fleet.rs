//! Sealed actors through a real MQTT broker: a hub asks workers on other nodes, every frame is sealed per pair of nodes (`church-seal` under
//! `church-actor`), and someone listening to everything on the broker reads nothing. A worker that restarts is reached again, and keys are changed
//! while the fleet keeps talking.

use church_actor::mqtt_client::{ConnectOptions, MqttClient, MqttVersion, QoS};
use church_actor::{
    Actor, Codec, CodecError, Context, FnCodec, Identity, MqttTransport, Node, NodeConfig, NodeId,
    PublicIdentity, Reply, Sealed, spawn,
};
use church_schedule::Schedule;
use mqtt_broker::{MqttBroker, MqttBrokerConfig};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn text() -> impl Codec<String> {
    FnCodec::new(
        |s: &String| s.as_bytes().to_vec(),
        |b: &[u8]| String::from_utf8(b.to_vec()).map_err(|e| CodecError(e.to_string())),
    )
}

/// A worker: answers "<its name> did <the job>".
struct Worker(String);

impl Actor for Worker {
    type Message = (String, Reply<String>);
    async fn handle(&mut self, (job, reply): Self::Message, _: &Context<Self::Message>) {
        reply.send(format!("{} did {job}", self.0));
    }
}

fn config() -> NodeConfig {
    NodeConfig {
        resend: Schedule::constant(Duration::from_millis(200)).take(50),
        ..NodeConfig::default()
    }
}

/// A node name nobody else is using on this broker.
fn unique(prefix: &str) -> NodeId {
    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    NodeId::new(&format!("{prefix}-{n}"))
}

type SealedMqtt = Arc<Sealed<MqttTransport>>;

/// A node on the broker, sealed with `identity`, trusting `peers`.
fn sealed_node(
    id: &NodeId,
    port: u16,
    identity: Identity,
    peers: &[(&NodeId, &PublicIdentity)],
) -> (Node<SealedMqtt>, SealedMqtt) {
    let sealed = Arc::new(Sealed::new(
        MqttTransport::connect(id, "127.0.0.1", port),
        id,
        identity,
    ));
    for (peer, public) in peers {
        assert!(sealed.trust(peer, public));
    }
    (Node::new(id.clone(), Arc::clone(&sealed), config()), sealed)
}

/// Everything published on the broker, as someone subscribed to `#` sees it.
async fn eavesdrop(
    port: u16,
) -> (
    Arc<MqttClient>,
    Arc<Mutex<Vec<Vec<u8>>>>,
    tokio::task::JoinHandle<()>,
) {
    let client = Arc::new(MqttClient::new(ConnectOptions::new(
        "127.0.0.1",
        port,
        "eavesdropper".to_string(),
        MqttVersion::V5,
    )));
    client.enable_message_queue(100_000);
    client.connect().await.expect("the eavesdropper connects");
    client
        .subscribe("#".to_string(), QoS::AtMostOnce)
        .await
        .expect("subscribed to everything");
    let seen: Arc<Mutex<Vec<Vec<u8>>>> = Arc::default();
    let (c, log) = (Arc::clone(&client), Arc::clone(&seen));
    let task = tokio::spawn(async move {
        loop {
            if let Some(m) = c.next_message(100).await {
                log.lock().expect("the log").push(m.payload);
            }
        }
    });
    (client, seen, task)
}

async fn ask(hub: &Node<SealedMqtt>, worker: &NodeId, job: &str) -> String {
    hub.remote_ask(worker, "work", text(), text())
        .ask(&job.to_string(), Duration::from_secs(30))
        .await
        .expect("an answer")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sealed_fleet_talks_through_a_broker_that_learns_nothing() {
    let broker = MqttBroker::new(MqttBrokerConfig::new("127.0.0.1", 0));
    broker.start().await.expect("the broker starts");
    let port = broker.bound_port().expect("a port");
    let (_listener, seen, listening) = eavesdrop(port).await;

    let hub_id = unique("hub");
    let workers: Vec<NodeId> = (0..3).map(|i| unique(&format!("worker{i}"))).collect();
    let hub_identity = Identity::generate();
    let hub_public = hub_identity.public();
    let worker_seeds: Vec<[u8; 96]> = workers
        .iter()
        .map(|_| Identity::generate().secret_bytes())
        .collect();
    let worker_publics: Vec<PublicIdentity> = worker_seeds
        .iter()
        .map(|s| Identity::from_secret_bytes(s).public())
        .collect();

    let start_worker = |i: usize| {
        let (node, sealed) = sealed_node(
            &workers[i],
            port,
            Identity::from_secret_bytes(&worker_seeds[i]),
            &[(&hub_id, &hub_public)],
        );
        let actor = spawn(Worker(format!("worker{i}")), 16);
        node.expose_ask("work", &actor.addr(), text(), text(), |job, reply| {
            (job, reply)
        });
        let running = node.start();
        (node, sealed, actor, running)
    };
    let mut running: Vec<_> = (0..workers.len()).map(start_worker).collect();
    let trusted: Vec<(&NodeId, &PublicIdentity)> = workers.iter().zip(&worker_publics).collect();
    let (hub, hub_sealed) = sealed_node(&hub_id, port, hub_identity, &trusted);
    let _hub_running = hub.start();

    // every worker, a few jobs each
    for round in 0..3 {
        for (i, w) in workers.iter().enumerate() {
            let job = format!("the secret job {round}");
            assert_eq!(ask(&hub, w, &job).await, format!("worker{i} did {job}"));
        }
    }

    // keys are changed with one worker while the hub keeps asking it
    hub_sealed.rekey(&workers[0]).await.expect("a hello sent");
    for n in 0..3 {
        let job = format!("the secret job during a rekey {n}");
        assert_eq!(
            ask(&hub, &workers[0], &job).await,
            format!("worker0 did {job}")
        );
    }

    // a worker restarts: same identity, nothing remembered. The hub reaches it again without being told
    drop(running.remove(1));
    tokio::time::sleep(Duration::from_millis(300)).await;
    running.insert(1, start_worker(1));
    let job = "the secret job after a restart".to_string();
    assert_eq!(
        ask(&hub, &workers[1], &job).await,
        format!("worker1 did {job}")
    );

    // what the broker carried: plenty, and none of it readable
    listening.abort();
    let payloads = seen.lock().expect("the log").clone();
    assert!(
        payloads.len() > 30,
        "the eavesdropper heard {} frames",
        payloads.len()
    );
    for p in &payloads {
        let shown = String::from_utf8_lossy(p);
        assert!(
            !shown.contains("secret") && !shown.contains("did") && !shown.contains("work\u{0}"),
            "a frame on the broker shows its contents"
        );
    }
    // and the hub refused nothing that came from its workers
    assert!(hub.stats().received > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_with_the_right_name_and_the_wrong_identity_gets_nothing_done() {
    let broker = MqttBroker::new(MqttBrokerConfig::new("127.0.0.1", 0));
    broker.start().await.expect("the broker starts");
    let port = broker.bound_port().expect("a port");
    let (hub_id, worker_id) = (unique("hub"), unique("worker"));
    let (hub_identity, worker_identity) = (Identity::generate(), Identity::generate());
    let (hub_public, worker_public) = (hub_identity.public(), worker_identity.public());

    let (worker, _) = sealed_node(&worker_id, port, worker_identity, &[(&hub_id, &hub_public)]);
    let jobs: Arc<Mutex<Vec<String>>> = Arc::default();
    struct Recorder(Arc<Mutex<Vec<String>>>);
    impl Actor for Recorder {
        type Message = (String, Reply<String>);
        async fn handle(&mut self, (job, reply): Self::Message, _: &Context<Self::Message>) {
            self.0.lock().expect("the log").push(job.clone());
            reply.send(job);
        }
    }
    let actor = spawn(Recorder(Arc::clone(&jobs)), 16);
    worker.expose_ask("work", &actor.addr(), text(), text(), |job, reply| {
        (job, reply)
    });
    let _worker_running = worker.start();

    // an impostor connects under the hub's name, with an identity of its own
    let (impostor, impostor_sealed) = sealed_node(
        &hub_id,
        port,
        Identity::generate(),
        &[(&worker_id, &worker_public)],
    );
    let _impostor_running = impostor.start();
    let answer = impostor
        .remote_ask(&worker_id, "work", text(), text())
        .ask(&"wipe the disks".to_string(), Duration::from_secs(5))
        .await;
    assert!(answer.is_err(), "the impostor got an answer: {answer:?}");
    assert!(
        jobs.lock().expect("the log").is_empty(),
        "the worker did the impostor's job"
    );
    assert!(impostor_sealed.not_sent() > 0);
}
