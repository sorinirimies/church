//! `MqttTransport` against a real broker: `stem-mqtt-broker`, started in this process for each test.
#![cfg(feature = "mqtt")]

use church_actor::mqtt_client;
use church_actor::{
    Actor, Codec, CodecError, Confirmation, Context, MqttTransport, Node, NodeConfig, NodeId, spawn,
};
use church_schedule::Schedule;
use mqtt_broker::{MqttBroker, MqttBrokerConfig};
use std::time::Duration;
use tokio::sync::mpsc;

struct Text;

impl Codec<String> for Text {
    fn encode(&self, m: &String) -> Vec<u8> {
        m.as_bytes().to_vec()
    }

    fn decode(&self, b: &[u8]) -> Result<String, CodecError> {
        String::from_utf8(b.to_vec()).map_err(|e| CodecError(e.to_string()))
    }
}

struct Sink(mpsc::UnboundedSender<String>);

impl Actor for Sink {
    type Message = String;

    async fn handle(&mut self, m: String, _: &Context<String>) {
        let _ = self.0.send(m);
    }
}

/// A broker in this process, on a free port.
async fn broker() -> (MqttBroker, String, u16) {
    let broker = MqttBroker::new(MqttBrokerConfig::new("127.0.0.1", 0));
    broker.start().await.expect("the broker starts");
    let port = broker.bound_port().expect("a port");
    (broker, "127.0.0.1".to_string(), port)
}

fn config() -> NodeConfig {
    NodeConfig {
        resend: Schedule::constant(Duration::from_millis(250)).take(40),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_crosses_the_broker_and_is_acknowledged() {
    let (_broker, host, port) = broker().await;
    let (ida, idb) = (unique("a"), unique("b"));
    let a = Node::new(
        ida.clone(),
        MqttTransport::connect(&ida, &host, port),
        config(),
    );
    let b = Node::new(
        idb.clone(),
        MqttTransport::connect(&idb, &host, port),
        config(),
    );
    let (tx, mut out) = mpsc::unbounded_channel();
    let actor = spawn(Sink(tx), 16);
    b.expose("sink", &actor.addr(), Text);
    let (_ha, _hb) = (a.start(), b.start());
    let to_b = a.remote(&idb, "sink", Text);
    let outcome = tokio::time::timeout(
        Duration::from_secs(20),
        to_b.send_confirmed(&"over mqtt".to_string()),
    )
    .await;
    assert_eq!(outcome.expect("in time"), Ok(Confirmation::Delivered));
    assert_eq!(out.recv().await.as_deref(), Some("over mqtt"));
    assert_eq!(b.stats().received, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_sent_before_the_receiver_is_connected_arrives_through_the_resends() {
    let (_broker, host, port) = broker().await;
    let (ida, idb) = (unique("early-a"), unique("early-b"));
    let a = Node::new(
        ida.clone(),
        MqttTransport::connect(&ida, &host, port),
        config(),
    );
    let _ha = a.start();
    let to_b = a.remote(&idb, "sink", Text);
    to_b.send(&"first".to_string()).await.expect("accepted"); // nobody is subscribed to b's topic yet: the broker drops it (or a is not connected yet: the resends cover both)
    tokio::time::sleep(Duration::from_millis(800)).await;
    let b = Node::new(
        idb.clone(),
        MqttTransport::connect(&idb, &host, port),
        config(),
    );
    let (tx, mut out) = mpsc::unbounded_channel();
    let actor = spawn(Sink(tx), 16);
    b.expose("sink", &actor.addr(), Text);
    let _hb = b.start();
    let got = tokio::time::timeout(Duration::from_secs(20), out.recv())
        .await
        .expect("in time");
    assert_eq!(got.as_deref(), Some("first"));
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(
        out.try_recv().is_err(),
        "once, although it was sent more than once"
    );
    assert_eq!(a.outstanding(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn when_the_broker_goes_away_and_comes_back_the_nodes_find_it_again_and_nothing_is_lost() {
    let (broker, host, port) = broker().await;
    let (ida, idb) = (unique("re-a"), unique("re-b"));
    let transport_a = std::sync::Arc::new(MqttTransport::connect(&ida, &host, port));
    let a = Node::new(ida.clone(), std::sync::Arc::clone(&transport_a), config());
    let b = Node::new(
        idb.clone(),
        MqttTransport::connect(&idb, &host, port),
        config(),
    );
    let (tx, mut out) = mpsc::unbounded_channel();
    let actor = spawn(Sink(tx), 16);
    b.expose("sink", &actor.addr(), Text);
    let (_ha, _hb) = (a.start(), b.start());
    let to_b = a.remote(&idb, "sink", Text);
    let sent = tokio::time::timeout(
        Duration::from_secs(20),
        to_b.send_confirmed(&"before".to_string()),
    )
    .await;
    assert_eq!(sent.expect("in time"), Ok(Confirmation::Delivered));
    assert!(transport_a.is_connected());

    // the broker is gone: what is sent now waits in the node's books
    broker.stop().await.expect("the broker stops");
    drop(broker);
    to_b.send(&"while it was away".to_string())
        .await
        .expect("accepted");
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(
        a.stats().transport_errors > 0,
        "sending without a broker is an error the node counts"
    );

    // a broker on the same port again
    let again = MqttBroker::new(MqttBrokerConfig::new("127.0.0.1", port));
    again.start().await.expect("the broker starts again");
    let mut got = Vec::new();
    while got.len() < 2 {
        got.push(
            tokio::time::timeout(Duration::from_secs(20), out.recv())
                .await
                .expect("in time")
                .expect("open"),
        );
    }
    assert_eq!(got, ["before", "while it was away"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn options_can_be_changed_and_a_broker_that_is_not_there_is_not_fatal() {
    let id = unique("opts");
    let mut options = MqttTransport::options(&id, "127.0.0.1", 1);
    assert_eq!(options.client_id, format!("church-{id}"));
    options.username = Some("someone".into());
    options.auto_reconnect = true; // turned off again: the transport reconnects itself
    let nowhere = MqttTransport::with_options(&id, options);
    assert!(!nowhere.is_connected());
    let refused = church_actor::Transport::send(&nowhere, &unique("x"), vec![1]).await;
    assert!(
        refused
            .expect_err("not connected")
            .to_string()
            .starts_with("mqtt: ")
    );
    // TLS to a port where nobody speaks TLS: no connection, no panic
    let tls = MqttTransport::connect_tls(&id, "127.0.0.1", 1, mqtt_client::TlsOptions::new());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!tls.is_connected());
    assert!(format!("{tls:?}").contains("MqttTransport"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hundred_nodes_each_on_its_own_tcp_connection_reach_a_hub_through_the_broker() {
    const NODES: usize = 100;
    const EACH: usize = 5;
    let (_broker, host, port) = broker().await;
    let hub_id = unique("hub");
    let hub = Node::new(
        hub_id.clone(),
        MqttTransport::connect(&hub_id, &host, port),
        config(),
    );
    let (tx, mut out) = mpsc::unbounded_channel();
    let actor = spawn(Sink(tx), 1024);
    hub.expose("sink", &actor.addr(), Text);
    let _hub_running = hub.start();
    let senders: Vec<_> = (0..NODES)
        .map(|i| {
            let (host, hub_id) = (host.clone(), hub_id.clone());
            tokio::spawn(async move {
                let id = unique(&format!("n{i}"));
                let node = Node::new(
                    id.clone(),
                    MqttTransport::connect(&id, &host, port),
                    config(),
                );
                let _running = node.start();
                let to_hub = node.remote(&hub_id, "sink", Text);
                for n in 0..EACH {
                    let sent = tokio::time::timeout(
                        Duration::from_secs(60),
                        to_hub.send_confirmed(&format!("{i}:{n}")),
                    )
                    .await;
                    assert_eq!(sent.expect("in time"), Ok(Confirmation::Delivered));
                }
            })
        })
        .collect();
    for s in senders {
        s.await.expect("a node");
    }
    let mut got = std::collections::HashSet::new();
    while let Ok(m) = out.try_recv() {
        assert!(got.insert(m), "a message arrived twice");
    }
    assert_eq!(got.len(), NODES * EACH);
}
