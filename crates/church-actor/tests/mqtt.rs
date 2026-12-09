//! `MqttTransport` against a real broker. These run when `CHURCH_MQTT_URL` (`host:port`) is set (`just test-mqtt` starts Mosquitto in Docker and sets it) and say so and pass when it
//! is not, because a machine without a broker is not a failure of the code.
#![cfg(feature = "mqtt")]

use church_actor::{
    Actor, Codec, CodecError, Confirmation, Context, MqttTransport, Node, NodeConfig, NodeId, spawn,
};
use church_schedule::Schedule;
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

fn broker() -> Option<(String, u16)> {
    let Ok(url) = std::env::var("CHURCH_MQTT_URL") else {
        eprintln!("skipped: CHURCH_MQTT_URL is not set (run `just test-mqtt`)");
        return None;
    };
    let (host, port) = url.rsplit_once(':').expect("CHURCH_MQTT_URL is host:port");
    Some((host.to_string(), port.parse().expect("a port number")))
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
    let Some((host, port)) = broker() else { return };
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
    let Some((host, port)) = broker() else { return };
    let (ida, idb) = (unique("early-a"), unique("early-b"));
    let a = Node::new(
        ida.clone(),
        MqttTransport::connect(&ida, &host, port),
        config(),
    );
    let _ha = a.start();
    let to_b = a.remote(&idb, "sink", Text);
    to_b.send(&"first".to_string()).await.unwrap(); // nobody is subscribed to b's topic yet: the broker drops it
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
