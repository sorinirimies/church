//! [`MqttTransport`]: nodes that talk through an MQTT broker. Each node subscribes to its own topic `church/<node>/in` and publishes to the topic of the node it sends to (QoS 1).
//! The payload is the sender's name and the frame, so the receiver knows who to acknowledge. The broker can drop or repeat messages and a connection can break: the node's
//! acknowledgements, resends and de-duplication take care of that, the transport only moves bytes.

use crate::transport::Transport;
use crate::wire::NodeId;
use rumqttc::{AsyncClient, Event, EventLoop, MqttOptions, Packet, QoS};
use std::time::Duration;
use tokio::sync::{Mutex, mpsc};

/// The MQTT client failed to queue a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MqttError(pub String);

impl std::fmt::Display for MqttError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "mqtt: {}", self.0)
    }
}

impl std::error::Error for MqttError {}

/// The topic of a node's inbox. The name is one topic level whatever it contains: `/` would make more levels, and `+` or `#` would make a subscription to it
/// match other nodes' inboxes (a node called `+` would read everyone's messages), so those and `%` are escaped.
fn topic(node: &str) -> String {
    let mut level = String::with_capacity(node.len());
    for c in node.chars() {
        match c {
            '/' | '+' | '#' | '%' | '\0' => level.push_str(&format!("%{:02X}", c as u32)),
            c => level.push(c),
        }
    }
    format!("church/{level}/in")
}

/// Frames received and not yet taken by the node. When it is full the connection is not read, so a flood waits at the broker instead of growing this process.
const INBOX: usize = 1024;

/// What goes in an MQTT payload: the sender's name (length-prefixed) and the frame.
fn wrap(from: &NodeId, frame: &[u8]) -> Vec<u8> {
    let name = from.as_str().as_bytes();
    let name = &name[..name.len().min(usize::from(u16::MAX))];
    let mut out = Vec::with_capacity(2 + name.len() + frame.len());
    out.extend_from_slice(&u16::try_from(name.len()).unwrap_or(u16::MAX).to_le_bytes());
    out.extend_from_slice(name);
    out.extend_from_slice(frame);
    out
}

/// The sender and the frame of an MQTT payload; `None` for a payload that is not one of ours.
fn unwrap_payload(payload: &[u8]) -> Option<(NodeId, Vec<u8>)> {
    let len = usize::from(u16::from_le_bytes([*payload.first()?, *payload.get(1)?]));
    let name = std::str::from_utf8(payload.get(2..2 + len)?).ok()?;
    Some((NodeId::new(name), payload[2 + len..].to_vec()))
}

/// A [`Transport`] over an MQTT broker.
#[derive(Debug)]
pub struct MqttTransport {
    me: NodeId,
    client: AsyncClient,
    rx: Mutex<mpsc::Receiver<(NodeId, Vec<u8>)>>,
    pump: tokio::task::JoinHandle<()>,
}

impl MqttTransport {
    /// Connect node `id` to the broker at `host:port` (plain TCP). Returns at once; the connection is made (and remade after a break) in the background, and the node's own topic is
    /// subscribed every time it is.
    #[must_use]
    pub fn connect(id: &NodeId, host: &str, port: u16) -> Self {
        let mut options = MqttOptions::new(format!("church-{id}"), host, port);
        options.set_keep_alive(Duration::from_secs(10));
        Self::with_options(id, options)
    }

    /// [`connect`](Self::connect) with options of your own (credentials, keep-alive, ...). The client id should be unique per node.
    #[must_use]
    pub fn with_options(id: &NodeId, options: MqttOptions) -> Self {
        let (client, eventloop) = AsyncClient::new(options, 256);
        let (tx, rx) = mpsc::channel(INBOX);
        let pump = tokio::spawn(pump(client.clone(), eventloop, topic(id.as_str()), tx));
        Self {
            me: id.clone(),
            client,
            rx: Mutex::new(rx),
            pump,
        }
    }
}

/// Drive the connection: subscribe after every (re)connect and hand incoming publishes to the receiver. A broken connection is retried after a pause.
async fn pump(
    client: AsyncClient,
    mut eventloop: EventLoop,
    own_topic: String,
    tx: mpsc::Sender<(NodeId, Vec<u8>)>,
) {
    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Packet::ConnAck(_))) => {
                let _ = client.subscribe(own_topic.clone(), QoS::AtLeastOnce).await;
            }
            Ok(Event::Incoming(Packet::Publish(p))) => {
                if let Some(item) = unwrap_payload(&p.payload)
                    && tx.send(item).await.is_err()
                {
                    return; // nobody receives any more
                }
            }
            Ok(_) => {}
            Err(_) => tokio::time::sleep(Duration::from_millis(300)).await,
        }
    }
}

impl Drop for MqttTransport {
    fn drop(&mut self) {
        self.pump.abort();
    }
}

impl Transport for MqttTransport {
    type Error = MqttError;

    async fn send(&self, to: &NodeId, frame: Vec<u8>) -> Result<(), MqttError> {
        self.client
            .publish(
                topic(to.as_str()),
                QoS::AtLeastOnce,
                false,
                wrap(&self.me, &frame),
            )
            .await
            .map_err(|e| MqttError(e.to_string()))
    }

    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, MqttError> {
        Ok(self.rx.lock().await.recv().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_payload_carries_the_sender_and_the_frame() {
        let w = wrap(&NodeId::new("edge-1"), &[9, 8, 7]);
        assert_eq!(
            unwrap_payload(&w),
            Some((NodeId::new("edge-1"), vec![9, 8, 7]))
        );
        assert_eq!(
            unwrap_payload(&wrap(&NodeId::new(""), &[])),
            Some((NodeId::new(""), vec![]))
        );
    }

    #[test]
    fn a_payload_that_is_not_ours_is_ignored_not_a_panic() {
        assert_eq!(unwrap_payload(&[]), None);
        assert_eq!(unwrap_payload(&[5]), None);
        assert_eq!(
            unwrap_payload(&[5, 0, 1, 2]),
            None,
            "the name is longer than what is left"
        );
        assert_eq!(unwrap_payload(&[1, 0, 0xFF]), None, "the name is not text");
    }

    #[test]
    fn the_topic_is_the_nodes_own() {
        assert_eq!(topic("hub"), "church/hub/in");
        // a name cannot reach into other topics or widen a subscription
        assert_eq!(topic("+"), "church/%2B/in");
        assert_eq!(topic("#"), "church/%23/in");
        assert_eq!(topic("a/b"), "church/a%2Fb/in");
        assert_eq!(
            topic("a%2Fb"),
            "church/a%252Fb/in",
            "and two names never share a topic"
        );
        assert_eq!(topic("x\0"), "church/x%00/in");
        assert!(MqttError("x".into()).to_string().contains("mqtt: x"));
    }
}
