//! [`MqttTransport`]: nodes that talk through an MQTT broker, on [`stem-mqtt-client`](mqtt_client). Each node subscribes to its own topic `church/<node>/in` and publishes to
//! the topic of the node it sends to. The payload is the sender's name and the frame, so the receiver knows who to acknowledge.
//!
//! Frames go at QoS 0: the node already acknowledges, resends and de-duplicates every message end to end, so a second acknowledgement per frame at the broker would cost a round
//! trip and add nothing. The broker can drop or repeat messages and a connection can break; the transport only moves bytes.
//!
//! The name in the payload is what the sender says it is. On a broker others can reach, wrap the transport in `Sealed` (feature `secure`), and use [`MqttTransport::connect_tls`].

use crate::transport::Transport;
use crate::wire::NodeId;
use mqtt_client::{ConnectOptions, MqttClient, MqttVersion, QoS, TlsOptions};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, mpsc};

/// The MQTT client could not send a frame (not connected just now, or the broker refused it).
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

/// What goes in an MQTT payload: the sender's name (length-prefixed) and the frame. A name that does not fit the 2-byte length is refused: cutting it would make the
/// receiver see another name, mid-character perhaps.
fn wrap(from: &NodeId, frame: &[u8]) -> Result<Vec<u8>, MqttError> {
    let name = from.as_str().as_bytes();
    let len = u16::try_from(name.len())
        .map_err(|_| MqttError("the node name is longer than 65 535 bytes".into()))?;
    let mut out = Vec::with_capacity(2 + name.len() + frame.len());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(name);
    out.extend_from_slice(frame);
    Ok(out)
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
    client: Arc<MqttClient>,
    rx: Mutex<mpsc::Receiver<(NodeId, Vec<u8>)>>,
    pump: tokio::task::JoinHandle<()>,
}

impl MqttTransport {
    /// The options [`connect`](Self::connect) uses for node `id`: MQTT 5, a client id of the node's name, a keep-alive of 10 s. Change what you need (credentials,
    /// TLS) and pass them to [`with_options`](Self::with_options).
    #[must_use]
    pub fn options(id: &NodeId, host: &str, port: u16) -> ConnectOptions {
        let mut options = ConnectOptions::new(host, port, format!("church-{id}"), MqttVersion::V5);
        options.keep_alive_secs = 10;
        options.connect_timeout_secs = 5;
        options
    }

    /// Connect node `id` to the broker at `host:port` over plain TCP. Returns at once; the connection is made (and remade after a break) in the background, and the
    /// node's own topic is subscribed every time it is.
    #[must_use]
    pub fn connect(id: &NodeId, host: &str, port: u16) -> Self {
        Self::with_options(id, Self::options(id, host, port))
    }

    /// [`connect`](Self::connect) over TLS. `TlsOptions::new()` checks the broker's certificate against the system's roots; set a CA of your own, or a client
    /// certificate, on it.
    #[must_use]
    pub fn connect_tls(id: &NodeId, host: &str, port: u16, tls: TlsOptions) -> Self {
        let mut options = Self::options(id, host, port);
        options.tls = Some(tls);
        Self::with_options(id, options)
    }

    /// [`connect`](Self::connect) with options of your own. The client id must be unique per node. Reconnecting is done here: `auto_reconnect` is turned off.
    #[must_use]
    pub fn with_options(id: &NodeId, mut options: ConnectOptions) -> Self {
        options.auto_reconnect = false;
        let client = Arc::new(MqttClient::new(options));
        // what arrives while the node is busy waits here; beyond that the oldest is dropped, and sent again by its sender
        client.enable_message_queue(u32::try_from(INBOX).unwrap_or(u32::MAX));
        let (tx, rx) = mpsc::channel(INBOX);
        let pump = tokio::spawn(pump(Arc::clone(&client), topic(id.as_str()), tx));
        Self {
            me: id.clone(),
            client,
            rx: Mutex::new(rx),
            pump,
        }
    }

    /// Whether the connection to the broker is up just now.
    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.client.is_connected()
    }
}

/// Drive the connection: connect, subscribe to the node's topic, and hand incoming frames to the receiver; when the connection breaks, again after a pause.
async fn pump(client: Arc<MqttClient>, own_topic: String, tx: mpsc::Sender<(NodeId, Vec<u8>)>) {
    loop {
        let subscribed = match client.connect().await {
            Ok(_) => client
                .subscribe(own_topic.clone(), QoS::AtMostOnce)
                .await
                .is_ok(),
            Err(_) => false,
        };
        while subscribed && client.is_connected() {
            if let Some(message) = client.next_message(250).await
                && let Some(item) = unwrap_payload(&message.payload)
                && tx.send(item).await.is_err()
            {
                return; // nobody receives any more
            }
            if tx.is_closed() {
                return;
            }
        }
        let _ = client.disconnect().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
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
        let payload = wrap(&self.me, &frame)?;
        self.client
            .publish(topic(to.as_str()), payload, QoS::AtMostOnce, false)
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
        let w = wrap(&NodeId::new("edge-1"), &[9, 8, 7]).expect("a short name");
        assert_eq!(
            unwrap_payload(&w),
            Some((NodeId::new("edge-1"), vec![9, 8, 7]))
        );
        assert_eq!(
            unwrap_payload(&wrap(&NodeId::new(""), &[]).expect("an empty name")),
            Some((NodeId::new(""), vec![]))
        );
    }

    #[test]
    fn a_name_that_does_not_fit_the_two_byte_length_is_refused_not_cut() {
        let longest = "é".repeat(32_767) + "a";
        assert_eq!(longest.len(), 65_535);
        let w = wrap(&NodeId::new(&longest), &[1]).expect("the longest name that fits");
        assert_eq!(unwrap_payload(&w), Some((NodeId::new(&longest), vec![1])));
        // one byte more, and the cut would fall inside a character
        let too_long = "é".repeat(32_768);
        assert_eq!(too_long.len(), 65_536);
        assert_eq!(
            wrap(&NodeId::new(&too_long), &[1]),
            Err(MqttError(
                "the node name is longer than 65 535 bytes".into()
            ))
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
