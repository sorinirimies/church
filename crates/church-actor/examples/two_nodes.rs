//! Two nodes in one process, on a network that loses the first frame: a greeting still arrives exactly once. Run it with `cargo run -p church-actor --example two_nodes`.

use church_actor::{
    Actor, Codec, CodecError, Confirmation, Context, MemoryNetwork, Node, NodeConfig, NodeId, spawn,
};
use church_schedule::Schedule;
use std::time::Duration;

/// How a `String` goes over the wire: its UTF-8 bytes.
struct Text;

impl Codec<String> for Text {
    fn encode(&self, m: &String) -> Vec<u8> {
        m.as_bytes().to_vec()
    }

    fn decode(&self, bytes: &[u8]) -> Result<String, CodecError> {
        String::from_utf8(bytes.to_vec()).map_err(|e| CodecError(e.to_string()))
    }
}

struct Greeter;

impl Actor for Greeter {
    type Message = String;

    async fn handle(&mut self, name: String, _: &Context<String>) {
        println!("greeter: hello, {name}!");
    }
}

#[tokio::main]
async fn main() {
    let net = MemoryNetwork::new();
    let (edge, hub) = (NodeId::new("edge"), NodeId::new("hub"));
    let config = NodeConfig {
        resend: Schedule::constant(Duration::from_millis(20)).take(20),
        ..NodeConfig::default()
    };
    let edge_node = Node::new(edge.clone(), net.endpoint(&edge), config.clone());
    let hub_node = Node::new(hub.clone(), net.endpoint(&hub), config);

    // the hub runs an actor and exposes it by name
    let greeter = spawn(Greeter, 16);
    hub_node.expose("greeter", &greeter.addr(), Text);
    let _hub = hub_node.start();
    let _edge = edge_node.start();

    // the edge sends to it as if it were local; the network loses the first frame
    let remote = edge_node.remote(&hub, "greeter", Text);
    net.drop_next(1);
    let outcome = remote.send_confirmed(&"world".to_string()).await;
    assert_eq!(outcome, Ok(Confirmation::Delivered));
    println!(
        "delivered after {} resend(s): {:?}",
        edge_node.stats().resent,
        edge_node.stats()
    );
}
