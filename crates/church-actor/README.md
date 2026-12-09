# church-actor

Actors, and message passing between nodes: reliable, bounded, and authenticated when you ask for it.

```toml
[dependencies]
church-actor = "0.1"
```

## Actors on one machine

An actor owns its state and handles **one message at a time** from a bounded mailbox, so its state needs no lock. Sending to a full mailbox waits for room (back-pressure);
closing the mailbox lets what is queued finish, and a message is either queued before the close (and handled) or handed back, never lost in between. An actor is **one task**
and its mailbox a channel; the transactional memory ([`church-stm`](../church-stm)) is in the node's books, where several things must change together.

```rust
use church_actor::{Actor, Context, Reply, spawn};

enum Msg { Add(u32), Total(Reply<u32>) }

#[derive(Default)]
struct Counter(u32);

impl Actor for Counter {
    type Message = Msg;
    async fn handle(&mut self, m: Msg, _: &Context<Msg>) {
        match m {
            Msg::Add(n) => self.0 += n,
            Msg::Total(reply) => { reply.send(self.0); }
        }
    }
}

# #[tokio::main(flavor = "current_thread")] async fn main() {
let counter = spawn(Counter::default(), 64);
let addr = counter.addr();
addr.send(Msg::Add(2)).await.unwrap();
addr.send(Msg::Add(3)).await.unwrap();
assert_eq!(addr.ask(Msg::Total).await, Ok(5));
# }
```

`try_send` refuses instead of waiting and hands the message back. `spawn_supervised` starts a new actor (from a factory) after a crash, up to a limit, after a delay; the message
that was being handled is lost, the others stay queued. When an actor is given up on, what is still queued is dropped and whoever asked is told (`AskError::NoReply`)
instead of waiting for ever.

## Actors on other machines

An actor on another node is a `Remote` you `send` to. Both nodes run over a `Transport` (a trait: `send` a frame to a node, `receive` the next one) and a `Codec` turns your message
into bytes (protobuf, JSON, anything). `MemoryNetwork` is an in-process transport that can **lose, duplicate and partition** frames, for tests; `cargo run -p church-actor --example two_nodes`.

`MqttTransport` (feature `mqtt`) moves frames through an MQTT broker (each node subscribes to `church/<node>/in`; QoS 1; tested against Mosquitto with `just test-mqtt`, which a GitHub job runs). Any other
transport is one `impl Transport`.

**What is promised: at-least-once delivery with de-duplication.**

- The sender numbers each message (1, 2, 3, ... per receiving node) and keeps it until the receiver **acknowledges** it, sending it again on a `church-schedule` schedule meanwhile. When the schedule ends the last resend gets one more delay for its
  acknowledgement; then the sender gives up, counts it and calls `on_undelivered`.
- The receiver acknowledges a message once it is **in the actor's mailbox**, and remembers the numbers it has seen, so a message sent twice (a lost ack, a duplicating network) reaches the
  actor once. A restarted sender starts a new (later) session, so its fresh numbering is not mistaken for old repeats, and a late
  frame of its earlier life is ignored.
- What the receiver remembers is **bounded, never at the price of a message**: every frame says which numbers the sender has finished with, and the receiver forgets those. If one
  message is slow and `dedupe_window` later ones are already held, the receiver takes no more from that sender (unacknowledged, so they are resent) until the slow one arrives or
  is given up on. It never guesses that a number it has not seen was seen.
- A full mailbox is **not acknowledged**: the sender backs off and retries, so back-pressure crosses the network. `max_outstanding` bounds what a sender keeps in flight.

**Questions across nodes.** `node.expose_ask("square", &addr, question_codec, answer_codec, Msg::Square)` on one side, `node.remote_ask(&peer, "square", ..)` and
`asker.ask(&7, Duration::from_secs(2)).await` on the other. The question and the answer both travel with the guarantees above: resent until acknowledged, asked once. Every way
it can fail has its own error: `Undelivered`, `NoReply` (the actor dropped the reply or crashed on it; told at once), `TimedOut`, `Undecodable`. An answer is taken only from
the node that was asked, and only for a question of this life of the asker: a third node cannot answer by guessing the question's number.

**What a peer can make a node hold is bounded.** A frame larger than `max_frame_bytes` (1 MiB) is dropped unread; at most `max_senders` (4 096) senders are remembered, so made-up
sender names cannot grow memory; per sender at most `dedupe_window` numbers; `accept_from` drops frames from any node not on a list.

**Who is speaking.** A name on the wire proves nothing by itself. With the `auth` feature, `Authenticated::new(transport, &me, key)` wraps any transport: every frame carries an
HMAC-SHA256 tag over sender, receiver and content, and a frame without a valid one is dropped and counted. That stops forged messages, forged acknowledgements, altered frames and
frames redirected to another node. It is one key for the fleet (any holder can speak in any name), it does not encrypt (use TLS on the transport), and a receiver that has
restarted cannot tell a replayed old frame from a new one.

**MQTT** (feature `mqtt`): a node's name is one topic level whatever it contains (`/`, `+` and `#` are escaped, so a node called `+` does not read everyone's inbox), and what is
received and not yet handled is bounded (a flood waits at the broker).

**Scale, as far as it is tested:** 10 000 actors in one process, and 300 nodes in one process sending to a hub and to each other with nothing lost. Thousands of nodes on a
real network are not tested here.

**What it costs** (`cargo bench -p church-actor`, medians, one machine under other load):

| 10 000 messages | time | per message |
|---|---|---|
| into one actor, 1 sender | 1.2 ms | 0.12 µs |
| the same through a bare tokio `mpsc` | 0.73 ms | 0.07 µs |
| into one actor, 8 senders | 2.1 ms | 0.21 µs |
| the same through a bare tokio `mpsc` | 1.5 ms | 0.15 µs |
| between two nodes, in-memory network (numbered, acknowledged, de-duplicated) | 63 ms | 6.3 µs |

A local `ask` round trip is about 9 µs (a task wake-up each way). The mailbox was a transactional queue at first: 5 times slower with one sender and 18 times with eight,
which is why it is a channel now. Between nodes the cost is the bookkeeping (a task and four small transactions per message); a real network costs more than that.

**What is not promised:** ordering while frames are lost (a message can overtake one that is being resent); survival of a *sender* restart (the outbox is in memory); that a message reported
undelivered did not arrive (only that no acknowledgement did); and it is
not a distributed transaction: nothing here makes two nodes agree. STM is inside one process; between machines this is message passing over a transport you choose.

Checked by tests that drop, duplicate and split the network (a thousand messages through a network that loses and repeats frames arrive once each), and by breaking the de-duplication,
the session check, the finished-numbers report and the last wait on purpose and seeing tests fail. One sender, a full window and a lost frame (the case that used to lose a message while
reporting it delivered) is a test of its own.

MIT OR Apache-2.0.
