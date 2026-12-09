# church-actor

Actors on software transactional memory, and message passing between nodes.

```toml
[dependencies]
church-actor = "0.1"
```

## Actors on one machine

An actor owns its state and handles **one message at a time** from a bounded mailbox, so its state needs no lock. Sending to a full mailbox waits for room (back-pressure);
closing the mailbox lets what is queued finish. The mailbox is a transactional queue ([`church-stm`](../church-stm)), so closing and sending are decided together and a message is
either queued before the close or handed back, never lost in between.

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
that was being handled is lost, the others stay queued.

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

**What is not promised:** ordering while frames are lost (a message can overtake one that is being resent); survival of a *sender* restart (the outbox is in memory); that a message reported
undelivered did not arrive (only that no acknowledgement did); and it is
not a distributed transaction: nothing here makes two nodes agree. STM is inside one process; between machines this is message passing over a transport you choose.

Checked by tests that drop, duplicate and split the network (a thousand messages through a network that loses and repeats frames arrive once each), and by breaking the de-duplication,
the session check, the finished-numbers report and the last wait on purpose and seeing tests fail. One sender, a full window and a lost frame (the case that used to lose a message while
reporting it delivered) is a test of its own.

MIT OR Apache-2.0.
