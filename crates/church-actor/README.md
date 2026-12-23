# church-actor

Actors, and message passing between nodes: reliable, ordered when you ask, bounded, and sealed with post-quantum keys.

```sh
cargo add church-actor
```

| Feature | Adds |
|---|---|
| `mqtt` | `MqttTransport`: nodes talk through an MQTT broker ([`stem-mqtt-client`](https://crates.io/crates/stem-mqtt-client)), over TCP or TLS |
| `secure` | `Sealed`: every frame between two nodes goes through a [`church-seal`](../church-seal) channel: an identity per node, hybrid post-quantum keys, a key per frame |
| `auth` | `Authenticated`: one shared key, an HMAC-SHA256 tag on every frame (the light option, when all nodes are yours and the wire is already private) |

Rust 1.90 or newer. `unsafe` is forbidden.

## Actors on one machine

An actor owns its state and handles **one message at a time** from a bounded mailbox, so its state needs no lock.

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

- **Back-pressure:** `send` to a full mailbox waits for room; `try_send` refuses and hands the message back.
- **Questions:** `ask` waits for the answer as long as it takes; `ask_by(make, deadline)` gives up at the deadline, and the actor reads it from the reply.
- **Closing:** what is queued is still handled; a message is either queued before the close or handed back, never lost in between.
- **Supervision:** `spawn_supervised` starts a new actor from a factory after a crash, up to a limit, after a delay. The message being handled is lost, the others stay
  queued. When an actor is given up on, whoever asked it something is told (`AskError::NoReply`) instead of waiting for ever.
- **Restart policies:** `RestartPolicy` is `Supervision` with more: wait as a `Schedule` says (exponential, capped, jittered), count restarts only within a time window (an actor that crashes once a day is never given up on), reset after a healthy life, and an `on_crash` hook that gets what the panic said. `spawn_with_policy(factory, capacity, policy)`.
- **Timers:** inside `handle`, `ctx.send_after(delay, message)` and `ctx.send_interval(period, make)`. They end with the actor's life (a crash cancels them), and a tick that finds a full mailbox is skipped, never queued.
- **Monitors:** `node.monitor(&peer, MonitorConfig::default())` probes a node every second and reports `Up` / `Down` (after 3 failed probes in a row). A partition looks like a crash: the answer is "cannot be told to be up".
- **Groups:** `Group::new(Strategy::OneForAll)` restarts every member when one crashes (for state that only makes sense together); `Strategy::Escalate` stops the others when one is given up on and `group.failed().await` says which, so the failure is passed up to you.
- **Poison messages:** `spawn_guarded(.., Guard::new(3).dead_letter(|d| ..))` hands a message that crashed the actor to the next life, up to 3 times, and then sets it aside as a dead letter instead of crashing every life in turn (the message must be `Clone`, so not one that carries a `Reply`).
- **Journal:** with `sync`, writers that overlap share one disk flush (group commit); a lone writer pays one, as before. On open, small writes of the live records are buffered and flushed before the replacement is synced and renamed.
- **UDP:** `UdpTransport` and `Segmented` (frames larger than a datagram). `Segmented::pacing(16, 1 ms)` lets a 300 kB frame through where back-to-back segments overflow the receiver's buffer and never arrive.
- **Cost:** an actor is one task and its mailbox a channel: about 0.12 µs per message, next to 0.07 µs for a bare tokio `mpsc`.

## Actors on other machines

A `Node` runs over a `Transport` (a trait: send a frame to a node, receive the next one) and a `Codec` turns your message into bytes (protobuf, JSON, anything).
`node.expose("name", &addr, codec)` makes an actor reachable; `node.remote(&peer, "name", codec)` is its address elsewhere.
`cargo run -p church-actor --example two_nodes` shows a greeting that arrives once although the network loses its first frame.

### What is promised

**At-least-once delivery, each message handed to the actor once.**

- The sender numbers each message (1, 2, 3, ... per receiving node), keeps it until the receiver acknowledges it, and sends it again on a
  [`church-schedule`](../church-schedule) schedule meanwhile. When the schedule ends it gives up, counts it and calls `on_undelivered`.
- The receiver acknowledges a message once it is **in the actor's mailbox** and remembers what it has seen, so a message sent twice reaches the actor once.
- A full mailbox is not acknowledged, so back-pressure crosses the network. `max_outstanding` bounds what a sender keeps in flight.
- `send_confirmed` tells you how it ended: `Delivered` or `Undelivered`.

**Shutting down.** `node.drain(wait).await` refuses new sends and waits until what was sent is acknowledged or given up on (it returns how many were left); stop the handle after it.

**Questions across nodes.** `node.expose_ask(..)` on one side, `node.remote_ask(..)` and `asker.ask(&question, wait).await` on the other. Question and answer both travel
with the guarantees above. Each failure has its own error: `Undelivered`, `NoReply`, `TimedOut`, `Undecodable`. An answer is taken only from the node that was asked.

**In order** (`NodeConfig::ordered`). An actor gets each sender's messages in the order they were sent, also when some had to be sent again. Retained frames have an 8 MiB per-sender and 64 MiB per-node budget in addition to the count limit. A full buffer does not block delivery of the next in-order frame; unacknowledged frames follow the sender's retry policy.

**Across a restart** (`NodeConfig::journal`, `FileJournal`, `Node::recover`). A message is written down before it is sent and crossed out when it is delivered or given up
on; the next life of the node sends what is left.

**Log format and older binaries.** `FileJournal` and `DurableMap` write each new record with a flag (`0x80`) on its kind byte and a CRC32C checksum. Records written
by earlier versions (no flag, FNV-1a) are still read. `FileJournal::open` writes what it keeps again in the new format, so an upgraded journal is one an older
binary cannot read; a `DurableMap` file becomes unreadable by an older binary at its first new write or compaction. An older binary reads a flagged record as damage and cuts the
file there. In 0.12.0 the journal rewrites only the readable prefix **without a backup**, losing pending messages; non-strict `DurableMap::open` keeps the discarded suffix in a `.damaged-<time>` file. **Back up independently before upgrading, and never point 0.12.0 at the upgraded files.** Records of the earlier format are not rewritten until a `DurableMap`
compacts or a `FileJournal` is opened. On recovery from torn, damaged or malformed journal records, the current `FileJournal::open` syncs a full `.damaged-<time>` copy before replacing the original; this does not protect against a later rollback.

### What is not promised

- **Exactly-once across a restart.** A message delivered just before a stop, or resent while the receiver restarts, can arrive twice. No transport can promise otherwise
  (handing a message to an actor and writing down that it was handed over are two steps, and a crash can fall between them): make handlers idempotent.
- **That "undelivered" means "did not arrive".** It means no acknowledgement came.
- **Order between different senders.**
- **Agreement.** This is message passing, not a distributed transaction: nothing here makes two nodes agree.

When repairing `DurableMap` damage, the sidecar file is synced before truncating the original, as is its directory on Unix (directory sync is unavailable on other platforms). A sync failure leaves the original intact, even with `sync = false`.

### Pools, failover, versions, deadlines

- `Pool` sends to one of several local actors (round robin, least loaded, or by key, so one key always meets the same member). `RemotePool` does the same for questions to other nodes: a member that fails is passed over within the one time budget, and a member a monitor calls down is not asked.
- `Failover` joins two transports: the second carries the frames while the first fails, and the first is tried again after a sticky time.
- `Versioned` writes the current version of a message and reads older ones.
- `Asker::ask_by(question, deadline)` carries what is left of the budget to the other node; `Reply::remaining()` shows it, and an expired question gets `RemoteAskError::Expired`.
- `NodeConfig::dedupe_store` keeps the receiver's memory of what it has handled across a restart. Use `FileDedupeStore` for full snapshots, or `IncrementalDedupeStore::open(path, max_senders)` on a new file to sync only the changed sender and compact obsolete records. Give each receiver its own store and match its `max_senders` limit. The node holds ACKs until the save returns, without blocking unrelated sends in the delivery driver. A failed save is counted and the ACK still goes out. Handlers should still be idempotent: handing over and recording are two steps.
- `NodeConfig::ack_batch_peers` opts known compatible peers into combining ACKs already ready in the same flush. Batches are capped at 32 sequence numbers from one sender session. No timer delays ACKs, and peers not explicitly listed still receive ordinary ACKs. Enable only after those peers upgrade; older decoders ignore the batch frame.
- Resend delays below 1 ms are treated as one tick of the delivery clock, so even a zero-delay schedule cannot keep a single poll busy forever.
- `NodeId::from_fingerprint` makes a name nobody else can choose from a public identity's fingerprint. Node names are limited to **65,531 UTF-8 bytes**; use `NodeId::try_new` for untrusted input. Old snapshots with names of 65,532–65,535 bytes are rejected, even if originally valid: the old format cannot distinguish them from truncated longer names. Recovery counts these as dedupe errors; restore a trusted backup or reconcile duplicates before restarting. Old journal entries with a now-invalid peer name are skipped and counted in `skipped_on_open`, with the original journal backed up before rewriting; inspect and reconcile them.

## Limits and trust

**What a peer can make a node hold is bounded.**

| Setting | Default | Bounds |
|---|---|---|
| `max_frame_bytes` | 1 MiB | the size of one frame; larger ones are dropped unread |
| `max_senders` | 4 096 | how many senders are remembered, so made-up names cannot grow memory |
| `dedupe_window` | 4 096 | numbers held per sender while an earlier one is missing; beyond it the sender is made to wait, never guessed at |
| `accept_from` | everyone | a list of nodes; frames from any other are dropped |

`Node::new_with_limits` accepts `NodeLimits` to cap waiting remote asks (default 4,096), including those awaiting a send permit. Excess asks fail with `RemoteAskError::TooManyWaiting`; cancellation frees a slot.

**Who is speaking, and who can read** (feature `secure`). A name on the wire proves nothing by itself. `Sealed::new(transport, &me, identity)` wraps any transport, and
`sealed.trust(&peer, &public_identity)` says whom to talk to. Every frame then goes through a [`church-seal`](../church-seal) channel:

- keys agreed by X25519 **and** ML-KEM-768 together (post-quantum, hybrid);
- a key per frame, forgotten after use: someone who takes over a running node cannot read what was sent before;
- a node speaks only in its own name, a frame is opened once, and a restarted node is reached again by itself;
- a hybrid X25519 + ML-KEM-768 handshake (about 9 kB) per pair of nodes, 49 bytes of overhead per data frame;
- upgrading from 0.8 requires upgrading both ends and establishing fresh sessions. For opt-in resumption, use `Sealed::with_checkpoint_store` to commit replay counters and roots together.
- keys changed while talking (`sealed.rekey(&node)`, with `sealed.key_age(&node)` for a timer), settings and a pre-shared key through
  `Sealed::with_channel`.

What it does not give is said in [its README](../church-seal).

## Transports

- **`MemoryNetwork`**: in process, and it can lose, duplicate and partition frames. `new()` is unbounded; `bounded(capacity)` gives each endpoint a bounded queue and returns `BoundedMemoryError::Full` when a send encounters a full inbox, retaining queued frames. A duplicated send can enqueue one copy before failing. `try_inject` reports full; the legacy `inject` drops the new frame silently. For tests, yours included.
- **`MqttTransport`** (feature `mqtt`): each node subscribes to `church/<node>/in` on a broker, over TCP or TLS (`connect_tls`), and reconnects by itself. A node's name
  is one topic level whatever it contains, so a node called `+` does not read everyone's inbox. Frames go at QoS 0: the node acknowledges end to end already.
- **Your own**: one `impl Transport`.

## How it is checked

- A network that drops, repeats and splits: a thousand messages through it arrive once each; with `ordered`, in order.
- The cases that were bugs each have a test: a frame resent after more later messages than the receiver remembers, a late frame of a sender's earlier life, an answer from
  a node that was not asked.
- Each safeguard was switched off in turn to see a test fail: de-duplication, the session check, the sender bound, and the tag check. (The channel's own safeguards are tested in `church-seal`.)
- `MqttTransport` runs against `stem-mqtt-broker` started in the test process, a broker restart included.
- A node that dies with messages undelivered sends them in its next life (two runtimes, one journal file).
- `just kani` checks the frame decoder on inputs up to 32 bytes, CRC32C against a bit-at-a-time reference up to 8 bytes and single-bit changes up to 2 bytes, and journal replay for a partial 1–3-byte length header. These bounds do not cover the full parsers, delivery protocol or storage; see the [verification roadmap](../../docs/roadmap.md#verification).
- `just verus` verifies the actual receiver-window helper body under the assumption `floor < u64::MAX`; it does not prove that callers satisfy this assumption or verify the actor protocol. Setup and exact properties: [Verus checks](../../checks/verus/README.md).

**Scale, as far as it is tested:** 10 000 actors in one process; 2 000 nodes in one process sending to a hub and to each other with nothing lost, in about 3 s. That is
an in-memory network. Over real TCP: 100 nodes, each with its own connection to an MQTT broker, reach a hub with nothing lost or doubled. Thousands of nodes on
separate machines are not tested here.

**Cost** (`cargo bench -p church-actor`, medians, one machine under other load; read the ratios):

| 10 000 messages | time | per message |
|---|---|---|
| into one actor, 1 sender | 1.2 ms | 0.12 µs |
| the same through a bare tokio `mpsc` | 0.73 ms | 0.07 µs |
| into one actor, 8 senders | 2.1 ms | 0.21 µs |
| the same through a bare tokio `mpsc` | 1.5 ms | 0.15 µs |
| between two nodes, in-memory network | 63 ms | 6.3 µs |

A local `ask` round trip is about 9 µs. Between nodes the cost is the bookkeeping (a task and a few small transactions per message); a real network costs more than
that. The sealed transport and the journal are not in the benchmark: a journal with `sync` costs a disk flush per message.

MIT OR Apache-2.0.
