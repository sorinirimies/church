# Streaming remote ask: proposed v1

**Status: design, not implemented.** Additive to the existing single-answer ask and delivery frame format. The actor receives a single-owner sender handle, not a `Stream`: this fits `expose_ask_if`'s `make(Q, Reply<R>)` pattern and needs no producer-stream adapter. The client gets a `Stream` and can also call `recv`. No stream survives a node restart. Delivery and liveness are conditional on the network and executor making progress; a partition is indistinguishable from a crash.

## Wire and identity

All are ordinary Core data frames, never new `Frame::Kind`s. Integers are little-endian; protocol version is `u8 = 1`, variable strings/bytes have a `u32` byte length, decoders reject trailing bytes, unknown versions and overflow. Reserve `\0stream/open`, `\0stream/server`, `\0stream/client` as built-in routes; the OPEN payload contains the exposed application route, not a new suffix on that route. This avoids collisions with `name + "\0by"` and lets an upgraded node explicitly reject an unknown route. Application route names are at most 1,024 UTF-8 bytes.

Let `K = (asker NodeId, server NodeId, A, n)`: `A` is the asker's Core session, `n` a per-node, non-wrapping `u64` counter. Node identities are the authenticated transport source and local destination, not caller-supplied payload names. On the first server response bind `K` to `S`, the server's Core session. Thereafter the full stream identity is `(K, S)`. OPEN/QUERY/CANCEL before binding use an explicit absent-S flag; `0` is not a sentinel. Every other message carries `K`'s `(A,n)` and `S`; the outer frame supplies the sender session, which **must equal A for client messages and S for server messages**. Only the expected source and destination may operate on the stream. `RESTART` is the one exception: its `S_current` must equal the outer frame session, and is compared to the bound `S` rather than accepted as a new stream session.

| Message; direction and route | Fields after version and identity | Effect |
|---|---|---|
| OPEN; C→S `/open` | route, optional `u32` budget ms, requested window chunks/bytes, max chunk, encoded Q | Reserve bounded provisional state; decode and `allow(from, &q)`; deny without invoking actor. |
| OFFER; S→C `/client` | S, epoch, negotiated window chunks/bytes and max chunk | Challenge; does not yet invoke actor. Client binds S, checks observed peer session, returns PROVE. |
| PROVE; C→S `/server` | S, epoch, cumulative consumed sequence/bytes | Fresh challenge response and credit refresh. Server may enqueue actor message and ACCEPT only after this validates. |
| ACCEPT; S→C `/client` | S | Open established. Server must wait for ACCEPT's Core ACK before posting CHUNK/END. Unexpected pre-ACCEPT CHUNK/END return Full, not ACK. |
| CHUNK; S→C `/client` | S, sequence `u64` starting at 1, encoded chunk | Retain once in bounded reorder window; yield contiguous sequence only. |
| END; S→C `/client` | S, final sequence (0 for empty) | Success only after all sequences through final have been yielded. |
| ERROR; S→C `/client` | S, code and bounded UTF-8 detail | Terminal error, preempts unyielded buffered data. Codes: Denied, NoRoute, Expired, Busy, NoReply, Undelivered, Failed, Protocol. |
| CREDIT; C→S `/server` | S, cumulative consumed sequence and cumulative encoded bytes | Idempotent credit return, only for the contiguous prefix actually consumed. |
| QUERY; C→S `/server` | bound S, cumulative consumed sequence/bytes | Every 1 s after OFFER, including while opening; server returns CHALLENGE, RESTART or NoReply. |
| CHALLENGE; S→C `/client` | S, epoch | Session-bearing heartbeat and lease challenge; client responds PROVE once per fresh epoch. |
| RESTART; S→C `/client` | expected S, S_current | Current server life says the old stream cannot continue. |
| CANCEL; C→S `/server` | optional S | Stop producer; idempotent, including on an unknown stream. |

`epoch = floor(server_monotonic_ms / 1000)`; PROVE is accepted only for the current or immediately previous epoch, strictly newer than the last accepted epoch for K. Each fresh OFFER/CHALLENGE carries the epoch as computed when it is actually posted, not when a deferred task was created. Epoch never wraps: close before overflow. These are freshness checks, **not authentication**. A new node after restart answers a QUERY using its own current S even with no matching K; it never creates producer state from QUERY. Session numbers inherit Core's requirement that each restart has a strictly higher number. Persisting `peer_session` cannot fix a clock that went backwards.

## State machines and failure semantics

Transitions and control outputs are serialized per stream; a terminal transition wins once. `ask_stream` establishes before returning the stream; its drop guard is installed before OPEN is queued. `ask_stream_by` uses one absolute local deadline for establishment **and consumption**, including time spent waiting for a global send permit. A deadline reached before starting is `Expired`; later expiry is `TimedOut`. The optional budget in OPEN is the remaining milliseconds at submission, saturated to `u32`; as with `ask_by`, transit time is not subtracted at the server. The client deadline is authoritative. `ask_stream`'s `wait` also sets a local absolute deadline, but sends no server budget; `ask_stream_by` sends one.

| Client state | Event → action / next state |
|---|---|
| Opening | Register K and limits before posting OPEN; concurrently probe built-in `\0ping`. Valid OFFER from expected node binds S, sends PROVE; valid ERROR terminates. |
| Opening | Valid ACCEPT → Open; at 3 s without OFFER/ERROR and with a ping ACK → `StreamUnavailable`; without that ACK → `Undelivered` (or `PeerDown` if monitor already reports Down). Earlier local deadline wins. |
| Open | Validate every message and current observed session; CHUNK goes to reorder buffer, contiguous `poll_next`/`recv` returns one item and posts cumulative CREDIT. END records final sequence; end only after the prefix reaches it. |
| Opening/Open | Down → `PeerDown`; observed newer S or RESTART → `PeerRestarted`; ERROR → mapped error; decode failure → `Undecodable`; exhausted CHUNK delivery/gap → `Undelivered`; deadline → `TimedOut`. All emit at most one error then EOF. |
| Any live state | Drop, including dropping the opening future → remove local state, cancel unsent/resending stream frames and best-effort CANCEL, without blocking Drop. Discard late messages. |
| Terminal | END yields EOF; error yields one `Err` then EOF; do not renew lease. |

| Server state | Event → action / next state |
|---|---|
| Absent | OPEN validates A, route, limits, budget, Q and authorization. Unknown route → `NoRoute`; refusal → `Denied` immediately, subject to transport delivery; no actor message. Limit → `Busy`. Otherwise reserve provisional slot, save Q, send OFFER; expire in 5 s. |
| Provisional | Valid fresh PROVE renews lease and is ACKed; with mailbox room, install state, enqueue exactly one `make(q, sender)`, and send ACCEPT → Active. If full, retain Q, retry mailbox admission on the bounded driver timer, and accept fresh proofs; do not arm/drop a sender handle. No valid proof within 5 s → free state. |
| Active | Valid fresh PROVE renews lease to server-now + 5 s; QUERY → CHALLENGE. CREDIT releases exactly the acknowledged prefix. Sender waits for ACCEPT ACK, credit and local outbox room; finish waits for outstanding chunk ACKs then sends END. |
| Active | `fail`, or sender dropped/crashed without finish → ERROR(Failed/NoReply); chunk send given up → ERROR(Undelivered). Cancel, changed asker session, Down, deadline or lease expiry → close sender, wake blocked sends, free state. Terminal messages bypass data credit. |
| Any | Unknown/late K: ignore CANCEL/CREDIT/PROVE; QUERY responds RESTART if expected S differs from current S, otherwise ERROR(NoReply). No late message can recreate a producer except a new OPEN followed by fresh PROVE. |

**Ordering and gaps.** Core retries each frame but does not order by default. Waiting for ACCEPT's ACK before posting data also avoids a deadlock with `NodeConfig::ordered`: a Full data frame cannot hold back the later ACCEPT. Keep a bounded map keyed by stream sequence; duplicates at/below the consumed prefix or already buffered are ignored. END may overtake CHUNK; it cannot end a stream early. Sender tracks every CHUNK's Core status: if any is Undelivered it sends ERROR instead of END. If END indicates a gap whose sender has disappeared, monitor/deadline ends the wait, never silently skip the gap. A malformed sequence, a credit beyond sent totals, or a peer exceeding negotiated limits is `Protocol`, not a successful EOF. A `send` completing means admitted for delivery, not consumed.

**Cancel lease.** QUERY and PROVE occur every 1 s while the client exists; the server expires state 5 s after the last accepted PROVE. Current/previous epoch validation and one acceptance per epoch prevent an arbitrarily delayed old renewal from extending it forever: with advancing clocks, the last response emitted before drop can be accepted for less than 2 s, so existing producer state is freed within **7 s plus scheduling delay** after drop even if every CANCEL is lost/reordered. CANCEL normally frees it sooner. OPEN already on the wire can arrive arbitrarily late: it may create a provisional slot for at most 5 s from arrival, but cannot start an actor without a fresh proof. No finite bound on *when* such a packet arrives is possible. Cancel local Core sends by token, including queued transmits, but cannot recall a packet already handed to a transport. The server lease independently bounds an orphan.

**Restart and callback race.** ACK's session is the recipient's, so the existing `\0ping` monitor proves reachability, not the server life. OFFER/ACCEPT/CHUNK/END/ERROR/CHALLENGE and RESTART carry S and are checked against the data-frame session; periodic QUERY elicits a current-session response even after an idle server restart. Also compare the bound S against `Core::peer_session` after *all routable data*, including refused/full data. `Inbox::deliver` runs inside `Core::on_frame` under the Core lock, before `on_frame` returns: it must only enqueue a bounded candidate, never yield it. Add a provided, backward-compatible `Inbox::deliver_with_session` defaulting to `deliver`, called with the actual frame session (also for ordered held frames). After `on_frame`, reconcile observed sessions before publishing wakeups; at every dequeue/poll, hold the same Core→stream lock order and recheck `peer_session` before yielding. This also covers a newer unrelated routable frame racing a queued chunk. Never call Core/send from an inbox callback. Older-session and wrong-node messages are ignored; a **newer observed** session ends the stream, not rebound. No distributed system can reject a valid old packet merely because an unobserved remote restart has already happened; detection is after evidence arrives. On unauthenticated transports an attacker can impersonate a NodeId/session, including forcing a false restart; use `Sealed` or an appropriately trusted `Authenticated` transport.

## Flow control and configuration

`StreamLimits` is a separate additive, private-field builder (`Default` plus checked `with_*` setters), not fields on exhaustive `NodeConfig`. `Node::with_stream_limits(self, limits) -> Result<Self, StreamConfigError>` must be called on a fresh, unstarted, uncloned node; otherwise returns an error. Setters reject zero and scalar overflow; final installation validates cross-field constraints, so setter order is immaterial. Max chunk > window bytes and settings incompatible with `NodeConfig::max_frame_bytes` including frame/route/protocol overhead are rejected, not clamped. Both endpoints negotiate minima of their advertised values; receiver enforces its own caps even against a misbehaving peer.

| Setting | Default | Scope |
|---|---:|---|
| `window_chunks` | 8 | Per stream, unconsumed including out-of-order chunks. |
| `window_bytes` | 256 KiB | Sum of encoded unconsumed chunk bytes per stream. |
| `max_chunk_bytes` | 64 KiB | Encoded chunk, checked before posting and before retaining. |
| `max_streams_per_peer` | 16 | Combined opening, active and closing streams in either direction. |
| `max_streams_total` | 256 | Same per node, including provisional streams. |
| `max_request_bytes` | 64 KiB | Encoded Q; route separately limited to 1,024 bytes. |
| `max_error_bytes` | 1 KiB | UTF-8 detail, truncate at a character boundary. |
| `heartbeat_interval`, `lease`, `open_timeout` | 1 s, 5 s, 3 s | v1 constants, not independently configurable; epochs are 1 s. |

Server debits one chunk plus its encoded size **before** sending; client returns credit only when the application removes the next item, not when Core ACKs receipt. CREDIT is absolute `(consumed_seq, consumed_bytes)`: the server retains the bounded sequence/length ledger until credited, verifies the exact prefix, ignores stale/duplicate credit, and never grants twice. Sequence and cumulative-byte arithmetic is checked; terminate with `Protocol` before either counter wraps. Lost credit is re-advertised in the next QUERY/PROVE; include these two cumulative fields in both messages (zero before ACCEPT). Receiver accounts buffered and not-yet-consumed chunks together. A slow consumer stops credit: at most 8 / 256 KiB of payload per stream is admitted; the producer's next `send` waits and cancellation wakes it. Encoding that pending call may temporarily hold one additional encoded chunk, at most 64 KiB after its size check. Independent Core copies/transmits, metadata, transport buffers, actor mailboxes and application-owned values are extra. Globally, stream payload retention is bounded by the total stream cap times the window per direction; Core's existing `max_outstanding` bounds its data sends. Add a separately bounded control reservation (32 Core frames node-wide, at most one queued latest value and one in-flight frame per stream/control kind), priority for CANCEL/ERROR/QUERY/PROVE over CHUNK, and fair round-robin scheduling: data must not consume all control permits. Coalesce cumulative state; a new epoch cancels/replaces an unacknowledged older QUERY/CHALLENGE/PROVE token, rather than allowing a stale retry to block fresh heartbeats. Already transmitted copies remain subject to epoch validation. ACKs use Core's existing path. Share one monitor per active peer and reserve control capacity for its probes as well, so a full data outbox cannot suppress Down detection. On terminal cleanup cancel outstanding stream tokens and release all permits, except a queued terminal END/ERROR, which remains in bounded closing state until ACK or a 5 s closing timeout; if it is lost, the other side eventually reports Down/deadline rather than false success. No detached task per retry. Control congestion can delay liveness, never grow a queue without bound.

`Codec::encode` returns an already allocated `Vec`, and a codec/decode may itself allocate arbitrarily: the library can cap the encoded result and retain at most one encoding operation per sender handle, but cannot cap caller/codec allocation before encoding. `max_frame_bytes` and transport/segmentation limits still apply. No journal for these ephemeral streams.

## Proposed public API

```rust
// Additive; the non-exhaustive RemoteAskError gains NoRoute, StreamUnavailable,
// PeerDown, PeerRestarted, Busy, Protocol and StreamFailed(String) at its end.
impl StreamLimits {
    pub fn with_window_chunks(self, n: usize) -> Result<Self, StreamConfigError>;
    pub fn with_window_bytes(self, n: usize) -> Result<Self, StreamConfigError>;
    pub fn with_max_chunk_bytes(self, n: usize) -> Result<Self, StreamConfigError>;
    pub fn with_max_streams_per_peer(self, n: usize) -> Result<Self, StreamConfigError>;
    pub fn with_max_streams_total(self, n: usize) -> Result<Self, StreamConfigError>;
    pub fn with_max_request_bytes(self, n: usize) -> Result<Self, StreamConfigError>;
    pub fn with_max_error_bytes(self, n: usize) -> Result<Self, StreamConfigError>;
}
impl<T: Transport> Node<T> {
    pub fn with_stream_limits(self, limits: StreamLimits) -> Result<Self, StreamConfigError>;
    pub fn expose_stream_ask<M: Send + 'static, Q: Send + 'static, R: Send + 'static>(
        &self, name: &str, addr: &Addr<M>, question: impl Codec<Q>, chunk: impl Codec<R>,
        make: impl Fn(Q, StreamSender<R>) -> M + Send + Sync + 'static);
    pub fn expose_stream_ask_if<M: Send + 'static, Q: Send + 'static, R: Send + 'static>(
        &self, name: &str, addr: &Addr<M>, question: impl Codec<Q>, chunk: impl Codec<R>,
        allow: impl Fn(&NodeId, &Q) -> bool + Send + Sync + 'static,
        make: impl Fn(Q, StreamSender<R>) -> M + Send + Sync + 'static);
}
impl<R: Send + 'static> StreamSender<R> {
    pub async fn send(&mut self, chunk: R) -> Result<(), StreamSendError>;
    pub async fn finish(self) -> Result<(), StreamSendError>;
    pub async fn fail(self, reason: String) -> Result<(), StreamSendError>;
    pub fn deadline(&self) -> Option<tokio::time::Instant>;
}
impl<T: Transport, Q: 'static, R: 'static> Asker<T, Q, R> {
    pub async fn ask_stream(&self, question: &Q, wait: Duration)
        -> Result<RemoteStream<R>, RemoteAskError>;
    pub async fn ask_stream_by(&self, question: &Q, deadline: tokio::time::Instant)
        -> Result<RemoteStream<R>, RemoteAskError>;
}
impl<R> RemoteStream<R> {
    pub async fn recv(&mut self) -> Option<Result<R, RemoteAskError>>;
}
impl<R> futures_core::Stream for RemoteStream<R> {
    type Item = Result<R, RemoteAskError>;
    // poll_next as required by Stream
}
```

`StreamSendError` distinguishes Closed, TooLarge and Undelivered. Add the workspace `futures-core` dependency for the trait, no `futures-util` runtime dependency. The route is selected once by existing `node.remote_ask(&peer, route, question_codec, chunk_codec)`, rather than redundantly passing it to each call. Example sketches, using application-defined codecs and actor wiring:

```rust
// Server, inside an Actor::handle match arm (Msg::Read(q, mut out)):
let node = /* constructed Node */;
node.expose_stream_ask_if(
    "records", &actor.addr(), question_codec(), chunk_codec(),
    |sender, q| permitted(sender, q),
    Msg::Read,
);
// In handle; move out into a task if the actor must remain responsive.
tokio::spawn(async move {
    for record in records(q) {
        if out.send(record).await.is_err() { return; }
    }
    let _ = out.finish().await;
});
// Dropping out without finish/fail produces NoReply.
```

```rust
// Client; keep both NodeHandles running.
let ask = client.remote_ask(
    server.id(), "records", question_codec(), chunk_codec(),
);
let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
let mut records = ask.ask_stream_by(&query, deadline).await?;
while let Some(item) = records.recv().await {
    let record = item?;
    use_record(record).await;
    // Breaking here drops records and sends CANCEL.
}
// None means END; an error is returned once before None.
```

## Compatibility and test matrix

An old node cannot send a response for an unknown route: Core deliberately does not ACK it. OPEN plus concurrent legacy `\0ping` is therefore the compatibility probe: a ping ACK and no valid stream response by 3 s gives the clear **`StreamUnavailable`** error. It means unsupported *or* delayed/overloaded/filtered, not definitively NoRoute. An upgraded node with no exposed application route explicitly sends `NoRoute`; denied is not confused with it. An old peer answers the ping, not OPEN. The finite timeout also prevents hanging if both are lost. A short caller deadline may win. There is no sound exact unsupported/partition distinction in an asynchronous network.

Tests below are required in stages 2/3; each sabotage must actually be applied temporarily and the named test observed failing, then removed. Use short explicit timeouts, paused time or deterministic driving. These are proposed tests, not results from this design stage.

| Test / safeguard | Fault/assertion | Sabotage that must fail it |
|---|---|---|
| `stream_order_loss_dup_end` | Lose CHUNK/ACK, duplicate/reorder CHUNK and END; exact ordered prefix once then EOF, including empty stream. | Yield on arrival or remove stream sequence dedupe. |
| `stream_gap_giveup` | Exhaust retry for missing chunk; never clean EOF, emit Undelivered. | Treat END as immediate EOF or ignore Undelivered. |
| `stream_credit_count_bytes` | Stop consumer; hit count and byte caps separately, producer blocks; resume and verify exact credit. | Return credit at ACK or remove either debit. |
| `stream_credit_reorder_replay` | Duplicate, reorder and lose CREDIT; QUERY/PROVE repair it, no double grant. | Add credits incrementally or omit piggyback repair. |
| `stream_limits_flood` | Peer/total/provisional caps, sizes at boundary and +1, invalid config, malformed length and arithmetic overflow; bounded state. | Remove each limit/checked arithmetic in turn. |
| `stream_control_saturation` | Fill data outbox; cancel, error and QUERY still progress; count control slots and coalescing. | Share all data permits or remove control cap/coalescing. |
| `stream_producer_drop_fail` | Producer drops/crashes or calls fail; one NoReply/Failed then EOF, no leaked permit. | Suppress Drop error or terminal cleanup. |
| `stream_cancel_reorder_lease` | Drop after proof, lose CANCEL and delay/reorder PROVE; producer closes ≤7 s plus scheduler tick; deliver delayed OPEN after drop: no actor runs, provisional expires. | Accept an old/repeated epoch; separately remove proof-before-actor or lease timer. |
| `stream_restart_idle` | Idle server restarts, ping ACK remains Up; QUERY gets new S → PeerRestarted without a chunk. | Use ACK as session or omit RESTART response. |
| `stream_callback_race` | Queue old chunk, process newer routable frame before `on_frame` returns/dequeue; assert error before yield, including ordered held frames. | Publish in callback or skip locked dequeue session check. |
| `stream_identity_late` | Inject wrong source, wrong A, wrong S, prior K and outer/payload mismatch; no injected item, legitimate item arrives. | Remove each identity/header check in turn. |
| `stream_down_deadline` | Partition to monitor Down; expire deadline during open, permit wait, idle and queued chunks; error once and cleanup. | Ignore monitor or stop deadline after ACCEPT. |
| `stream_auth_and_unknown` | allow=false → prompt Denied with actor count zero; new missing route → NoRoute; legacy peer ping ACK + unknown OPEN → bounded StreamUnavailable. | Skip allow, route dispatcher, or compatibility timer respectively. |
| `stream_mailbox_full_open` | Hold mailbox full through proofs, then release; exactly one actor invocation; cancellation during OPEN prevents invocation without fresh proof. | Install twice, invoke on OPEN, or drop provisional state on Full. |
| `stream_terminal_races` | Delay ACCEPT ACK with ordered mode on; ensure no data is posted, then release ACK. Also race ERROR/data, opening drop, finish/cancel and late terminal; one outcome, no leaks. | Post data before ACCEPT ACK, or remove terminal guard or drop guard. |
| `stream_sealed` | Two trusted Sealed nodes, loss and restart; ordered result then session error; unauthenticated forged frame rejected. | Bypass sealing or session validation. |
| `stream_core_sim_trace` | Fixed seeds with loss, duplication, variable delay, bandwidth, partitions and crash/restart; compare same state-machine trace to a Node test. | Disable sequence/epoch validation or change restart handling. |

`church-sim::Sim` currently drives only `delivery::Core` and a synthetic mailbox: it does **not** run Node, actor tasks, streams, monitors or `Sealed`. Its links do loss, duplicate, delay/reorder, bandwidth and partitions; `Scenario` scripts partition/heal/crash/restart/advance/loss (and separate journal faults), not arbitrary packet corruption. Stage 2 must add a test harness that explicitly drives the stream state machine over Core, or extend Sim to host it; simply running today's Sim is not a stream test. Forgery, callback interleavings, actual actor drop and Sealed need direct/integration tests. Keep protocol logic sans-I/O: inputs `(now, event)`, bounded state and output actions; Node owns clocks, tasks, encoding, Core I/O and monitors.

## Change map, estimates and decisions

* Stage 2, **~1,000–1,500 lines production + 1,000–1,600 tests**: new `crates/church-actor/src/stream_protocol.rs` for sans-I/O states, wire parsing, credits, epochs, lease and limits; `delivery.rs` add default session-aware inbox callback and cancellable send/token cleanup; `tests/delivery_core.rs` callback/cancel tests; new protocol tests and a deterministic Core/Sim harness (possibly `crates/church-sim` test support). Keep the existing uncommitted `peer_session` getter/test; do not rely on ACK to update it.
* Stage 3, **~900–1,400 lines production + 800–1,300 tests/docs**: `node.rs` route dispatcher, per-peer state, driver integration, reserved control capacity, OPEN/allow, `Asker`, error mapping and RAII; new async sender/receiver module and `lib.rs` exports; `monitor.rs` integration/shared monitoring; `Cargo.toml` futures-core; `tests/stream_ask.rs`, secure-feature integration, README/API examples and gate. `secure.rs`/church-seal wire and implementation need no change: test the existing `Sealed` wrapper. Estimates are ranges, exclude time spent on gate failures and sabotage runs.

**Owner decisions / risks:** (1) Is the ambiguous `StreamUnavailable` acceptable for legacy peers? An unmodified old peer cannot explicitly answer NoRoute; exact detection requires an upgrade or external capability registry. (2) Approve the 1 s / 5 s / 3 s timings, 7 s lease bound and defaults: a healthy high-latency, overloaded or heavily lossy link can be called unavailable/expired; current/previous epoch acceptance deliberately prioritizes bounded cleanup. (3) Approve sender-handle API, `futures-core` dependency, and route-bound Asker signature. (4) Approve the extra default inbox callback and Core token cancellation; changing an existing required trait method or invoking Core reentrantly is not acceptable. (5) Approve patch-release policy: the repository skill says a changed wire format is a minor bump, while this adds routes/payloads without changing existing frames; release classification needs an owner decision. Also, sessions depend on monotonically increasing restart IDs, and no security claim holds for spoofable transports. State/memory bounds exclude malicious codec allocations and lower transport buffers; fairness and lock-order tests are essential.
