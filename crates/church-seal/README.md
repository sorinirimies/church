# church-seal

A secure channel between named peers, with no input or output of its own: bytes in, bytes out, over anything that moves bytes.

```sh
cargo add church-seal
```

Rust 1.90 or newer. No async runtime or network code; time and random numbers can be supplied by the caller. With `std`, the initial hello number uses the wall clock. `unsafe` is forbidden.

**Security status:** this protocol and implementation have not had an independent cryptographic review or formal verification. The `ml-kem` implementation is unaudited, and there is no independently verified second implementation. Test vectors are not a security proof. See the [verification plan](../../docs/church-seal-v3.md) before relying on it.

**On a microcontroller:** `default-features = false` makes it `no_std` (with `alloc`), on any chip, ESP32-C3 included. Without the standard library there
are no system random numbers and no clock: create channels with `Channel::with(me, identity, settings, rng)` from a hardware random source, and
number hellos from a counter you keep in flash with `.numbering_hellos_from(n)` (above every number used before, so a restart is not taken for a
replay). Set that starting number before sending; after a hello or state import the method cannot lower the counter.

## What it is for

You have machines that send each other messages over something you do not fully trust: an MQTT broker that others can publish to, a UDP socket, a
relay, a shared queue. You want that

- nobody else can **read** a message,
- nobody else can **forge** one, or pass one machine off as another,
- a message recorded today cannot be **played again** tomorrow,
- a message recorded today cannot be **read later**: not by someone who breaks into a machine next year, and not by someone with a quantum computer
  in ten.

TLS gives you the first three between a client and a server that hold a connection. `church-seal` gives all four between any two peers that know
each other's public identity, whatever is in between and whether or not there is a connection at all: through a broker, over datagrams, with
messages that arrive late, twice, or never.

It is the secure channel under [`church-actor`](../church-actor)'s `Sealed` transport, and it is a crate of its own because it has nothing to do with
actors: use it for the payloads of your own protocol.

## How it is used

```rust
# #[cfg(feature = "std")]
# {
use church_seal::{Channel, Identity};

// 1. Each peer has an identity. The 96 secret bytes go where you keep secrets; the public half goes to the peers
//    that should trust it, by a way you trust (a configuration file, not the network this protects).
let (alice_id, bob_id) = (Identity::generate(), Identity::generate());
let (alice_pub, bob_pub) = (alice_id.public(), bob_id.public());

// 2. Each peer says whom it talks to.
let mut alice = Channel::new("alice", alice_id);
let mut bob = Channel::new("bob", bob_id);
assert!(alice.trust("bob", &bob_pub));
assert!(bob.trust("alice", &alice_pub));

// 3. seal() gives you frames to send; open() takes frames that arrived. Here "the network" is a function.
fn deliver(to: &mut Channel, from: &mut Channel, to_name: &str, from_name: &str, frames: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    let mut messages = Vec::new();
    for frame in frames {
        let opened = to.open(from_name, &frame, 0);
        messages.extend(opened.message);
        // whatever open() wants sent back (the handshake) goes back the same way
        messages.extend(deliver(from, to, from_name, to_name, opened.reply));
    }
    messages
}

// The first message finds no keys yet: a hello goes instead, and you send the message again.
let first = alice.seal("bob", b"hello bob");
assert!(!first.sealed);
deliver(&mut bob, &mut alice, "bob", "alice", first.frames);

let sealed = alice.seal("bob", b"hello bob");
assert!(sealed.sealed);
assert_eq!(deliver(&mut bob, &mut alice, "bob", "alice", sealed.frames), [b"hello bob".to_vec()]);
# }
```

Three calls carry everything:

| Call | Gives back |
|---|---|
| `channel.trust(peer, &public)` | whether that identity is usable |
| `channel.seal(peer, message)` | `frames` to send, and `sealed`: whether the message is in them (`false`: no keys yet, a hello is; send again later) |
| `channel.open(peer, frame, now_ms)` | `message` if the frame carried a genuine new one, `reply` frames to send back, `rejected` if it was refused |

And for a long-running system:

| Call | For |
|---|---|
| `channel.identify(frame)` | which peer a frame is from, read from the frame (a roaming peer, a relay): one lookup for a message, a hash per peer for a hello |
| `channel.key_age_ms(peer, now)`, `channel.rekey(peer)` | change keys on a timer; the old ones keep working until the new ones are proven, so nothing is lost |
| `channel.expire(peer)` | drop every key with a peer now |
| `channel.hellos_seen_from(peer)`, `channel.remember_hellos_from(peer, n)` | keep the hello numbers across a restart, so not even the first replay of a recorded hello is answered |
| `channel.trust_with_psk(peer, &public, psk)` | a key the two share by other means, in every key and in the hellos' tags |
| `Channel::with(me, identity, settings, rng)` | `Settings` (below), and a seeded generator for simulations and fuzzing |
| `public.challenge(context)`, `identity.prove(..)`, `expected.verify(..)` | proof that someone holds an identity (both secret keys), before keeping any state for them |

| Setting | Default | |
|---|---|---|
| `max_skipped` | 256 | message keys kept for late messages, per peer (32 bytes each); a VPN that switches paths wants a few thousand |
| `max_jump` | 65 536 | how far ahead a message may be before the pair makes new keys instead |
| `answer_unknown_keys` | on | answer a frame under unknown keys with a hello (how a restarted peer is reached again). **Turn it off where the sender's address can be forged (UDP)**: a 49-byte frame would draw a 3.4 kB reply to a victim. Then call `rekey` when your transport says the peer is back |
| `hello_again_ms` | 250 | the least time between two such hellos to one peer, and between two answers to a hello that brings nothing new (sent again, or a recording played back) |

A `Channel` is a plain value with `&mut self` methods. Put it behind a lock or in an actor to share it. It never sends, receives, sleeps or reads
the time: `now_ms` is any counter that does not go backwards.

### Surviving a restart

A peer that restarts forgets which hellos it has seen and which keys it held. Two things persist that, through the `StateStore` trait (`FileStateStore` is one):

- `Sealed::with_store` keeps the hello numbers, so a replayed hello is still refused after a restart.
- `Settings { resume: true, .. }` with `Sealed::with_checkpoint_store` commits replay counters and secret roots together before sending dependent output. Resumption uses a 49-byte request and a 65-byte answer instead of the 9 kB handshake. Use an authenticated, confidential store with trusted freshness; a plaintext file and checksum are not rollback protection. After an uncertain restart, skip resumption and run the full handshake.
- `CSR2` binds stored roots to both identities and the PSK. Upgrade peers together from 0.8 and establish fresh sessions. The 0.9 key schedule uses directional header and confirmation keys, and resumption authenticates fresh nonces from both peers. Legacy `CSR1` records and roots from earlier key schedules cannot resume. Keep trust provisioning separate from saved roots. Section 6A of [the spec](../../docs/church-seal-spec.md) describes resumption and its limits.

`Identity::derive(label)` gives separate identities for separate protocols from one stored secret.

## What it gives

- **Secrecy and integrity.** Every message is sealed with ChaCha20-Poly1305 under a key of its own.
- **Identities.** A peer speaks only in its own name, and only to peers that trust its public identity. A stranger's hello is dropped unread.
- **Post-quantum, hybrid.** An identity is an X25519 key and an ML-KEM-768 key (FIPS 203). The keys of a pair need both: breaking X25519 is not
  enough (a quantum computer, also a future one fed traffic recorded today), and neither is a flaw found in ML-KEM.
- **Forward secrecy, per message.** Every message has a key of its own, derived from the one before and then forgotten; the secrets of the handshake
  are thrown away once it has done its work. Someone who takes over a running peer, identities and memory and all, cannot read what was sent before.
- **No replays.** A message is opened once, and a hello is taken once: hellos are numbered, and a recorded one played back is refused unread. A
  recording is useless against a peer that has restarted too: its messages were sealed under keys that no longer exist.
- **Made for bad networks.** A message that arrives late is still opened if it is among the last 256 that were jumped over. A lost message costs
  nothing. A peer that restarts is reached again without anyone doing anything: the first frame it cannot open makes the pair agree anew.

## What it does not

- **Recovery after a break-in, by itself.** Someone who copies a peer's memory can read what that peer receives from then on, until the pair makes new
  keys. Call `rekey` on a timer (`key_age_ms`) to bound how long that is.
- **Post-quantum hellos without a pre-shared key.** A hello's tag is keyed from the X25519 agreement of the two identities. Someone who breaks X25519 can
  forge hellos: not read or forge messages (the keys need the ML-KEM secrets too), but make a peer do a handshake for nothing. `trust_with_psk` closes
  that as well.
- **Refusing the first replay after a restart, by itself.** Hellos are numbered and a hello numbered no higher than one
  already taken from that peer is refused, however often it is played. The initial wall-clock number is not guaranteed to advance across restarts; persist and restore channel state. A peer that restarts without it has forgotten the numbers, so it answers the first
  replay of a recording once (no keys come of it), unless you store `hellos_seen_from(peer)` and give it back with `remember_hellos_from` after the
  restart.
- **Delivery.** A message that could not be sealed yet, or a frame that was refused, is yours to send again. (`church-actor` does that.)
- **Hiding who talks to whom**, or how much.
- **Groups.** A channel is between two peers. One message for many readers needs a key per reader.

## On the wire

The protocol is written down in [`docs/church-seal-spec.md`](../../docs/church-seal-spec.md), with test vectors (`tests/vectors.json`) that a test checks byte for byte: a second implementation can be checked against them. The specification describes what the code does.

| | Size |
|---|---|
| The handshake, once per pair of peers (and after a restart or a rekey) | three hellos (2 346, 3 434 and 3 434 bytes) and a 25-byte confirmation, about 9.2 kB together |
| Every message after that | 49 bytes more than the message: a header (kind, keys, number; 17), a tag over the header (16), the message's tag (16) |
| A public identity | 1 216 bytes |
| A secret identity | 96 bytes |

## What it costs

`cargo bench -p church-seal`, medians, one machine under some load; read the ratios.

| | Time | Next to |
|---|---|---|
| Seal a message of 64 bytes | 1.8 µs | 1.2 µs for a bare ChaCha20-Poly1305 encryption of it |
| Seal a message of 1 400 bytes | 2.7 µs | 1.9 µs bare |
| Seal and open, 1 400 bytes | 5.5 µs | |
| A handshake, both sides | 0.67 ms | once per pair of peers |
| A proof of possession (challenge, prove, verify) | 0.18 ms | |

Per message it is one AEAD and three HMACs (the two steps of the key chain and the header's tag): about one and a half times a bare AEAD.

## How it works, briefly

1. **Hellos.** Each peer sends the other a secret encapsulated to its ML-KEM identity, plus a one-time X25519 key and a one-time ML-KEM key; each
   answers with a secret encapsulated to the other's one-time key. A hello carries a tag made from the X25519 agreement of the two identities, so
   only they can make one.
2. **Keys.** HKDF-SHA256 over six shared secrets (the agreement of the identities, the two secrets to the identities, the agreement of the one-time keys,
   and the two secrets to the one-time keys) and the pre-shared key (zero when absent), bound to both names, both identities and everything exchanged. One chain of keys per direction.
3. **Messages.** Each takes the next key of its chain (HMAC-SHA256 steps: the key before cannot be worked out from the key after) and carries its
   number. The header (which keys, which number) has a tag of its own, checked before anything is derived for it. A message is sealed only under keys
   the peer is known to have (it confirmed them, or sent under them), so it never arrives twice during a change of keys.
4. **Forgetting.** Retained message and session keys are overwritten when discarded (`zeroize`), but this does not guarantee removal of every temporary or compiler-created copy. When the first message under new keys
   opens, the one-time secrets behind them are replaced; the keys they replace are kept for receiving only, until newer ones again are proven.

## Key lifetime and silence recovery

Use `Channel::with_key_lifetimes(KeyLifetimes::new(traffic_ms, resumption_ms))` on a fresh channel. Zero disables its corresponding limit. With limits enabled, use `seal_at` and `open` with the same monotonic clock; clockless `seal` refuses to send. Expired traffic keys are not used for sending or receiving. A bounded root's lifetime starts with its full handshake, never renews through symmetric resumption, and cannot be restored across a reboot.

Silence recovery is separate from expiry. Use `silent_rekey_ms = 0` for intentionally one-way links. When recovery is enabled, unanswered attempts back off to 64 times the initial interval; authenticated data resets the backoff. A hello or confirmation alone does not reset it.

## Gate access on a pinned peer

For paired devices on a reliable ordered connection, give each connection a fresh `Channel`, trust the peer's independently verified Seal identity, and leave resumption off (the default). Start the handshake with `rekey_at`. Both sides call `open_authenticated` on incoming frames and send all replies in order. Grant access only after a `FullHandshake` event for the expected fingerprint, not on an accepted hello or `is_ready()`. Close on handshake failure or deadline and do not fall back to the transport's identity. Keep application grants, framing limits, and reconnect policy in the application.

This is the intended authentication boundary. See the [threat model](../../docs/church-seal-spec.md#9-reasoning-and-what-is-not-claimed).

## How it is checked

The ML-KEM 0.3 migration keeps the existing wire vectors and the public RNG API.
Verify that Seal and Iroh's hybrid TLS provider can build in one downstream Rust
1.93 dependency graph with:

```sh
cargo +1.93 check --locked --manifest-path checks/seal-iroh/Cargo.toml
```

This checks composition at build time, not authentication or protocol security.

- A thief test: after a conversation, both peers' full memory and identities are copied; no key in them, nor any derived from them, nor a
  handshake redone from the recording, opens an earlier message.
- Each half of the hybrid is removed in turn (an attacker with only the X25519 secret, or only the ML-KEM secret): neither is heard.
- Every byte of a sealed frame is flipped, one at a time: each is refused, and none costs the real frame its place.
- Loss, reordering, repeats, a peer restarted three times, recordings replayed to it, forged hellos, forged frames with a genuine header.
- Changes of keys while messages are in flight: during a rekey, after one, when only one side has heard from the other, with a frame from before the
  rekey arriving late.
- Each safeguard was switched off in the code to see a test fail: the chain step, forgetting the one-time secrets, every tag, each secret in the key
  derivation and the proof of possession, the pre-shared key, deriving before a message opens, sealing only under confirmed keys, never going back to
  older keys, the window size, and answering unknown keys.
- The wire bytes of a whole session are pinned (`tests/vectors.rs`), and the formulas of the specification (the header tag, the message key, the chain step, the AEAD, the key schedule and its input order) are recomputed in tests from the keys of a real session.
- Two bugs that the rekey tests found before release: a message sealed under two sets of keys arrived twice, and a rekey stopped silently when only
  one side had heard from the other.

MIT OR Apache-2.0.

## Inspecting lifecycle

`Channel::peer_lifecycle(peer, now_ms)` reports traffic-key readiness, root availability and recovery backoff without changing the channel. Use it to tell "reconnecting" from "pin rejected"; never use it as authorization.
