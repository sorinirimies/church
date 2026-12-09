# church-seal

A secure channel between named peers, with no input or output of its own: bytes in, bytes out, over anything that moves bytes.

```sh
cargo add church-seal
```

Rust 1.93 or newer. No async runtime, no network code, no clock. `unsafe` is forbidden.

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
```

Three calls carry everything:

| Call | Gives back |
|---|---|
| `channel.trust(peer, &public)` | whether that identity is usable. Call it again to make the pair agree on new keys |
| `channel.seal(peer, message)` | `frames` to send, and `sealed`: whether the message is in them (`false`: no keys yet, a hello is; send again later) |
| `channel.open(peer, frame, now_ms)` | `message` if the frame carried a genuine new one, `reply` frames to send back, `rejected` if it was refused |

A `Channel` is a plain value with `&mut self` methods. Put it behind a lock or in an actor to share it. It never sends, receives, sleeps or reads
the time: `now_ms` is any counter that does not go backwards.

## What it gives

- **Secrecy and integrity.** Every message is sealed with XChaCha20-Poly1305.
- **Identities.** A peer speaks only in its own name, and only to peers that trust its public identity. A stranger's hello is dropped unread.
- **Post-quantum, hybrid.** An identity is an X25519 key and an ML-KEM-768 key (FIPS 203). The keys of a pair need both: breaking X25519 is not
  enough (a quantum computer, also a future one fed traffic recorded today), and neither is a flaw found in ML-KEM.
- **Forward secrecy, per message.** Every message has a key of its own, derived from the one before and then forgotten; the secrets of the handshake
  are thrown away once it has done its work. Someone who takes over a running peer, identities and memory and all, cannot read what was sent before.
- **No replays.** A message is opened once. A recording is useless, also against a peer that has restarted.
- **Made for bad networks.** A message that arrives late is still opened if it is among the last 256 that were jumped over. A lost message costs
  nothing. A peer that restarts is reached again without anyone doing anything: the first frame it cannot open makes the pair agree anew.

## What it does not

- **Recovery after a break-in.** Someone who copies a peer's memory can read what that peer receives from then on, until the pair makes new keys
  (`trust` again, or a restart). The keys move forward with every message; they are not renewed from fresh secrets on the way.
- **Delivery.** A message that could not be sealed yet, or a frame that was refused, is yours to send again. (`church-actor` does that.)
- **Hiding who talks to whom**, or how much.
- **Groups.** A channel is between two peers. One message for many readers needs a key per reader.
- **A review.** The primitives are the RustCrypto crates (`ml-kem` has not been audited), and the way they are put together here has not been read
  by a cryptographer. Do not put it between you and a serious adversary on the strength of this README.

## On the wire

| | Size |
|---|---|
| The handshake, once per pair of peers (and after a restart) | three hellos, about 9 kB together |
| Every message after that | 81 bytes more than the message |
| A public identity | 1 216 bytes |
| A secret identity | 96 bytes |

## How it works, briefly

1. **Hellos.** Each peer sends the other a secret encapsulated to its ML-KEM identity, plus a one-time X25519 key and a one-time ML-KEM key; each
   answers with a secret encapsulated to the other's one-time key. A hello carries a tag made from the X25519 agreement of the two identities, so
   only they can make one.
2. **Keys.** HKDF-SHA256 over five secrets (the agreement of the identities, the two secrets to the identities, the agreement of the one-time keys,
   the two secrets to the one-time keys), bound to both names, both identities and everything exchanged. One chain of keys per direction.
3. **Messages.** Each takes the next key of its chain (HMAC-SHA256 steps: the key before cannot be worked out from the key after) and carries its
   number. The header (which keys, which number) has a tag of its own, checked before anything is derived for it.
4. **Forgetting.** A message key is dropped when used. When the first message under new keys opens, the one-time secrets behind them are replaced
   and older keys are dropped.

## How it is checked

- A thief test: after a conversation, both peers' full memory and identities are copied; no key in them, nor any derived from them, nor a
  handshake redone from the recording, opens an earlier message.
- Each half of the hybrid is removed in turn (an attacker with only the X25519 secret, or only the ML-KEM secret): neither is heard.
- Every byte of a sealed frame is flipped, one at a time: each is refused, and none costs the real frame its place.
- Loss, reordering, repeats, a peer restarted three times, recordings replayed to it, forged hellos, forged frames with a genuine header.
- Each safeguard was switched off in the code to see a test fail: the chain step, forgetting the one-time secrets, both tags, each secret in the
  key derivation, and deriving before a message opens.

MIT OR Apache-2.0.
