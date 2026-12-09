//! A secure channel between named peers: you give it bytes for a peer and get sealed bytes to send; you give it bytes that arrived and get the message
//! back, or a handshake reply to send. It does no input or output and reads no clock, so it works over anything that moves bytes: MQTT, UDP, a socket,
//! a file.
//!
//! ```
//! use church_seal::{Channel, Identity};
//!
//! // each side has an identity, and is told the other's public half (out of band: a configuration file, not the network it protects)
//! let (alice_id, bob_id) = (Identity::generate(), Identity::generate());
//! let (alice_pub, bob_pub) = (alice_id.public(), bob_id.public());
//! let mut alice = Channel::new("alice", alice_id);
//! let mut bob = Channel::new("bob", bob_id);
//! alice.trust("bob", &bob_pub);
//! bob.trust("alice", &alice_pub);
//!
//! // "the network": carry frames from one to the other until both are quiet
//! fn carry(from: &mut Channel, from_name: &str, to: &mut Channel, to_name: &str, frames: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
//!     let mut got = Vec::new();
//!     for frame in frames {
//!         let opened = to.open(from_name, &frame, 0);
//!         got.extend(opened.message);
//!         got.extend(carry(to, to_name, from, from_name, opened.reply));
//!     }
//!     got
//! }
//!
//! // the first message finds no key yet: a hello goes instead, and the caller sends the message again
//! let first = alice.seal("bob", b"hello bob");
//! assert!(!first.sealed);
//! carry(&mut alice, "alice", &mut bob, "bob", first.frames);
//!
//! let sealed = alice.seal("bob", b"hello bob");
//! assert!(sealed.sealed);
//! assert_eq!(carry(&mut alice, "alice", &mut bob, "bob", sealed.frames), [b"hello bob".to_vec()]);
//! ```
//!
//! # What it gives
//!
//! - **Secrecy and integrity** of every message (XChaCha20-Poly1305).
//! - **Identities.** A peer speaks only in its own name, and only to peers that trust its public identity.
//! - **Post-quantum, hybrid.** An [`Identity`] is an X25519 key and an ML-KEM-768 key (FIPS 203). The key of a pair of peers needs both: breaking X25519 (a
//!   quantum computer, also a future one fed traffic recorded today) is not enough, and neither is a flaw in ML-KEM.
//! - **Forward secrecy, per message.** Every message has a key of its own, derived from the one before and then forgotten, and the secrets of the handshake are
//!   thrown away once it has done its work. Someone who takes over a running peer, identities and memory and all, cannot read what was sent before.
//! - **No replays.** A message is opened once. A message recorded earlier is useless, also against a peer that has restarted.
//! - **Loss, repeats and reordering are expected.** A message that arrives late is opened if it is among the last [`SKIPPED`] that were jumped over; a peer that
//!   restarts is reached again without anyone doing anything.
//!
//! # What it does not
//!
//! - **Recovery after a break-in.** Someone who copies a peer's memory can read what that peer receives from then on, until the pair makes new keys
//!   ([`Channel::trust`] again, or a restart).
//! - **Delivery.** A message that could not be sealed yet, or was refused on arrival, is yours to send again.
//! - **Hiding who talks to whom, or how much.**
//! - **Groups.** It is between two peers; one message for many readers needs a key per reader.
//! - **A review.** The primitives are the RustCrypto crates (`ml-kem` is not audited), and this composition has not been read by a cryptographer.
//!
//! # On the wire
//!
//! Three hellos (about 9 kB together) the first time two peers talk; after that [`OVERHEAD`] bytes on top of each message.

use chacha20poly1305::aead::{Aead, AeadCore, KeyInit, OsRng, Payload, rand_core::RngCore};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use hkdf::Hkdf;
use ml_kem::kem::{Decapsulate, Encapsulate};
use ml_kem::{Ciphertext, Encoded, EncodedSizeUser, KemCore, MlKem768};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use x25519_dalek::{PublicKey, StaticSecret};

type Dk = <MlKem768 as KemCore>::DecapsulationKey;
type Ek = <MlKem768 as KemCore>::EncapsulationKey;

/// The length of an ML-KEM-768 public key and of its ciphertext.
const EK_LEN: usize = 1184;
const CT_LEN: usize = 1088;
/// What a peer offers another: a ciphertext to the other's identity, and a one-time X25519 key and ML-KEM key.
const OFFER: usize = CT_LEN + 32 + EK_LEN;
const HELLO: u8 = 1;
const DATA: u8 = 2;
const KID: usize = 16;
const NONCE: usize = 24;
const TAG: usize = 16;
/// Offers of a peer kept at a time (the one in use, and newer ones not yet proven by a message).
const OFFERS: usize = 4;
/// A frame that cannot be opened is answered with a hello at most this often per peer (milliseconds): a restarted peer gets its answer, a flood of junk
/// gets one.
const HELLO_AGAIN_MS: u64 = 250;

/// The bytes a sealed message is longer than the message: a kind, the key's name, the message's number, a nonce, a tag over those, and the tag of the
/// message.
pub const OVERHEAD: usize = 1 + KID + 8 + NONCE + TAG + TAG;

/// How many message keys are kept for messages that were jumped over (lost, or still on their way), per peer. A message older than that cannot be
/// opened any more: send it again.
pub const SKIPPED: usize = 256;

/// The furthest a message may be ahead of the last one opened. Beyond it the two peers make new keys instead of deriving that many (which would let
/// one frame cost a second of work).
pub const MAX_JUMP: u64 = 1 << 16;

/// A peer's secret identity: an X25519 key and an ML-KEM-768 key, both made from 96 secret bytes. Keep those bytes like a private key.
pub struct Identity {
    seed: [u8; 96],
    x: StaticSecret,
    dk: Dk,
    public: PublicIdentity,
}

/// Never shows the secret.
impl std::fmt::Debug for Identity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Identity")
            .field("public", &self.public)
            .finish_non_exhaustive()
    }
}

impl Drop for Identity {
    /// Overwrite the seed (best effort: the compiler may keep copies it made).
    fn drop(&mut self) {
        self.seed.fill(0);
    }
}

impl Identity {
    /// A new identity from the system's random numbers.
    #[must_use]
    pub fn generate() -> Self {
        let mut seed = [0u8; 96];
        OsRng.fill_bytes(&mut seed);
        Self::from_secret_bytes(&seed)
    }

    /// The identity these 96 secret bytes stand for (as given by [`secret_bytes`](Self::secret_bytes)): the same bytes, the same identity.
    #[must_use]
    pub fn from_secret_bytes(seed: &[u8; 96]) -> Self {
        let part = |i: usize| -> [u8; 32] {
            let mut out = [0u8; 32];
            out.copy_from_slice(&seed[i * 32..(i + 1) * 32]);
            out
        };
        let x = StaticSecret::from(part(0));
        let (dk, ek) = MlKem768::generate_deterministic(&part(1).into(), &part(2).into());
        let public = PublicIdentity {
            x: PublicKey::from(&x).to_bytes(),
            kem: ek.as_bytes().to_vec(),
        };
        Self {
            seed: *seed,
            x,
            dk,
            public,
        }
    }

    /// The 96 secret bytes, to store where secrets are stored.
    #[must_use]
    pub fn secret_bytes(&self) -> [u8; 96] {
        self.seed
    }

    /// The public half, to give to the peers that should trust this one.
    #[must_use]
    pub fn public(&self) -> PublicIdentity {
        self.public.clone()
    }
}

/// A peer's public identity: what other peers need to trust it. Not secret; it must reach them unaltered (a configuration file, not the network it protects).
#[derive(Clone, PartialEq, Eq)]
pub struct PublicIdentity {
    x: [u8; 32],
    kem: Vec<u8>,
}

/// Shows a short fingerprint, enough to tell two identities apart in a log.
impl std::fmt::Debug for PublicIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PublicIdentity(")?;
        for b in &self.fingerprint()[..8] {
            write!(f, "{b:02x}")?;
        }
        write!(f, ")")
    }
}

impl PublicIdentity {
    /// The 1 216 bytes to hand around.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        [self.x.as_slice(), &self.kem].concat()
    }

    /// The identity in `bytes` (from [`to_bytes`](Self::to_bytes)); `None` when they are not the right length.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (x, kem) = bytes.split_first_chunk::<32>()?;
        (kem.len() == EK_LEN).then(|| Self {
            x: *x,
            kem: kem.to_vec(),
        })
    }

    /// SHA-256 of the bytes: compare it by another channel to be sure whose identity this is.
    #[must_use]
    pub fn fingerprint(&self) -> [u8; 32] {
        Sha256::digest(self.to_bytes()).into()
    }
}

/// One step of a key chain: a key for `label`, from `key`. HMAC-SHA256, so the key before cannot be worked out from the key after.
fn derive(key: &[u8; 32], label: &[u8]) -> [u8; 32] {
    use hkdf::hmac::{Hmac, Mac};
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(label);
    mac.finalize().into_bytes().into()
}

/// The sending half of a ratchet: every message takes a key and moves the chain on.
#[derive(Clone)]
struct Chain {
    key: [u8; 32],
    next: u64,
}

impl Chain {
    /// The number and the key of the next message. The chain key it came from is gone afterwards.
    fn step(&mut self) -> (u64, [u8; 32]) {
        let taken = (self.next, derive(&self.key, b"message"));
        self.key = derive(&self.key, b"chain");
        self.next += 1;
        taken
    }
}

/// The receiving half: where the chain stands, and the keys of the messages that were jumped over.
#[derive(Clone)]
struct Receiving {
    chain: Chain,
    skipped: BTreeMap<u64, [u8; 32]>,
}

/// What there is for a message's number.
enum Key {
    Use([u8; 32]),
    /// Opened already, or too old to have been kept.
    Gone,
    /// Further ahead than is derived for one frame.
    TooFar,
}

impl Receiving {
    /// The key for message `n`, moving the chain past it; the keys of the messages jumped over are kept (the newest [`SKIPPED`] of them).
    fn key_for(&mut self, n: u64) -> Key {
        if n < self.chain.next {
            return self.skipped.remove(&n).map_or(Key::Gone, Key::Use);
        }
        if n - self.chain.next > MAX_JUMP {
            return Key::TooFar;
        }
        loop {
            let (i, key) = self.chain.step();
            if i == n {
                while self.skipped.len() > SKIPPED {
                    self.skipped.pop_first();
                }
                return Key::Use(key);
            }
            if n - i <= SKIPPED as u64 {
                self.skipped.insert(i, key);
            }
        }
    }
}

/// The keys of one pair of peers, for one offer of each.
#[derive(Clone)]
struct Link {
    /// Names the key on the wire.
    kid: [u8; KID],
    /// Authenticates a frame's header (which key, which number) before any message key is derived for it.
    header: [u8; 32],
    send: Chain,
    recv: Receiving,
}

/// What this peer offers another, and the secrets behind it. The one-time keys exist only in memory, and only until the keys they led to are in use.
#[derive(Clone)]
struct Mine {
    /// The offer as sent: the ciphertext, the one-time X25519 public key, the one-time ML-KEM public key.
    offer: Vec<u8>,
    hash: [u8; KID],
    /// The secret inside the ciphertext to the peer's identity.
    secret: [u8; 32],
    once_x: StaticSecret,
    once_dk: Dk,
}

impl Mine {
    fn new(to: &PublicIdentity) -> Option<Self> {
        let encoded = Encoded::<Ek>::try_from(to.kem.as_slice()).ok()?;
        let (ciphertext, secret) = Ek::from_bytes(&encoded).encapsulate(&mut OsRng).ok()?;
        let once_x = StaticSecret::from(random32());
        let (once_dk, once_ek) = MlKem768::generate(&mut OsRng);
        let offer = [
            ciphertext.as_slice(),
            PublicKey::from(&once_x).as_bytes(),
            once_ek.as_bytes().as_slice(),
        ]
        .concat();
        Some(Self {
            hash: short(&Sha256::digest(&offer)),
            offer,
            secret: secret.into(),
            once_x,
            once_dk,
        })
    }
}

/// An offer received in a peer's name, and this peer's answer to it.
#[derive(Clone)]
struct Theirs {
    offer: Vec<u8>,
    hash: [u8; KID],
    /// This peer's ciphertext to the offer's one-time ML-KEM key, and the secret in it.
    answer: Vec<u8>,
    answer_secret: [u8; 32],
    /// The name of the keys it led to, once the peer's answer to this peer's offer has come.
    link: Option<[u8; KID]>,
}

/// What is known of one trusted peer.
#[derive(Clone)]
struct Peer {
    public: PublicIdentity,
    /// The X25519 agreement of the two identities.
    agreed: [u8; 32],
    mine: Mine,
    /// The peer's offers, newest last.
    theirs: Vec<Theirs>,
    /// The keys shared with the peer: normally one set; for a moment after a restart or a change of keys, the old and the new.
    links: Vec<Link>,
    /// The keys a message from the peer has proven.
    confirmed: Option<[u8; KID]>,
    hello_again_at: Option<u64>,
}

fn short(hash: &[u8]) -> [u8; KID] {
    let mut out = [0u8; KID];
    out.copy_from_slice(&hash[..KID]);
    out
}

fn random32() -> [u8; 32] {
    let mut out = [0u8; 32];
    OsRng.fill_bytes(&mut out);
    out
}

/// Two names, each with its length, so that no two pairs of names give the same bytes.
fn names(a: &str, b: &str) -> Vec<u8> {
    let mut out = Vec::new();
    for n in [a, b] {
        out.extend((n.len() as u64).to_le_bytes());
        out.extend(n.as_bytes());
    }
    out
}

/// The key that authenticates hellos from `sender` to `receiver`: from the X25519 agreement of the two identities, so only they can make one.
fn hello_key(peer: &Peer, sender: &str, receiver: &str) -> Option<XChaCha20Poly1305> {
    let mut key = [0u8; 32];
    Hkdf::<Sha256>::new(Some(b"church-seal v1 hello"), &peer.agreed)
        .expand(&names(sender, receiver), &mut key)
        .ok()?;
    Some(XChaCha20Poly1305::new(&key.into()))
}

/// A tag over `data` and nothing else, under `key`.
fn tag(key: &XChaCha20Poly1305, nonce: &XNonce, data: &[u8]) -> Option<Vec<u8>> {
    key.encrypt(
        nonce,
        Payload {
            msg: &[],
            aad: data,
        },
    )
    .ok()
}

fn tag_is_right(key: &XChaCha20Poly1305, nonce: &[u8], data: &[u8], tag: &[u8]) -> bool {
    key.decrypt(
        XNonce::from_slice(nonce),
        Payload {
            msg: tag,
            aad: data,
        },
    )
    .is_ok()
}

/// `me`'s hello for a peer: its offer, its answer to the peer's newest offer (if it has one), and whether it has the peer's answer to its own.
fn hello(me: &str, node: &str, peer: &Peer) -> Option<Vec<u8>> {
    let mut body = [&[HELLO][..], &peer.mine.offer].concat();
    match peer.theirs.last() {
        Some(theirs) => {
            body.extend(theirs.hash);
            body.push(u8::from(theirs.link.is_some()));
            body.extend(&theirs.answer);
        }
        None => body.extend([0u8; KID + 1]),
    }
    let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
    let tag = tag(&hello_key(peer, me, node)?, &nonce, &body)?;
    Some([body.as_slice(), &nonce, &tag].concat())
}

/// An answer to `offer`: a secret encapsulated to its one-time ML-KEM key.
fn answer(offer: &[u8]) -> Option<Theirs> {
    let ek = Encoded::<Ek>::try_from(&offer[CT_LEN + 32..]).ok()?;
    let (ciphertext, secret) = Ek::from_bytes(&ek).encapsulate(&mut OsRng).ok()?;
    Some(Theirs {
        offer: offer.to_vec(),
        hash: short(&Sha256::digest(offer)),
        answer: ciphertext.to_vec(),
        answer_secret: secret.into(),
        link: None,
    })
}

/// The keys `me` and `node` share for one offer of each, given the peer's answer to this peer's offer. Both sides compute the same from their halves.
fn make_link(
    me: &str,
    identity: &Identity,
    node: &str,
    peer: &Peer,
    theirs: &Theirs,
    their_answer: &[u8],
) -> Option<Link> {
    let (their_ct, rest) = theirs.offer.split_at(CT_LEN);
    let their_once_x: [u8; 32] = rest[..32].try_into().ok()?;
    let decapsulate = |dk: &Dk, ct: &[u8]| -> Option<[u8; 32]> {
        // never fails for a ciphertext of the right length: a wrong one gives a secret nobody else has
        let ct = Ciphertext::<MlKem768>::try_from(ct).ok()?;
        Some(dk.decapsulate(&ct).ok()?.into())
    };
    let to_my_identity = decapsulate(&identity.dk, their_ct)?;
    let to_my_once = decapsulate(&peer.mine.once_dk, their_answer)?;
    let once = peer
        .mine
        .once_x
        .diffie_hellman(&PublicKey::from(their_once_x));
    if !once.was_contributory() {
        return None;
    }
    // one order for both sides: by name
    let i_am_first = me < node;
    let pick = |mine: &[u8], theirs: &[u8]| -> Vec<u8> {
        if i_am_first {
            [mine, theirs].concat()
        } else {
            [theirs, mine].concat()
        }
    };
    let secrets = [
        peer.agreed.as_slice(),
        &pick(&peer.mine.secret, &to_my_identity),
        once.as_bytes(),
        &pick(&theirs.answer_secret, &to_my_once),
    ]
    .concat();
    // the keys are bound to who the two are (names and identities) and to everything they exchanged
    let (first, second) = if i_am_first { (me, node) } else { (node, me) };
    let exchanged = [
        pick(&peer.mine.offer, &theirs.offer),
        pick(&theirs.answer, their_answer),
    ]
    .concat();
    let context = [
        names(first, second),
        pick(&identity.public.fingerprint(), &peer.public.fingerprint()),
        Sha256::digest(&exchanged).to_vec(),
    ]
    .concat();
    let kdf = Hkdf::<Sha256>::new(Some(b"church-seal v1"), &secrets);
    let key = |label: &[u8]| -> Option<[u8; 32]> {
        let mut out = [0u8; 32];
        kdf.expand_multi_info(&[&context, label], &mut out).ok()?;
        Some(out)
    };
    let (first_to_second, second_to_first) = (key(b"first to second")?, key(b"second to first")?);
    let (send, recv) = if i_am_first {
        (first_to_second, second_to_first)
    } else {
        (second_to_first, first_to_second)
    };
    Some(Link {
        kid: short(&key(b"key id")?),
        header: key(b"header")?,
        send: Chain { key: send, next: 0 },
        recv: Receiving {
            chain: Chain { key: recv, next: 0 },
            skipped: BTreeMap::new(),
        },
    })
}

/// What [`Channel::seal`] made.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Sealing {
    /// What to send to the peer, in this order.
    pub frames: Vec<Vec<u8>>,
    /// Whether the message is in `frames`. `false`: the peer is not trusted (nothing to send), or there is no key yet (a hello is in `frames`; send the
    /// message again once the peer has answered).
    pub sealed: bool,
}

/// What [`Channel::open`] found.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Opened {
    /// The message, when the frame carried one and it was genuine and new.
    pub message: Option<Vec<u8>>,
    /// Frames to send back to the peer (the handshake going on).
    pub reply: Vec<Vec<u8>>,
    /// The frame was refused: from a peer not trusted, not made with keys this peer shares, altered, or a repeat.
    pub rejected: bool,
}

/// One peer's end of the secure channels it has with the peers it trusts. See the [crate] for what it gives.
///
/// It is a state machine with no input or output: [`seal`](Self::seal) and [`open`](Self::open) turn bytes into bytes and tell you what to send.
/// One `Channel` is used from one place at a time (`&mut self`); put it behind a lock or in an actor to share it.
pub struct Channel {
    me: String,
    identity: Identity,
    peers: HashMap<String, Peer>,
    rejected: u64,
    not_sent: u64,
}

/// Never shows a secret.
impl std::fmt::Debug for Channel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Channel")
            .field("name", &self.me)
            .field("identity", &self.identity.public)
            .field("peers", &self.peers.len())
            .field("rejected", &self.rejected)
            .finish_non_exhaustive()
    }
}

impl Channel {
    /// The channels of the peer called `me` with `identity`, trusting nobody yet: see [`trust`](Self::trust).
    #[must_use]
    pub fn new(me: &str, identity: Identity) -> Self {
        Self {
            me: me.to_string(),
            identity,
            peers: HashMap::new(),
            rejected: 0,
            not_sent: 0,
        }
    }

    /// This peer's public identity.
    #[must_use]
    pub fn public(&self) -> PublicIdentity {
        self.identity.public()
    }

    /// Talk to `peer`, which must hold the secret half of `public`. Calling it again for a peer replaces what was trusted and makes the pair agree on
    /// new keys (so it is also how to change keys while running). Returns whether `public` is usable: a malformed one, or this peer's own name, is
    /// refused.
    pub fn trust(&mut self, peer: &str, public: &PublicIdentity) -> bool {
        if peer == self.me {
            return false;
        }
        let shared = self.identity.x.diffie_hellman(&PublicKey::from(public.x));
        // a public key of low order would make the agreement the same for everyone
        if !shared.was_contributory() {
            return false;
        }
        let Some(mine) = Mine::new(public) else {
            return false;
        };
        self.peers.insert(
            peer.to_string(),
            Peer {
                public: public.clone(),
                agreed: shared.to_bytes(),
                mine,
                theirs: Vec::new(),
                links: Vec::new(),
                confirmed: None,
                hello_again_at: None,
            },
        );
        true
    }

    /// Stop talking to `peer`: its frames are refused from now on. Whether it was trusted.
    pub fn distrust(&mut self, peer: &str) -> bool {
        self.peers.remove(peer).is_some()
    }

    /// Whether `peer` is trusted.
    #[must_use]
    pub fn trusts(&self, peer: &str) -> bool {
        self.peers.contains_key(peer)
    }

    /// Whether there are keys to seal a message for `peer` with now.
    #[must_use]
    pub fn is_ready(&self, peer: &str) -> bool {
        self.peers.get(peer).is_some_and(|p| !p.links.is_empty())
    }

    /// Frames refused on arrival so far.
    #[must_use]
    pub fn rejected(&self) -> u64 {
        self.rejected
    }

    /// Messages not sealed so far: for a peer not trusted, or while no key was agreed yet.
    #[must_use]
    pub fn not_sent(&self) -> u64 {
        self.not_sent
    }

    /// Seal `message` for `peer`. See [`Sealing`] for what comes back; each call uses a fresh key, so a message that has to go again is sealed again.
    pub fn seal(&mut self, peer: &str, message: &[u8]) -> Sealing {
        let Some(state) = self.peers.get_mut(peer) else {
            self.not_sent += 1;
            return Sealing::default();
        };
        if state.links.is_empty() {
            // no key yet: say hello
            self.not_sent += 1;
            return Sealing {
                frames: hello(&self.me, peer, state).into_iter().collect(),
                sealed: false,
            };
        }
        // normally one set of keys. After a peer's restart there are two for a moment, and which one the peer has shows only when it answers: until
        // then, under each
        let frames: Vec<Vec<u8>> = state
            .links
            .iter_mut()
            .filter_map(|link| {
                let (n, key) = link.send.step();
                let header = [&[DATA][..], &link.kid, &n.to_le_bytes()].concat();
                let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
                let header_tag = tag(
                    &XChaCha20Poly1305::new(&link.header.into()),
                    &nonce,
                    &header,
                )?;
                let sealed = XChaCha20Poly1305::new(&key.into())
                    .encrypt(
                        &nonce,
                        Payload {
                            msg: message,
                            aad: &header,
                        },
                    )
                    .ok()?;
                Some([header.as_slice(), &nonce, &header_tag, &sealed].concat())
            })
            .collect();
        Sealing {
            sealed: !frames.is_empty(),
            frames,
        }
    }

    /// Take a frame that arrived in `peer`'s name. `now_ms` is any clock that does not go back (it only spaces out the hellos sent in answer to
    /// frames that cannot be opened). See [`Opened`] for what comes back.
    pub fn open(&mut self, peer: &str, frame: &[u8], now_ms: u64) -> Opened {
        let opened = match frame.first() {
            Some(&HELLO) => self.take_hello(peer, frame).map(|reply| Opened {
                reply: reply.into_iter().collect(),
                ..Opened::default()
            }),
            Some(&DATA) => Some(self.take_data(peer, frame, now_ms)),
            _ => None,
        }
        .unwrap_or(Opened {
            rejected: true,
            ..Opened::default()
        });
        if opened.rejected {
            self.rejected += 1;
        }
        opened
    }

    /// Take a hello. `None` when it is not one the two identities could have made; otherwise the hello to answer with, if the peer still lacks
    /// something from this peer.
    fn take_hello(&mut self, from: &str, hello_frame: &[u8]) -> Option<Option<Vec<u8>>> {
        let peer = self.peers.get_mut(from)?;
        let (body, end) = hello_frame.split_last_chunk::<{ NONCE + TAG }>()?;
        let (nonce, tag) = end.split_at(NONCE);
        if !tag_is_right(&hello_key(peer, from, &self.me)?, nonce, body, tag) {
            return None;
        }
        let rest = body.get(1..)?;
        let (offer, rest) = rest.split_at_checked(OFFER)?;
        let (answers, rest) = rest.split_first_chunk::<KID>()?;
        let (has_my_answer, their_answer) = rest.split_first()?;
        let hash = short(&Sha256::digest(offer));
        let known = peer.theirs.iter().position(|t| t.hash == hash);
        if let Some(i) = known
            && peer.theirs[i].link.is_some()
            && peer.theirs[i].link == peer.confirmed
        {
            // a late copy of a hello whose keys are in use: nothing to do, and nothing to answer
            return Some(None);
        }
        let mut theirs = match known {
            Some(i) => peer.theirs.remove(i),
            None => answer(offer)?,
        };
        let answers_mine = *answers == peer.mine.hash;
        if theirs.link.is_none()
            && answers_mine
            && their_answer.len() == CT_LEN
            && let Some(link) =
                make_link(&self.me, &self.identity, from, peer, &theirs, their_answer)
        {
            theirs.link = Some(link.kid);
            peer.links.push(link);
        }
        if peer.theirs.len() >= OFFERS {
            let dropped = peer.theirs.remove(0);
            if dropped.link != peer.confirmed {
                peer.links.retain(|l| Some(l.kid) != dropped.link);
            }
        }
        peer.theirs.push(theirs);
        // the peer lacks this peer's offer, or its answer to the offer just taken: say it
        Some(if answers_mine && *has_my_answer == 1 {
            None
        } else {
            hello(&self.me, from, peer)
        })
    }

    fn take_data(&mut self, from: &str, frame: &[u8], now_ms: u64) -> Opened {
        let refused = Opened {
            rejected: true,
            ..Opened::default()
        };
        let Some(peer) = self.peers.get_mut(from) else {
            return refused;
        };
        let parsed = (|| {
            let (header, rest) = frame.split_first_chunk::<{ 1 + KID + 8 }>()?;
            let (nonce, rest) = rest.split_first_chunk::<NONCE>()?;
            let (header_tag, sealed) = rest.split_first_chunk::<TAG>()?;
            let kid: [u8; KID] = header[1..=KID].try_into().ok()?;
            let n = u64::from_le_bytes(header[1 + KID..].try_into().ok()?);
            Some((header, nonce, header_tag, sealed, kid, n))
        })();
        let Some((header, nonce, header_tag, sealed, kid, n)) = parsed else {
            return refused;
        };
        let Some(link) = peer.links.iter_mut().find(|l| l.kid == kid) else {
            // sealed with keys this peer does not have: it, or the other, has restarted. Say hello (not for every such frame: they may be junk)
            let due = peer
                .hello_again_at
                .is_none_or(|t| now_ms.saturating_sub(t) >= HELLO_AGAIN_MS);
            let mut out = refused;
            if due {
                peer.hello_again_at = Some(now_ms);
                out.reply = hello(&self.me, from, peer).into_iter().collect();
            }
            return out;
        };
        // which key and which number, said by the peer and nobody else: only then is anything derived
        if !tag_is_right(
            &XChaCha20Poly1305::new(&link.header.into()),
            nonce,
            header,
            header_tag,
        ) {
            return refused;
        }
        // on a copy: the chain moves only for a message that opens
        let mut receiving = link.recv.clone();
        let key = match receiving.key_for(n) {
            Key::Use(key) => key,
            Key::Gone => return refused,
            Key::TooFar => {
                // more was lost in a row than is derived for one frame: new keys instead
                let mut out = refused;
                if let Some(mine) = Mine::new(&peer.public) {
                    peer.mine = mine;
                    peer.theirs.clear();
                    peer.links.clear();
                    peer.confirmed = None;
                    out.reply = hello(&self.me, from, peer).into_iter().collect();
                }
                return out;
            }
        };
        let Ok(message) = XChaCha20Poly1305::new(&key.into()).decrypt(
            XNonce::from_slice(nonce),
            Payload {
                msg: sealed,
                aad: header,
            },
        ) else {
            return refused;
        };
        link.recv = receiving;
        // only the peer could have sealed it: these are the keys in use. Older ones are done with, and so is everything that could make these again:
        // the one-time secrets behind this peer's offer (a new offer takes its place, for the next handshake) and the secret in its answer
        if peer.confirmed != Some(kid) {
            peer.confirmed = Some(kid);
            peer.links.retain(|l| l.kid == kid);
            peer.theirs.retain(|t| t.link == Some(kid));
            for theirs in &mut peer.theirs {
                theirs.answer_secret = [0; 32];
            }
            if let Some(mine) = Mine::new(&peer.public) {
                peer.mine = mine;
            }
        }
        Opened {
            message: Some(message),
            ..Opened::default()
        }
    }
}

#[cfg(test)]
mod tests;

/// The README's examples are compiled and run with the doc tests, so they cannot go stale.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
