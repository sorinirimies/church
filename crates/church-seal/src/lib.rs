//! A secure channel between named peers: you give it bytes for a peer and get sealed bytes to send; you give it bytes that arrived and get the message
//! back, or a handshake reply to send. It does no input or output, reads no clock (see *Time*) and draws its random numbers from a generator you can give it, so it
//! works over anything that moves bytes (MQTT, UDP, a socket, a file) and in a simulation.
//!
//! **Security status:** the protocol and implementation have not had an independent cryptographic review or formal verification. The `ml-kem` implementation is
//! unaudited, and there is no independently verified second implementation. Test vectors are not a security proof.
//!
//! ```
//! # #[cfg(feature = "std")]
//! # {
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
//! # }
//! ```
//!
//! # What it gives
//!
//! - **Secrecy and integrity** of every message (ChaCha20-Poly1305, a key per message).
//! - **Identities.** A peer speaks only in its own name, and only to peers that trust its public identity.
//! - **Post-quantum, hybrid.** An [`Identity`] is an X25519 key and an ML-KEM-768 key (FIPS 203). The keys of a pair need both: breaking X25519 (a
//!   quantum computer, also a future one fed traffic recorded today) is not enough, and neither is a flaw in ML-KEM.
//! - **Forward secrecy, per message.** Every message has a key of its own, derived from the one before and then forgotten, and the secrets of the handshake are
//!   thrown away once it has done its work. Someone who takes over a running peer, identities and memory and all, cannot read what was sent before.
//! - **No replays.** A message is opened once, and a hello is taken once (hellos are numbered: a recorded one played back is refused unread). A
//!   message recorded earlier is useless, also against a peer that has restarted.
//! - **Loss, repeats and reordering are expected.** A message that arrives late is opened if it is among the last [`Settings::max_skipped`] that were jumped
//!   over; a peer that restarts is reached again without anyone doing anything.
//! - **Cheap to refuse.** A frame says which keys and which number it is under, with a tag of its own: junk is refused with one hash before any key is derived.
//! - **Proof of possession.** [`PublicIdentity::challenge`] and [`Identity::prove`]: a question only the holder of both secret keys can answer, for a server
//!   that must know who it is talking to before it keeps any state.
//!
//! # Time
//!
//! [`church_clock::Clock`] is the type for it: [`Channel::open_by`] and [`Channel::key_age_by`] take one.
//!
//! Every `now_ms` this crate takes is **monotonic milliseconds since any fixed start** (what `church_resilience::Clock::now_ms` gives, or
//! `Instant::elapsed`), never the wall clock. It is only subtracted from an earlier one given to the same channel: for the spacing of answers, the age
//! of keys and the window of the hello budget. The one wall-clock reading is internal and only with `std`: [`Channel::with`] numbers its first hello from
//! the microseconds since 1970. A wall clock can move backwards or advance by less than the numbers issued; persist and restore channel state across restarts
//! to preserve the numbering (without `std`, alternatively provide a persistent start with [`Channel::numbering_hellos_from`]).
//!
//! # On the open network
//!
//! [`Settings::exposed`] is the preset for a peer a stranger can reach: no answers to unknown keys (a forged source address cannot aim a 3 kB reply at
//! someone else), a slower answer to a played-back hello, and a budget of hellos per second so that a flood costs a bounded amount of key agreement.
//! Store [`Channel::hellos_seen_from`] across restarts.
//!
//! # What it does not
//!
//! - **Recovery after a break-in.** Someone who copies a peer's memory can read what that peer receives from then on, until the pair makes new keys
//!   ([`Channel::rekey`], [`Channel::expire`], or a restart). Call `rekey` on a timer ([`Channel::key_age_ms`]) to bound how long that lasts.
//! - **Post-quantum hellos without a pre-shared key.** A hello carries a tag keyed from the X25519 agreement of the two identities. Someone who can break X25519
//!   could forge hellos: not read or forge messages (the keys need the ML-KEM secrets too), but make a peer do a handshake for nothing. With a key the two share
//!   ([`Channel::trust_with_psk`]) the hellos are safe from that too.
//! - **Delivery.** A message that could not be sealed yet, or was refused on arrival, is yours to send again.
//! - **Hiding who talks to whom, or how much.**
//! - **Groups.** It is between two peers; one message for many readers needs a key per reader.
//!
//! # On the wire
//!
//! Three hellos and a short confirmation (about 9 kB together) the first time two peers talk, and again on a [`Channel::rekey`]; after that [`OVERHEAD`] bytes
//! on top of each message.

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

mod resume;
mod state;
#[cfg(feature = "std")]
pub use state::FileStateStore;
pub use state::{StateError, StateStore};
#[cfg(feature = "std")]
extern crate std;

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::string::{String, ToString};
use alloc::vec;
use alloc::vec::Vec;
use chacha20poly1305::aead::{Aead, AeadInOut, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use hkdf::Hkdf;
use hmac::{Hmac, Mac};
use ml_kem::kem::{Decapsulate, KeyExport, TryKeyInit};
use ml_kem::ml_kem_768::{Ciphertext, DecapsulationKey as Dk, EncapsulationKey as Ek};
use ml_kem::{B32, Seed, SharedKey};
#[cfg(feature = "std")]
use rand_core::OsRng;
use rand_core::{CryptoRng, CryptoRngCore, RngCore};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::{Zeroize, Zeroizing};

/// The random-number traits a generator for [`Channel::with`] and [`Identity::generate_with`] implements (`rand_core` 0.6), so you need not match the
/// version yourself.
pub use rand_core;

/// The length of an ML-KEM-768 public key and of its ciphertext.
const EK_LEN: usize = 1184;
const CT_LEN: usize = 1088;
/// What a peer offers another: a ciphertext to the other's identity, and a one-time X25519 key and ML-KEM key.
const OFFER: usize = CT_LEN + 32 + EK_LEN;
const HELLO: u8 = 1;
const DATA: u8 = 2;
/// "I have the keys you made with me": sent once a handshake is done on this side, so the other side starts using them.
const CONFIRM: u8 = 3;
/// A request to make new keys from a kept root, and its answer: see [`resume`].
const RESUME_REQ: u8 = 4;
const RESUME_ACK: u8 = 5;
/// The sizes of those frames.
const REQ_LEN: usize = 1 + 8 + 8 + 16 + TAG;
const ACK_LEN: usize = 1 + 8 + 8 + 16 + 16 + TAG;
/// The bytes of a hash that names an offer.
const HASH: usize = 16;
/// The bytes that name a pair's keys on the wire.
const KEY_ID: usize = 8;
const TAG: usize = 16;
/// A data frame's header: its kind, the keys it is under, its number.
const HEADER: usize = 1 + KEY_ID + 8;
/// Rekey before any chain reaches this many messages, independently of counter wraparound.
const MESSAGE_LIMIT: u64 = 1 << 32;
/// Offers of a peer kept at a time (the one in use, and newer ones not yet proven by a message).
const OFFERS: usize = 4;

/// The bytes a sealed message is longer than the message: a header (kind, keys, number), a tag over the header, and the tag of the message.
pub const OVERHEAD: usize = HEADER + TAG + TAG;

/// The length of a challenge made by [`PublicIdentity::challenge`].
pub const CHALLENGE_LEN: usize = 32 + CT_LEN;

/// How a [`Channel`] behaves where there is a choice to make.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    /// How many message keys are kept, per peer, for messages that were jumped over (lost, or still on their way). A message older than that cannot be
    /// opened any more. 32 bytes each. Default 256; a VPN whose traffic moves between a direct path and a relay wants a few thousand.
    pub max_skipped: usize,
    /// The furthest a message may be ahead of the last one opened. Beyond it the two peers make new keys instead of deriving that many (which would let one
    /// frame cost a lot of work). Default 65 536.
    pub max_jump: u64,
    /// Whether a data frame under keys this peer does not have is answered with a hello (2.3 to 3.4 kB). That is how a peer that restarted is reached again
    /// without anyone doing anything. **Turn it off on a network where the sender's address can be forged** (UDP): there a small frame with a forged source
    /// makes this peer send a large reply to whoever was named. Then make new keys another way: [`Channel::rekey`] when the transport says the peer is back.
    /// Default on.
    pub answer_unknown_keys: bool,
    /// The least time between two hellos sent in answer to unreadable frames from one peer, and between two answers to hellos that bring nothing new
    /// (sent again, or a recording played back). Default 250 ms.
    pub hello_again_ms: u64,
    /// The most hellos this channel does key agreement for in one `hello_window_ms`, from all peers together (0 is no limit). A hello that is from a trusted
    /// peer (its tag is right) and numbered above the last one taken costs X25519 and ML-KEM-768 (about 300 microseconds), so a flood of those is a way
    /// to burn this peer's CPU; only the holder of that peer's hello key can send one. Over the limit such a hello is refused at once, with no work done
    /// (counted in [`Channel::rejected`] and [`Channel::hellos_shed`]) and **not marked as seen**, so the peer's next hello is looked at.
    /// A hello with a wrong tag, from an unknown name, or a replay costs next to nothing and uses none of the budget: forged hellos cannot lock a
    /// peer out. [`hello_again_ms`](Self::hello_again_ms) spaces the answers. Default 0, no limit; [`Settings::exposed`] sets one.
    pub max_hellos_per_window: u32,
    /// The length of the window `max_hellos_per_window` counts in, in the milliseconds of the `now_ms` given to [`Channel::open`]. Default 1 000.
    pub hello_window_ms: u64,
    /// After this many milliseconds of sending (with [`Channel::seal_at`]) and hearing **nothing** from a peer, [`Channel::wants_rekey`] says to start new keys. A peer
    /// that dropped the keys (it restarted, or it is an exposed peer that does not answer frames under keys it does not know) is silent in a way that
    /// looks like a slow network from here; new keys are the way back. 0 is never (the default: a caller that has its own timer need not use it).
    pub silent_rekey_ms: u64,
    /// Make new keys from a kept secret instead of the full handshake when a peer has no keys and one is held (see the specification, section 6A): two small frames, not 9 kB. Off by
    /// default. The secret is a key: store [`Channel::export_sessions`] where secrets are stored. A peer that does not know it ignores the frames, and the full
    /// handshake happens when resuming cannot.
    pub resume: bool,
    /// Requests to resume that may go unanswered before the secret is dropped and the full handshake is used (the peer has lost it). Default 3.
    pub resume_attempts: u32,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            max_skipped: 256,
            max_jump: 1 << 16,
            answer_unknown_keys: true,
            hello_again_ms: 250,
            max_hellos_per_window: 0,
            hello_window_ms: 1_000,
            silent_rekey_ms: 0,
            resume: false,
            resume_attempts: 3,
        }
    }
}

impl Settings {
    /// The settings for a peer a stranger can reach (a public UDP port, a relay, a coordinator): the safe values, so that taking them is the easy way.
    ///
    /// - [`answer_unknown_keys`](Self::answer_unknown_keys) is off: a forged source address cannot make this peer send a 3 kB reply to someone else.
    ///   Reach a peer that restarted with [`Channel::rekey`] instead.
    /// - [`hello_again_ms`](Self::hello_again_ms) is 1 000: a recorded hello played back draws at most one reply a second.
    /// - [`max_hellos_per_window`](Self::max_hellos_per_window) is 64 authenticated handshakes and resumptions per second.
    /// - [`max_jump`](Self::max_jump) is 4 096 ratchet steps per frame; larger gaps require rekeying.
    ///
    /// What a preset cannot do for you: keep [`Channel::hellos_seen_from`] across a restart (store it, give it back with
    /// [`Channel::remember_hellos_from`]) so that a hello recorded in the last life is not answered in the next. And measure: 64 is a starting point
    /// for a few hundred peers, not a number from your network.
    #[must_use]
    pub fn exposed() -> Self {
        Self {
            answer_unknown_keys: false,
            hello_again_ms: 1_000,
            max_hellos_per_window: 64,
            max_jump: 4_096,
            silent_rekey_ms: 10_000,
            ..Self::default()
        }
    }
}

/// A peer's secret identity: an X25519 key and an ML-KEM-768 key, both made from 96 secret bytes. Keep those bytes like a private key.
pub struct Identity {
    seed: [u8; 96],
    x: StaticSecret,
    dk: Dk,
    public: PublicIdentity,
}

/// Never shows the secret.
impl core::fmt::Debug for Identity {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Identity")
            .field("public", &self.public)
            .finish_non_exhaustive()
    }
}

impl Drop for Identity {
    /// Overwrite the seed (the keys made from it are overwritten by their own types).
    fn drop(&mut self) {
        self.seed.zeroize();
    }
}

impl Identity {
    /// A new identity from the system's random numbers (with the standard library; without it, [`generate_with`](Self::generate_with) a hardware
    /// random source).
    #[cfg(feature = "std")]
    #[must_use]
    pub fn generate() -> Self {
        Self::generate_with(&mut OsRng)
    }

    /// A new identity from `rng`: a seeded generator gives the same identity every time, for tests and simulations.
    pub fn generate_with(rng: &mut impl CryptoRngCore) -> Self {
        let mut seed = [0u8; 96];
        rng.fill_bytes(&mut seed);
        let identity = Self::from_secret_bytes(&seed);
        seed.zeroize();
        identity
    }

    /// The identity these 96 secret bytes stand for (as given by [`secret_bytes`](Self::secret_bytes)): the same bytes, the same identity.
    #[must_use]
    pub fn from_secret_bytes(seed: &[u8; 96]) -> Self {
        let mut x_seed = [0u8; 32];
        x_seed.copy_from_slice(&seed[..32]);
        let x = StaticSecret::from(x_seed);
        x_seed.zeroize();
        let mut kem_seed = Zeroizing::new(Seed::default());
        kem_seed.copy_from_slice(&seed[32..]);
        let dk = Dk::from_seed(*kem_seed);
        let public = PublicIdentity {
            x: PublicKey::from(&x).to_bytes(),
            kem: dk.encapsulation_key().to_bytes().to_vec(),
        };
        Self {
            seed: *seed,
            x,
            dk,
            public,
        }
    }

    /// A **sub-identity** for `label`: a full identity (both key pairs) made from this one's secret with HKDF-SHA256 (salt `"church-seal v2 derive"`, info the label), so
    /// that one stored secret gives a separate identity per protocol, device or purpose. The same secret and label always give the same sub-identity; another label gives
    /// one with nothing in common, and nothing about the parent or a sibling can be worked out from it (HKDF is one way). The sub-identity is trusted by its peers
    /// like any other: give them `derive(label).public()`, not the parent's.
    ///
    /// # Panics
    ///
    /// Never in practice: 96 bytes is far below what HKDF-SHA256 can give.
    #[must_use]
    pub fn derive(&self, label: &str) -> Self {
        let mut seed = [0u8; 96];
        Hkdf::<Sha256>::new(Some(b"church-seal v2 derive"), &self.seed)
            .expand(label.as_bytes(), &mut seed)
            .expect("96 bytes is within what HKDF-SHA256 can give");
        let identity = Self::from_secret_bytes(&seed);
        seed.zeroize();
        identity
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

    /// The answer to a `challenge` made by [`PublicIdentity::challenge`] for this identity, with the same `context`. `None` for bytes that are not a
    /// challenge. Answering needs both secret keys.
    #[must_use]
    pub fn prove(&self, challenge: &[u8], context: &[u8]) -> Option<[u8; 32]> {
        let (eph, ct) = challenge.split_first_chunk::<32>()?;
        let dh = self.x.diffie_hellman(&PublicKey::from(*eph));
        if !dh.was_contributory() {
            return None;
        }
        let ct = Ciphertext::try_from(ct).ok()?;
        let mut kem: [u8; 32] = self.dk.decapsulate(&ct).into();
        let answer = possession(dh.as_bytes(), &kem, &self.public, challenge, context);
        kem.zeroize();
        answer
    }
}

/// The answer to a challenge, from both secrets, bound to the identity, the challenge and the context.
fn possession(
    dh: &[u8; 32],
    kem: &[u8; 32],
    who: &PublicIdentity,
    challenge: &[u8],
    context: &[u8],
) -> Option<[u8; 32]> {
    let mut secrets = [*dh, *kem].concat();
    let kdf = Hkdf::<Sha256>::new(Some(b"church-seal v2 possession"), &secrets);
    secrets.zeroize();
    let mut out = [0u8; 32];
    kdf.expand_multi_info(
        &[&who.fingerprint(), &Sha256::digest(challenge), context],
        &mut out,
    )
    .ok()?;
    Some(out)
}

/// What the maker of a challenge keeps, to check the answer against. Never shown.
pub struct Expected([u8; 32]);

impl core::fmt::Debug for Expected {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("Expected(..)")
    }
}

impl Drop for Expected {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl Expected {
    /// Whether `answer` is the right one (compared in constant time).
    #[must_use]
    pub fn verify(&self, answer: &[u8; 32]) -> bool {
        self.0.ct_eq(answer).into()
    }
}

/// A peer's public identity: what other peers need to trust it. Not secret; it must reach them unaltered (a configuration file, not the network it protects).
#[derive(Clone, PartialEq, Eq)]
pub struct PublicIdentity {
    x: [u8; 32],
    kem: Vec<u8>,
}

/// Shows a short fingerprint, enough to tell two identities apart in a log.
impl core::fmt::Debug for PublicIdentity {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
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

    /// The identity in `bytes` (from [`to_bytes`](Self::to_bytes)); rejects invalid lengths and noncanonical ML-KEM keys.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (x, kem) = bytes.split_first_chunk::<32>()?;
        encapsulation_key(kem)?;
        Some(Self {
            x: *x,
            kem: kem.to_vec(),
        })
    }

    /// SHA-256 of the bytes: compare it by another channel to be sure whose identity this is.
    #[must_use]
    pub fn fingerprint(&self) -> [u8; 32] {
        Sha256::digest(self.to_bytes()).into()
    }

    /// A question ([`CHALLENGE_LEN`] bytes, to send) that only the holder of this identity's two secret keys can answer, and what to check the answer
    /// against. `context` binds the answer to its use (a server's name, a nonce, the time): an answer for one context is no good for another. `None` for an
    /// identity whose keys are not usable.
    #[cfg(feature = "std")]
    #[must_use]
    pub fn challenge(&self, context: &[u8]) -> Option<(Vec<u8>, Expected)> {
        self.challenge_with(context, &mut OsRng)
    }

    /// [`challenge`](Self::challenge) with random numbers from `rng`.
    pub fn challenge_with(
        &self,
        context: &[u8],
        rng: &mut impl CryptoRngCore,
    ) -> Option<(Vec<u8>, Expected)> {
        let mut eph_bytes = [0u8; 32];
        rng.fill_bytes(&mut eph_bytes);
        let eph = StaticSecret::from(eph_bytes);
        eph_bytes.zeroize();
        let dh = eph.diffie_hellman(&PublicKey::from(self.x));
        if !dh.was_contributory() {
            return None;
        }
        let (ct, kem) = encapsulate(&encapsulation_key(&self.kem)?, rng);
        let challenge = [PublicKey::from(&eph).as_bytes().as_slice(), ct.as_slice()].concat();
        let mut kem: [u8; 32] = kem.into();
        let expected = possession(dh.as_bytes(), &kem, self, &challenge, context);
        kem.zeroize();
        Some((challenge, Expected(expected?)))
    }
}

/// Imports an ML-KEM public key with the FIPS 203 modulus check.
fn encapsulation_key(bytes: &[u8]) -> Option<Ek> {
    Ek::new_from_slice(bytes).ok()
}

// Draw randomness through the existing CryptoRngCore API so caller RNGs and
// deterministic vectors stay compatible across rand_core versions.
fn encapsulate(key: &Ek, rng: &mut impl CryptoRngCore) -> (Ciphertext, SharedKey) {
    let mut randomness = Zeroizing::new(B32::default());
    rng.fill_bytes(randomness.as_mut_slice());
    key.encapsulate_deterministic(&randomness)
}

fn generate_kem(rng: &mut impl CryptoRngCore) -> Dk {
    let mut seed = Zeroizing::new(Seed::default());
    // Preserve the two 32-byte draws from the previous library API.
    let (d, z) = seed.as_mut_slice().split_at_mut(32);
    rng.fill_bytes(d);
    rng.fill_bytes(z);
    Dk::from_seed(*seed)
}

/// HMAC-SHA256 over the parts, under `key`.
fn mac(key: &[u8], parts: &[&[u8]]) -> Hmac<Sha256> {
    let mut mac =
        <Hmac<Sha256> as KeyInit>::new_from_slice(key).expect("HMAC accepts any key length");
    for part in parts {
        mac.update(part);
    }
    mac
}

/// The first [`TAG`] bytes of the HMAC.
fn tag(key: &[u8], parts: &[&[u8]]) -> [u8; TAG] {
    let full = mac(key, parts).finalize().into_bytes();
    let mut out = [0u8; TAG];
    out.copy_from_slice(&full[..TAG]);
    out
}

/// Whether `tag` is right (compared in constant time).
fn tag_is_right(key: &[u8], parts: &[&[u8]], tag: &[u8; TAG]) -> bool {
    mac(key, parts).verify_truncated_left(tag).is_ok()
}

/// One step of a key chain: a key for `label`, from `key`. HMAC-SHA256, so the key before cannot be worked out from the key after.
fn derive(key: &[u8; 32], label: &[u8]) -> [u8; 32] {
    mac(key, &[label]).finalize().into_bytes().into()
}

/// The sending half of a ratchet: every message takes a key and moves the chain on.
#[derive(Clone)]
struct Chain {
    key: [u8; 32],
    next: u64,
}

impl Drop for Chain {
    fn drop(&mut self) {
        self.key.zeroize();
    }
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

impl Drop for Receiving {
    fn drop(&mut self) {
        for key in self.skipped.values_mut() {
            key.zeroize();
        }
    }
}

/// What there is for a message's number.
enum Key {
    Use([u8; 32]),
    /// Opened already, or too old to have been kept.
    Gone,
    /// Further ahead than is derived for one frame.
    TooFar,
}

enum OpenData {
    Message(Vec<u8>),
    Rejected,
    TooFar,
}

impl Receiving {
    fn open(&mut self, n: u64, header: &[u8], sealed: &[u8], settings: &Settings) -> OpenData {
        if n >= MESSAGE_LIMIT {
            return OpenData::Rejected;
        }
        // Stage only forward changes. Never copy the retained map or consume a key before authentication.
        let mut staged = (n >= self.chain.next).then(|| Self {
            chain: self.chain.clone(),
            skipped: BTreeMap::new(),
        });
        let key = match &mut staged {
            Some(receiving) => receiving.key_for(n, settings),
            None => self.skipped.get(&n).copied().map_or(Key::Gone, Key::Use),
        };
        let mut key = match key {
            Key::Use(key) => key,
            Key::Gone => return OpenData::Rejected,
            Key::TooFar => return OpenData::TooFar,
        };
        let opened = ChaCha20Poly1305::new(&key.into()).decrypt(
            &Nonce::default(),
            Payload {
                msg: sealed,
                aad: header,
            },
        );
        key.zeroize();
        let Ok(message) = opened else {
            return OpenData::Rejected;
        };
        if let Some(mut receiving) = staged {
            core::mem::swap(&mut self.chain, &mut receiving.chain);
            for (number, key) in core::mem::take(&mut receiving.skipped) {
                self.skipped.insert(number, key);
            }
            self.trim(settings.max_skipped);
        } else if let Some(mut used) = self.skipped.remove(&n) {
            used.zeroize();
        }
        OpenData::Message(message)
    }

    fn trim(&mut self, limit: usize) {
        while self.skipped.len() > limit {
            if let Some((_, mut old)) = self.skipped.pop_first() {
                old.zeroize();
            }
        }
    }

    /// The key for message `n`, moving the chain past it; the keys of the messages jumped over are kept (the newest `max_skipped` of them).
    fn key_for(&mut self, n: u64, settings: &Settings) -> Key {
        if n < self.chain.next {
            return self.skipped.remove(&n).map_or(Key::Gone, Key::Use);
        }
        if n - self.chain.next > settings.max_jump {
            return Key::TooFar;
        }
        loop {
            let (i, key) = self.chain.step();
            if i == n {
                self.trim(settings.max_skipped);
                return Key::Use(key);
            }
            if n - i <= settings.max_skipped as u64 {
                self.skipped.insert(i, key);
            } else {
                let mut unused = key;
                unused.zeroize();
            }
        }
    }
}

/// The keys of one pair of peers, for one offer of each.
#[derive(Clone)]
struct Link {
    /// Names the keys on the wire.
    kid: [u8; KEY_ID],
    authentication: AuthenticationKind,
    proof_seen: bool,
    /// Authenticates a frame's header (which keys, which number) before any message key is derived for it.
    send_header: [u8; 32],
    recv_header: [u8; 32],
    send_confirm: [u8; 32],
    recv_confirm: [u8; 32],
    send: Chain,
    recv: Receiving,
    /// When the keys were made (the caller's clock).
    made_ms: u64,
    /// Which of the pair's keys came first: a frame under older keys never makes them the ones in use again.
    order: u64,
    /// Whether the peer is known to have these keys (it said so, or a frame under them came from it). Only then are messages sealed under them, so the
    /// peer never gets one message under two sets of keys.
    send_ok: bool,
    /// What a resumption starts from ([`Settings::resume`]): derived with the keys, kept only when the keys are proven.
    root: [u8; 32],
}

impl Drop for Link {
    fn drop(&mut self) {
        self.root.zeroize();
        self.send_header.zeroize();
        self.recv_header.zeroize();
        self.send_confirm.zeroize();
        self.recv_confirm.zeroize();
    }
}

/// What this peer offers another, and the secrets behind it. The one-time keys exist only in memory, and only until the keys they led to are in use.
#[derive(Clone)]
struct Mine {
    /// The offer as sent: the ciphertext, the one-time X25519 public key, the one-time ML-KEM public key.
    offer: Vec<u8>,
    hash: [u8; HASH],
    /// The secret inside the ciphertext to the peer's identity.
    secret: [u8; 32],
    once_x: StaticSecret,
    once_dk: Dk,
}

impl Drop for Mine {
    fn drop(&mut self) {
        self.secret.zeroize();
    }
}

impl Mine {
    fn new(to: &PublicIdentity, rng: &mut Rng) -> Option<Self> {
        let (ciphertext, shared) = encapsulate(&encapsulation_key(&to.kem)?, rng);
        let secret = Zeroizing::new(shared);
        let mut once = [0u8; 32];
        rng.fill_bytes(&mut once);
        let once_x = StaticSecret::from(once);
        once.zeroize();
        let once_dk = generate_kem(rng);
        let offer = [
            ciphertext.as_slice(),
            PublicKey::from(&once_x).as_bytes(),
            once_dk.encapsulation_key().to_bytes().as_slice(),
        ]
        .concat();
        Some(Self {
            hash: short(&Sha256::digest(&offer)),
            offer,
            secret: (*secret).into(),
            once_x,
            once_dk,
        })
    }
}

/// An offer received in a peer's name, and this peer's answer to it.
#[derive(Clone)]
struct Theirs {
    offer: Vec<u8>,
    hash: [u8; HASH],
    /// This peer's ciphertext to the offer's one-time ML-KEM key, and the secret in it.
    answer: Vec<u8>,
    answer_secret: [u8; 32],
    /// Whether `answer_secret` is still held (it is wiped once the keys it went into are in use; an answer without it is never sent again).
    live: bool,
    /// The name of the keys it led to, once the peer's answer to this peer's offer has come.
    link: Option<[u8; KEY_ID]>,
    /// Which of this peer's offers those keys were made with: after a rekey this peer has a new offer, and needs new keys with this one.
    link_mine: Option<[u8; HASH]>,
}

impl Drop for Theirs {
    fn drop(&mut self) {
        self.answer_secret.zeroize();
    }
}

/// What is known of one trusted peer.
#[derive(Clone)]
struct Peer {
    public: PublicIdentity,
    /// The X25519 agreement of the two identities.
    agreed: [u8; 32],
    /// A key the two share by other means (all zeros when there is none).
    psk: [u8; 32],
    mine: Mine,
    /// The peer's offers, newest last.
    theirs: Vec<Theirs>,
    /// The keys shared with the peer: normally one set; for a moment after a restart or a change of keys, the old and the new.
    links: Vec<Link>,
    /// The keys a message from the peer has proven.
    confirmed: Option<[u8; KEY_ID]>,
    hello_again_at: Option<u64>,
    /// The highest hello number taken from the peer: a hello numbered no higher is a recording, refused unread.
    hello_seen: Option<u64>,
    /// When a hello that brought nothing new was last answered: a recorded hello played again and again is answered at most once per
    /// [`Settings::hello_again_ms`].
    repeat_answered_at: Option<u64>,
    /// The `order` of the next keys made with the peer.
    next_order: u64,
    /// When the peer last sent anything genuine, and when something was first sealed for it after that (the start of the silence), and when new keys were last asked
    /// for because of it.
    heard_at: Option<u64>,
    silent_since: Option<u64>,
    rekeyed_at: Option<u64>,
    recovery_attempts: u32,
    roots_since: Option<u64>,
    /// The roots a resumption may start from, newest first ([`Settings::resume`]).
    roots: Vec<[u8; 32]>,
    /// The request for a resumption that is waiting for its answer: its number and the root it was made with, and how many have gone unanswered.
    resume_pending: Option<resume::Pending>,
    resume_tries: u32,
}

impl Peer {
    fn add_link(&mut self, link: Link) {
        // Keep established send and receive links while bounding tentative handshakes, including resumptions.
        const MAX_LINKS: usize = OFFERS + 2;
        if self.links.len() >= MAX_LINKS {
            let active_send = self.links.iter().rposition(|link| link.send_ok);
            if let Some(i) = self
                .links
                .iter()
                .enumerate()
                .position(|(i, old)| Some(i) != active_send && Some(old.kid) != self.confirmed)
            {
                let dropped = self.links.remove(i).kid;
                for offer in &mut self.theirs {
                    if offer.link == Some(dropped) {
                        offer.link = None;
                        offer.link_mine = None;
                    }
                }
            }
        }
        self.links.push(link);
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        for root in &mut self.roots {
            root.zeroize();
        }
        self.agreed.zeroize();
        self.psk.zeroize();
    }
}

fn short<const N: usize>(hash: &[u8]) -> [u8; N] {
    let mut out = [0u8; N];
    out.copy_from_slice(&hash[..N]);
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

/// The key of the tags on hellos from `sender` to `receiver`: from the X25519 agreement of the two identities and the key they share, so only they can make one.
fn hello_key(peer: &Peer, sender: &str, receiver: &str) -> [u8; 32] {
    let mut ikm = [peer.agreed, peer.psk].concat();
    let mut key = [0u8; 32];
    Hkdf::<Sha256>::new(Some(b"church-seal v2 hello"), &ikm)
        .expand(&names(sender, receiver), &mut key)
        .expect("32 bytes is a valid HKDF output");
    ikm.zeroize();
    key
}

/// Microseconds since 1970 with the standard library: where a channel numbers its hellos from, so that a restarted peer numbers above its earlier
/// life. Without it there is no clock: 0, and the caller sets the start ([`Channel::numbering_hellos_from`]) from a counter it keeps.
fn wall_clock_micros() -> u64 {
    #[cfg(feature = "std")]
    {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX))
    }
    #[cfg(not(feature = "std"))]
    {
        0
    }
}

/// The next number for a hello: every hello a channel makes has a higher one than the last.
fn next_hello(counter: &mut u64) -> Option<u64> {
    *counter = counter.checked_add(1)?;
    Some(*counter)
}

fn issue_hello(counter: &mut u64, me: &str, peer: &str, state: &Peer) -> Option<Vec<u8>> {
    Some(hello(me, peer, state, next_hello(counter)?))
}

/// The bytes before a hello's offer: its kind and its number.
const HELLO_HEAD: usize = 1 + 8;

/// `me`'s hello for a peer, number `n`: its offer, its answer to the peer's newest offer (if it has one), whether it has the peer's answer to its own,
/// and a tag over all of it.
fn hello(me: &str, node: &str, peer: &Peer, n: u64) -> Vec<u8> {
    let mut body = [&[HELLO][..], &n.to_le_bytes(), &peer.mine.offer].concat();
    match peer.theirs.last() {
        Some(theirs) => {
            body.extend(theirs.hash);
            // "I have keys for your offer", made with the offer in this hello
            body.push(u8::from(theirs.link_mine == Some(peer.mine.hash)));
            // an answer is sent only while its secret is held: keys made from it would be keys this peer cannot make
            if theirs.live {
                body.extend(&theirs.answer);
            }
        }
        None => body.extend([0u8; HASH + 1]),
    }
    let mut key = hello_key(peer, me, node);
    let tag = tag(&key, &[&body]);
    key.zeroize();
    [body.as_slice(), &tag].concat()
}

/// Whether `frame` is a hello `from` could have made for `me`.
fn hello_is_from(peer: &Peer, from: &str, me: &str, frame: &[u8]) -> bool {
    if !hello_has_length(frame) {
        return false;
    }
    let Some((body, tag)) = frame.split_last_chunk::<TAG>() else {
        return false;
    };
    let mut key = hello_key(peer, from, me);
    let right = tag_is_right(&key, &[body], tag);
    key.zeroize();
    right
}

/// The two permitted hello layouts, checked before authentication and field parsing.
fn hello_has_length(frame: &[u8]) -> bool {
    let base = HELLO_HEAD + OFFER + HASH + 1 + TAG;
    frame.len() == base || frame.len() == base + CT_LEN
}

fn hello_number(frame: &[u8]) -> Option<u64> {
    Some(u64::from_le_bytes(
        frame.get(1..HELLO_HEAD)?.try_into().ok()?,
    ))
}

type HelloOffer<'a> = (&'a [u8], &'a [u8; HASH], &'a u8, &'a [u8]);

fn parse_hello_offer(bytes: &[u8]) -> Option<HelloOffer<'_>> {
    let (offer, rest) = bytes.split_at_checked(OFFER)?;
    let (answers, rest) = rest.split_first_chunk::<HASH>()?;
    let (has_my_answer, their_answer) = rest.split_first()?;
    Some((offer, answers, has_my_answer, their_answer))
}

type DataLayout<'a> = (&'a [u8; HEADER], &'a [u8; TAG], &'a [u8], [u8; KEY_ID], u64);

fn parse_data(frame: &[u8]) -> Option<DataLayout<'_>> {
    let (header, rest) = frame.split_first_chunk::<HEADER>()?;
    let (header_tag, sealed) = rest.split_first_chunk::<TAG>()?;
    let kid: [u8; KEY_ID] = header[1..=KEY_ID].try_into().ok()?;
    let n = u64::from_le_bytes(header[1 + KEY_ID..].try_into().ok()?);
    Some((header, header_tag, sealed, kid, n))
}

/// An answer to `offer`: a secret encapsulated to its one-time ML-KEM key.
fn answer(offer: &[u8], rng: &mut Rng) -> Option<Theirs> {
    let (ciphertext, secret) = encapsulate(&encapsulation_key(&offer[CT_LEN + 32..])?, rng);
    Some(Theirs {
        offer: offer.to_vec(),
        hash: short(&Sha256::digest(offer)),
        answer: ciphertext.to_vec(),
        answer_secret: secret.into(),
        live: true,
        link: None,
        link_mine: None,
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
    now_ms: u64,
) -> Option<Link> {
    let (their_ct, rest) = theirs.offer.split_at(CT_LEN);
    let their_once_x: [u8; 32] = rest[..32].try_into().ok()?;
    let decapsulate = |dk: &Dk, ct: &[u8]| -> Option<[u8; 32]> {
        // never fails for a ciphertext of the right length: a wrong one gives a secret nobody else has
        let ct = Ciphertext::try_from(ct).ok()?;
        Some(dk.decapsulate(&ct).into())
    };
    let to_my_identity = Zeroizing::new(decapsulate(&identity.dk, their_ct)?);
    let to_my_once = Zeroizing::new(decapsulate(&peer.mine.once_dk, their_answer)?);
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
    let mut secrets = Zeroizing::new([0u8; 7 * 32]);
    let ordered = |mine, theirs| {
        if i_am_first {
            [mine, theirs]
        } else {
            [theirs, mine]
        }
    };
    let [id_first, id_second] = ordered(&peer.mine.secret, &*to_my_identity);
    let [ans_first, ans_second] = ordered(&theirs.answer_secret, &*to_my_once);
    for (dst, src) in secrets.as_chunks_mut::<32>().0.iter_mut().zip([
        &peer.agreed,
        &peer.psk,
        id_first,
        id_second,
        once.as_bytes(),
        ans_first,
        ans_second,
    ]) {
        dst.copy_from_slice(src);
    }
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
    let kdf = Hkdf::<Sha256>::new(Some(b"church-seal v2"), secrets.as_slice());
    drop(secrets);
    let key = |label: &[u8]| -> Option<[u8; 32]> {
        let mut out = [0u8; 32];
        kdf.expand_multi_info(&[&context, label], &mut out).ok()?;
        Some(out)
    };
    Link::from_schedule(key, i_am_first, now_ms)
}

impl Link {
    fn take_proof(&mut self, public: &PublicIdentity, report: bool) -> Option<PeerAuthentication> {
        let first = !core::mem::replace(&mut self.proof_seen, true);
        (report && first).then(|| PeerAuthentication {
            fingerprint: public.fingerprint(),
            kind: self.authentication,
        })
    }

    fn from_schedule(
        key: impl Fn(&[u8]) -> Option<[u8; 32]>,
        i_am_first: bool,
        now_ms: u64,
    ) -> Option<Self> {
        let pair = |forward, backward| {
            let first = key(forward)?;
            let second = key(backward)?;
            Some(if i_am_first {
                (first, second)
            } else {
                (second, first)
            })
        };
        let (send, recv) = pair(&b"first to second"[..], &b"second to first"[..])?;
        let (send_header, recv_header) =
            pair(b"header first to second", b"header second to first")?;
        let (send_confirm, recv_confirm) =
            pair(b"confirm first to second", b"confirm second to first")?;
        Some(Self {
            kid: short(&key(b"key id")?),
            authentication: AuthenticationKind::FullHandshake,
            proof_seen: false,
            send_header,
            recv_header,
            send_confirm,
            recv_confirm,
            send: Chain { key: send, next: 0 },
            recv: Receiving {
                chain: Chain { key: recv, next: 0 },
                skipped: BTreeMap::new(),
            },
            made_ms: now_ms,
            order: 0,
            send_ok: false,
            root: key(b"resumption")?,
        })
    }
}

/// "I have these keys": the kind, the keys' name, and a tag under the sender's confirmation key.
fn confirm(link: &Link) -> Vec<u8> {
    let body = [&[CONFIRM][..], &link.kid].concat();
    let tag = tag(&link.send_confirm, &[&body]);
    [body.as_slice(), &tag].concat()
}

/// The channel's random numbers: the system's, or a generator given to it.
struct Rng(Box<dyn CryptoRngCore + Send>);

impl RngCore for Rng {
    fn next_u32(&mut self) -> u32 {
        self.0.next_u32()
    }
    fn next_u64(&mut self) -> u64 {
        self.0.next_u64()
    }
    fn fill_bytes(&mut self, dest: &mut [u8]) {
        self.0.fill_bytes(dest);
    }
    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> Result<(), rand_core::Error> {
        self.0.try_fill_bytes(dest)
    }
}

impl CryptoRng for Rng {}

/// What [`Channel::seal`] made.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[must_use = "the frames must be sent, and `sealed` says whether the message is among them"]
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

/// Optional age limits measured on the caller's monotonic millisecond clock.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct KeyLifetimes {
    /// Maximum age of live traffic keys. Zero disables expiry.
    pub traffic_ms: u64,
    /// Maximum age of roots since a full handshake, not since the latest resumption. Zero disables expiry.
    /// With a limit, roots saved across a restart are not restored because the clock may have reset.
    pub resumption_ms: u64,
}

impl KeyLifetimes {
    /// Set maximum ages in milliseconds. Use `seal_at` and a single monotonic time source for sends and receives.
    #[must_use]
    pub const fn new(traffic_ms: u64, resumption_ms: u64) -> Self {
        Self {
            traffic_ms,
            resumption_ms,
        }
    }
}

/// Snapshot of a trusted peer's traffic and recovery state, for scheduling and diagnostics, not authorization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PeerLifecycle {
    /// A send-capable traffic key is present and has not expired at the supplied time.
    pub ready: bool,
    /// A local resumption root is present and has not expired at the supplied time.
    pub has_root: bool,
    /// The silence-recovery policy currently recommends a rekey.
    pub recovery_due: bool,
    /// Recovery attempts since the last authenticated application data.
    pub recovery_attempts: u32,
}

/// How the peer obtained the keys whose possession was confirmed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AuthenticationKind {
    /// A full hybrid handshake with the configured, pinned identities.
    FullHandshake,
    /// A symmetric handshake using a retained root. Does not freshly authenticate identity keys.
    Resumption,
}

/// First proof that the peer holds a particular link's keys. Not an application authorization decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PeerAuthentication {
    /// Fingerprint of the pinned peer for this link.
    pub fingerprint: [u8; 32],
    /// How the peer obtained these keys.
    pub kind: AuthenticationKind,
}

/// Frame processing plus an optional one-time proof of peer authentication for the link.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct AuthenticatedOpen {
    /// Accepted message or handshake replies, as with [`Channel::open`].
    pub opened: Opened,
    /// Present only on the first valid confirmation or authenticated data for this link, never on a hello.
    pub authentication: Option<PeerAuthentication>,
}

/// One peer's end of the secure channels it has with the peers it trusts. See the [crate] for what it gives.
///
/// It is a state machine with no input or output: [`seal`](Self::seal) and [`open`](Self::open) turn bytes into bytes and tell you what to send.
/// One `Channel` is used from one place at a time (`&mut self`); put it behind a lock or in an actor to share it.
pub struct Channel {
    me: String,
    identity: Identity,
    settings: Settings,
    rng: Rng,
    peers: BTreeMap<String, Peer>,
    /// Which peer each set of keys belongs to, for [`identify`](Self::identify).
    by_key: BTreeMap<[u8; KEY_ID], String>,
    /// The number of the last hello made. Starts from the wall clock (microseconds since 1970); persisted state is needed when that clock goes backwards.
    hello_n: u64,
    // Initial value can be replaced until a number is issued or state is imported.
    hello_start: Option<u64>,
    rejected: u64,
    /// Hellos refused for want of budget, and the window being counted.
    shed: u64,
    budget_from_ms: u64,
    budget_used: u32,
    not_sent: u64,
    /// Hello numbers read from saved state for peers not trusted yet: applied when they are.
    pending_seen: BTreeMap<String, u64>,
    /// Roots read from saved sessions for peers not trusted yet.
    pending_roots: BTreeMap<String, resume::SavedRoots>,
    /// Digest, not a second copy of the roots.
    last_sessions: Option<[u8; 32]>,
    /// Digest of the last checkpoint confirmed by its store.
    last_checkpoint: Option<[u8; 32]>,
    lifetimes: KeyLifetimes,
    /// The state last handed out by [`take_state_if_changed`](Self::take_state_if_changed).
    last_state: Vec<u8>,
}

/// Never shows a secret.
impl core::fmt::Debug for Channel {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Channel")
            .field("name", &self.me)
            .field("identity", &self.identity.public)
            .field("settings", &self.settings)
            .field("peers", &self.peers.len())
            .field("rejected", &self.rejected)
            .finish_non_exhaustive()
    }
}

impl Channel {
    /// The channels of the peer called `me` with `identity`, trusting nobody yet ([`trust`](Self::trust)), with the default [`Settings`] and the
    /// system's random numbers.
    #[cfg(feature = "std")]
    #[must_use]
    pub fn new(me: &str, identity: Identity) -> Self {
        Self::with(me, identity, Settings::default(), OsRng)
    }

    /// [`new`](Self::new) with `settings`.
    #[cfg(feature = "std")]
    #[must_use]
    pub fn with_settings(me: &str, identity: Identity, settings: Settings) -> Self {
        Self::with(me, identity, settings, OsRng)
    }

    /// [`new`](Self::new) with `settings`, and random numbers from `rng` (a seeded generator makes a channel that behaves the same every run, for
    /// simulations and fuzzing; anywhere else use the system's).
    #[must_use]
    pub fn with(
        me: &str,
        identity: Identity,
        settings: Settings,
        rng: impl CryptoRngCore + Send + 'static,
    ) -> Self {
        let hello_n = wall_clock_micros();
        Self {
            me: me.to_string(),
            identity,
            settings,
            rng: Rng(Box::new(rng)),
            peers: BTreeMap::new(),
            by_key: BTreeMap::new(),
            hello_n,
            hello_start: Some(hello_n),
            rejected: 0,
            shed: 0,
            budget_from_ms: 0,
            budget_used: 0,
            not_sent: 0,
            pending_seen: BTreeMap::new(),
            pending_roots: BTreeMap::new(),
            last_sessions: None,
            last_checkpoint: None,
            lifetimes: KeyLifetimes::default(),
            last_state: Vec::new(),
        }
    }

    /// Number this channel's hellos from `n` on (the next one is `n + 1`). With `std` they start from the wall clock, which does not guarantee a higher number
    /// after a restart; persist state or supply a persistent counter. A fixed start makes a seeded run send the same bytes every time. Once a hello or resumption request has been issued,
    /// or state has been imported, this can only increase the counter, never lower it.
    #[must_use]
    pub fn numbering_hellos_from(mut self, n: u64) -> Self {
        if self.hello_start == Some(self.hello_n) {
            self.hello_n = n;
            self.hello_start = Some(n);
        } else {
            self.hello_n = self.hello_n.max(n);
            self.hello_start = None;
        }
        self
    }

    /// The highest hello number taken from `peer`. Store it, and give it back with [`remember_hellos_from`](Self::remember_hellos_from) after a
    /// restart: then even the first replay of a recorded hello is refused (without it, a restarted channel answers that first one once).
    #[must_use]
    pub fn hellos_seen_from(&self, peer: &str) -> Option<u64> {
        self.peers.get(peer)?.hello_seen
    }

    /// Refuse hellos from `peer` numbered `n` or lower (from [`hellos_seen_from`](Self::hellos_seen_from), stored before a restart). Call it after
    /// [`trust`](Self::trust). Whether the peer is trusted.
    pub fn remember_hellos_from(&mut self, peer: &str, n: u64) -> bool {
        let Some(p) = self.peers.get_mut(peer) else {
            return false;
        };
        p.hello_seen = Some(p.hello_seen.map_or(n, |seen| seen.max(n)));
        true
    }

    /// The state worth keeping across a restart as bytes: the highest hello number taken from each peer and this channel's own hello numbering. Not secret (no key is in
    /// it). See [`StateStore`].
    #[must_use]
    pub fn export_state(&self) -> Vec<u8> {
        let seen: Vec<(&str, u64)> = self
            .peers
            .iter()
            .filter_map(|(name, p)| p.hello_seen.map(|n| (name.as_str(), n)))
            .chain(
                self.pending_seen
                    .iter()
                    .map(|(name, n)| (name.as_str(), *n)),
            )
            .collect();
        state::encode(self.hello_n, &seen)
    }

    /// [`export_state`](Self::export_state), but only when it differs from what this was last called with: `None` means there is nothing new to store. Call it after
    /// each [`open`](Self::open) and [`seal`](Self::seal) and save what it gives.
    pub fn take_state_if_changed(&mut self) -> Option<Vec<u8>> {
        let now = self.export_state();
        if now == self.last_state {
            return None;
        }
        self.last_state.clone_from(&now);
        Some(now)
    }

    /// Take back state from [`export_state`](Self::export_state) after a restart: hello numbers from each peer are refused up to what was saved (for a peer not
    /// trusted yet, as soon as it is), and this channel's own hello numbering starts above the saved one with a finite safety margin. That margin is not a substitute
    /// for persisting state before dependent output: it cannot cover an unbounded number of unsaved hellos or rollback of the saved state. Never lowers anything.
    /// What is applied is the highest of what the channel has and what was saved.
    ///
    /// # Errors
    ///
    /// The bytes are not state of this version, or are damaged. Nothing is changed then.
    pub fn import_state(&mut self, bytes: &[u8]) -> Result<(), StateError> {
        let saved = state::decode(bytes)?;
        self.hello_start = None;
        self.hello_n = self
            .hello_n
            .max(saved.hello_n.saturating_add(state::HELLO_HEADROOM));
        for (name, n) in saved.seen {
            match self.peers.get_mut(&name) {
                Some(p) => p.hello_seen = Some(p.hello_seen.map_or(n, |seen| seen.max(n))),
                None => {
                    let e = self.pending_seen.entry(name).or_insert(n);
                    *e = (*e).max(n);
                }
            }
        }
        Ok(())
    }

    /// This peer's public identity.
    #[must_use]
    pub fn public(&self) -> PublicIdentity {
        self.identity.public()
    }

    /// This channel's settings.
    #[must_use]
    pub fn settings(&self) -> Settings {
        self.settings
    }

    /// Talk to `peer`, which must hold the secret half of `public`. Calling it again for a peer replaces what was trusted and makes the pair agree on
    /// new keys. Returns whether `public` is usable: a malformed one, this peer's own name, or a name longer than 65 535 bytes (the saved state writes a name's
    /// length in two bytes) is refused.
    pub fn trust(&mut self, peer: &str, public: &PublicIdentity) -> bool {
        self.trust_with_psk(peer, public, [0; 32])
    }

    /// [`trust`](Self::trust), with a key the two peers share by other means (the same 32 random bytes on both sides). It goes into every key the two
    /// make and into the tags on their hellos: someone who breaks X25519 can then not even forge a hello. Without it that is the one thing such an
    /// attacker can do (make a peer do a handshake for nothing).
    pub fn trust_with_psk(&mut self, peer: &str, public: &PublicIdentity, psk: [u8; 32]) -> bool {
        if peer == self.me || u16::try_from(peer.len()).is_err() {
            return false;
        }
        let shared = self.identity.x.diffie_hellman(&PublicKey::from(public.x));
        // a public key of low order would make the agreement the same for everyone
        if !shared.was_contributory() {
            return false;
        }
        let Some(mine) = Mine::new(public, &mut self.rng) else {
            return false;
        };
        self.peers.insert(
            peer.to_string(),
            Peer {
                public: public.clone(),
                agreed: shared.to_bytes(),
                psk,
                mine,
                theirs: Vec::new(),
                links: Vec::new(),
                confirmed: None,
                hello_again_at: None,
                hello_seen: None,
                repeat_answered_at: None,
                heard_at: None,
                silent_since: None,
                rekeyed_at: None,
                recovery_attempts: 0,
                roots_since: None,
                roots: Vec::new(),
                resume_pending: None,
                resume_tries: 0,
                next_order: 0,
            },
        );
        self.adopt_pending_roots(peer);
        // a hello number saved for this peer before it was trusted
        if let Some(n) = self.pending_seen.remove(peer)
            && let Some(p) = self.peers.get_mut(peer)
        {
            p.hello_seen = Some(n);
        }
        self.index(peer);
        true
    }

    /// Stop talking to `peer`: its frames are refused from now on, and every key shared with it is dropped. Whether it was trusted.
    pub fn distrust(&mut self, peer: &str) -> bool {
        self.pending_roots.remove(peer);
        let was = self.peers.remove(peer).is_some();
        self.index(peer);
        was
    }

    /// Whether `peer` is trusted.
    #[must_use]
    pub fn trusts(&self, peer: &str) -> bool {
        self.peers.contains_key(peer)
    }

    /// Whether there are keys to seal a message for `peer` with now.
    #[must_use]
    pub fn is_ready(&self, peer: &str) -> bool {
        self.peers.get(peer).is_some_and(|p| {
            p.links
                .iter()
                .any(|link| link.send_ok && link.send.next < MESSAGE_LIMIT)
        })
    }

    /// How long ago (by the clock given to [`open`](Self::open)) the keys in use with `peer` were made; `None` when there are none. For a timer that calls
    /// [`rekey`](Self::rekey) after a while and [`expire`](Self::expire) after longer.
    #[must_use]
    pub fn key_age_ms(&self, peer: &str, now_ms: u64) -> Option<u64> {
        let p = self.peers.get(peer)?;
        let link = p
            .confirmed
            .and_then(|kid| p.links.iter().find(|l| l.kid == kid))
            .or_else(|| p.links.last())?;
        Some(now_ms.saturating_sub(link.made_ms))
    }

    /// Start making new keys with `peer`: a hello to send. The keys in use go on working until the new ones are proven by a message, so nothing is lost on
    /// the way. Empty when the peer is not trusted.
    pub fn rekey(&mut self, peer: &str) -> Vec<Vec<u8>> {
        let Some(p) = self.peers.get_mut(peer) else {
            return Vec::new();
        };
        let Some(mine) = Mine::new(&p.public.clone(), &mut self.rng) else {
            return Vec::new();
        };
        p.mine = mine;
        issue_hello(&mut self.hello_n, &self.me, peer, p)
            .into_iter()
            .collect()
    }

    /// Drop every key shared with `peer` now: nothing more is sealed or opened with them, and the next message starts a new handshake. For keys that
    /// are too old to be kept, or a peer that is believed to be compromised. Whether the peer is trusted.
    pub fn expire(&mut self, peer: &str) -> bool {
        let Some(p) = self.peers.get_mut(peer) else {
            return false;
        };
        if let Some(mine) = Mine::new(&p.public.clone(), &mut self.rng) {
            p.mine = mine;
        }
        p.theirs.clear();
        p.links.clear();
        p.confirmed = None;
        for root in &mut p.roots {
            root.zeroize();
        }
        p.roots.clear();
        p.roots_since = None;
        p.resume_pending = None;
        self.index(peer);
        true
    }

    /// Candidate peer for routing `frame` to [`open`](Self::open), not proof of identity or freshness.
    /// Data and confirmations use an unauthenticated key-ID lookup; a hello checks tags one peer at a time, but may still be stale.
    /// Do not update a peer's address or liveness from this lookup. Resumption frames need an independently supplied peer name.
    #[must_use]
    pub fn identify(&self, frame: &[u8]) -> Option<&str> {
        match frame.first() {
            Some(&DATA | &CONFIRM) => {
                let kid: [u8; KEY_ID] = frame.get(1..=KEY_ID)?.try_into().ok()?;
                self.by_key.get(&kid).map(String::as_str)
            }
            Some(&HELLO) => self
                .peers
                .iter()
                .find(|(name, peer)| hello_is_from(peer, name, &self.me, frame))
                .map(|(name, _)| name.as_str()),
            _ => None,
        }
    }

    /// Frames refused on arrival so far.
    #[must_use]
    pub fn rejected(&self) -> u64 {
        self.rejected
    }

    /// Hellos refused for want of budget so far ([`Settings::max_hellos_per_window`]). Also counted in [`rejected`](Self::rejected).
    #[must_use]
    pub fn hellos_shed(&self) -> u64 {
        self.shed
    }

    /// Messages not sealed so far: for a peer not trusted, or while no key was agreed yet.
    #[must_use]
    pub fn not_sent(&self) -> u64 {
        self.not_sent
    }

    /// Bring the index from keys to peers up to date for `peer`, whose keys came or went. Only that peer's entries are touched: with many peers, building
    /// the whole index again on every handshake (and on every `trust`) was work that grew with their number each time.
    fn index(&mut self, peer: &str) {
        self.by_key.retain(|_, name| name != peer);
        if let Some(p) = self.peers.get(peer) {
            for link in &p.links {
                self.by_key.insert(link.kid, peer.into());
            }
        }
    }

    /// Set age limits on a fresh channel before attaching a store or trusting peers.
    ///
    /// # Panics
    /// Panics if peers or imported roots are already present.
    #[must_use]
    pub fn with_key_lifetimes(mut self, lifetimes: KeyLifetimes) -> Self {
        assert!(
            self.peers.is_empty() && self.pending_roots.is_empty(),
            "configure lifetimes on a fresh channel"
        );
        self.lifetimes = lifetimes;
        self
    }

    fn expire_due(&mut self, peer: &str, now_ms: u64) {
        let Some(p) = self.peers.get_mut(peer) else {
            return;
        };
        let root_limit = self.lifetimes.resumption_ms;
        if root_limit != 0
            && p.roots_since
                .is_some_and(|since| now_ms.saturating_sub(since) >= root_limit)
        {
            p.roots.iter_mut().for_each(Zeroize::zeroize);
            p.roots.clear();
            p.resume_pending = None;
        }
        let limit = self.lifetimes.traffic_ms;
        if limit == 0 {
            return;
        }
        let before = p.links.len();
        p.links.retain(|l| now_ms.saturating_sub(l.made_ms) < limit);
        if p.links.len() == before {
            return;
        }
        p.confirmed = p
            .confirmed
            .filter(|kid| p.links.iter().any(|link| link.kid == *kid));
        // Do not recreate an expired link, or crash its ratchet back to message zero, from the old offers.
        p.theirs.clear();
        if let Some(mine) = Mine::new(&p.public, &mut self.rng) {
            p.mine = mine;
        }
        self.index(peer);
    }

    /// [`seal`](Self::seal), noting at `now_ms` that something was sent: the silence of a peer that never answers is counted from the first message sealed after it
    /// last spoke ([`wants_rekey`](Self::wants_rekey)).
    pub fn seal_at(&mut self, peer: &str, message: &[u8], now_ms: u64) -> Sealing {
        self.expire_due(peer, now_ms);
        let sealing = self.seal_inner(peer, message);
        if let Some(p) = self.peers.get_mut(peer)
            && sealing.sealed
            && p.silent_since.is_none()
        {
            p.silent_since = Some(now_ms);
        }
        sealing
    }

    /// Observe lifecycle state at the supplied monotonic time without expiring keys or sending frames.
    #[must_use]
    pub fn peer_lifecycle(&self, peer: &str, now_ms: u64) -> Option<PeerLifecycle> {
        let p = self.peers.get(peer)?;
        let traffic = self.lifetimes.traffic_ms;
        let roots = self.lifetimes.resumption_ms;
        Some(PeerLifecycle {
            ready: p.links.iter().any(|link| {
                link.send_ok
                    && link.send.next < MESSAGE_LIMIT
                    && (traffic == 0 || now_ms.saturating_sub(link.made_ms) < traffic)
            }),
            has_root: self.can_resume(peer)
                && (roots == 0
                    || p.roots_since
                        .is_some_and(|since| now_ms.saturating_sub(since) < roots)),
            recovery_due: self.wants_rekey(peer, now_ms),
            recovery_attempts: p.recovery_attempts,
        })
    }

    /// Whether to start new keys with `peer` now ([`rekey`](Self::rekey)): [`Settings::silent_rekey_ms`] have passed since something was first sealed for it with
    /// no authenticated application data heard back. Repeated attempts back off up to 64 times the initial interval; authenticated data resets the backoff.
    /// This is recovery, not scheduled rotation. Set the silence interval to zero for intentionally one-way links. Call [`rekey_at`](Self::rekey_at) to act.
    #[must_use]
    pub fn wants_rekey(&self, peer: &str, now_ms: u64) -> bool {
        let limit = self.settings.silent_rekey_ms;
        let Some(p) = self.peers.get(peer) else {
            return false;
        };
        let Some(since) = p.silent_since else {
            return false;
        };
        limit > 0
            && now_ms.saturating_sub(since) >= limit
            && p.rekeyed_at.is_none_or(|at| {
                let factor = 1u64 << p.recovery_attempts.saturating_sub(1).min(6);
                now_ms.saturating_sub(at) >= limit.saturating_mul(factor)
            })
    }

    /// [`rekey`](Self::rekey), recording this attempt for [`wants_rekey`](Self::wants_rekey).
    pub fn rekey_at(&mut self, peer: &str, now_ms: u64) -> Vec<Vec<u8>> {
        let frames = self.rekey(peer);
        if !frames.is_empty()
            && let Some(p) = self.peers.get_mut(peer)
        {
            p.rekeyed_at = Some(now_ms);
            if p.silent_since.is_some() {
                p.recovery_attempts = p.recovery_attempts.saturating_add(1);
            }
        }
        frames
    }

    /// Seal `message` for `peer`. See [`Sealing`] for what comes back; each call uses a fresh key, so a message that has to go again is sealed again.
    /// With configured key lifetimes this clockless API returns no frames; use [`Self::seal_at`].
    pub fn seal(&mut self, peer: &str, message: &[u8]) -> Sealing {
        if self.lifetimes != KeyLifetimes::default() {
            self.not_sent += 1;
            return Sealing::default();
        }
        self.seal_inner(peer, message)
    }

    fn seal_inner(&mut self, peer: &str, message: &[u8]) -> Sealing {
        let Some(state) = self.peers.get_mut(peer) else {
            self.not_sent += 1;
            return Sealing::default();
        };
        if state.links.is_empty() {
            self.not_sent += 1;
            // no key yet, but a secret kept from before: ask to resume (49 bytes) instead of the full handshake (9 kB)
            if self.settings.resume
                && let Some(request) = self.resume_request(peer)
            {
                return Sealing {
                    frames: vec![request],
                    sealed: false,
                };
            }
            let Some(state) = self.peers.get_mut(peer) else {
                return Sealing::default();
            };
            // no key yet: say hello
            return Sealing {
                frames: issue_hello(&mut self.hello_n, &self.me, peer, state)
                    .into_iter()
                    .collect(),
                sealed: false,
            };
        }
        // A pending link is not a send key. Retry the control exchange, never the plaintext under multiple candidates.
        let Some(link) = state.links.iter_mut().rfind(|link| link.send_ok) else {
            self.not_sent += 1;
            return Sealing {
                frames: issue_hello(&mut self.hello_n, &self.me, peer, state)
                    .into_iter()
                    .collect(),
                sealed: false,
            };
        };
        if link.send.next >= MESSAGE_LIMIT {
            self.not_sent += 1;
            let first = link.send.next == MESSAGE_LIMIT;
            link.send.next = MESSAGE_LIMIT + 1;
            let frames = if first {
                self.rekey(peer)
            } else {
                issue_hello(&mut self.hello_n, &self.me, peer, state)
                    .into_iter()
                    .collect()
            };
            return Sealing {
                frames,
                sealed: false,
            };
        }
        let (n, mut key) = link.send.step();
        // the frame is built once, in the buffer it leaves in: header, header tag, then the message sealed where it lies with its tag after it
        let mut frame = Vec::with_capacity(HEADER + TAG + message.len() + 16);
        frame.push(DATA);
        frame.extend_from_slice(&link.kid);
        frame.extend_from_slice(&n.to_le_bytes());
        let header_tag = tag(&link.send_header, &[&frame]);
        frame.extend_from_slice(&header_tag);
        frame.extend_from_slice(message);
        let (head, body) = frame.split_at_mut(HEADER + TAG);
        let sealed = ChaCha20Poly1305::new(&key.into()).encrypt_inout_detached(
            &Nonce::default(),
            &head[..HEADER],
            body.into(),
        );
        key.zeroize();
        let frames = finish_seal(frame, sealed);
        Sealing {
            sealed: !frames.is_empty(),
            frames,
        }
    }

    /// [`open`](Self::open) with the time from a [`Clock`](church_clock::Clock): the type says what `now_ms` is (monotonic, not the wall clock).
    pub fn open_by(&mut self, peer: &str, frame: &[u8], clock: &dyn church_clock::Clock) -> Opened {
        self.open(peer, frame, clock.now_ms())
    }

    /// [`key_age_ms`](Self::key_age_ms) with the time from a [`Clock`](church_clock::Clock).
    #[must_use]
    pub fn key_age_by(&self, peer: &str, clock: &dyn church_clock::Clock) -> Option<u64> {
        self.key_age_ms(peer, clock.now_ms())
    }

    /// Take a frame that arrived in `peer`'s name. `now_ms` is **monotonic milliseconds since any fixed start** (the meaning of `church_resilience::Clock::now_ms`, or `Instant::elapsed`), never the wall clock, which can jump back and forward: it is only ever subtracted from an earlier `now_ms` given to this channel. It spaces out the hellos sent in answer to frames that
    /// cannot be opened, counts the window of [`Settings::max_hellos_per_window`], and dates new keys for [`key_age_ms`](Self::key_age_ms). See [`Opened`] for what comes back.
    pub fn open(&mut self, peer: &str, frame: &[u8], now_ms: u64) -> Opened {
        self.open_inner(peer, frame, now_ms, false).opened
    }

    /// Process a frame and report the first proof of peer authentication for a link.
    ///
    /// For an authorization boundary, use a fresh channel per connection, pin the expected identity from an independent pairing step, and
    /// disable resumption if fresh identity authentication is required. Close and discard the channel on disconnect or handshake failure.
    /// Have both sides use this method and send every returned reply: on a reliable ordered transport a reciprocal confirmation lets both sides
    /// authenticate without sending application data first. Use a transport-level handshake deadline, and do not fall back to weaker authorization.
    /// A proof establishes key possession for this link, not permission to access resources or proof that a peer is still online.
    pub fn open_authenticated(
        &mut self,
        peer: &str,
        frame: &[u8],
        now_ms: u64,
    ) -> AuthenticatedOpen {
        self.open_inner(peer, frame, now_ms, true)
    }

    fn open_inner(
        &mut self,
        peer: &str,
        frame: &[u8],
        now_ms: u64,
        report: bool,
    ) -> AuthenticatedOpen {
        self.expire_due(peer, now_ms);
        let mut authentication = None;
        let opened = match frame.first() {
            Some(&HELLO) => self.take_hello(peer, frame, now_ms).map(|reply| Opened {
                reply: reply.into_iter().collect(),
                ..Opened::default()
            }),
            Some(&DATA) => Some(self.take_data(peer, frame, now_ms, report, &mut authentication)),
            Some(&CONFIRM) => self.take_confirm(peer, frame, report, &mut authentication),
            Some(&RESUME_REQ) => self.take_resume_req(peer, frame, now_ms),
            Some(&RESUME_ACK) => self.take_resume_ack(peer, frame, now_ms),
            _ => None,
        }
        .unwrap_or(Opened {
            rejected: true,
            ..Opened::default()
        });
        if opened.rejected {
            self.rejected += 1;
        } else if frame.first() != Some(&CONFIRM)
            && let Some(p) = self.peers.get_mut(peer)
        {
            // A confirmation authenticates a role, but does not establish freshness.
            p.heard_at = Some(now_ms);
            // Control traffic can complete a rekey but does not establish that a one-way flow has a return path.
            if opened.message.is_some() {
                p.silent_since = None;
                p.recovery_attempts = 0;
                p.rekeyed_at = None;
            }
        }
        AuthenticatedOpen {
            opened,
            authentication,
        }
    }

    /// Take a hello. `None` when it is not one the two identities could have made; otherwise the hello to answer with, if the peer still lacks
    /// something from this peer.
    fn take_hello(&mut self, from: &str, frame: &[u8], now_ms: u64) -> Option<Option<Vec<u8>>> {
        // the cheap checks come first (a name, a tag: about 2 us, a replay: nothing), and only a hello that passes them spends budget. A flood of forged
        // hellos in a trusted peer's name therefore uses none of the budget and cannot lock that peer out; what the budget caps is the key agreement
        // (about 300 us) that only a holder of the peer's hello key can ask for
        let peer = self.peers.get(from)?;
        if !hello_is_from(peer, from, &self.me, frame) {
            return None;
        }
        let n = hello_number(frame)?;
        // a hello numbered no higher than one taken already is a recording played back (or a copy that came late): refused, with no work done
        if peer.hello_seen.is_some_and(|seen| n <= seen) {
            return None;
        }
        if !self.hello_budget_allows(now_ms) {
            // not marked as seen: the same hello, sent again, is looked at when there is budget
            self.shed += 1;
            return None;
        }
        let peer = self.peers.get_mut(from)?;
        peer.hello_seen = Some(n);
        let rest = frame.get(HELLO_HEAD..frame.len() - TAG)?;
        let (offer, answers, has_my_answer, their_answer) = parse_hello_offer(rest)?;
        let hash: [u8; HASH] = short(&Sha256::digest(offer));
        let known = peer.theirs.iter().position(|t| t.hash == hash);
        let settings = self.settings;
        if let Some(i) = known
            && peer.theirs[i].link.is_some()
            && peer.theirs[i].link == peer.confirmed
            && *answers != peer.mine.hash
        {
            // a late copy of a hello whose keys are in use (it answers an offer this peer no longer makes): nothing to do, and nothing to answer
            return Some(None);
        }
        let mut theirs = match known.map(|i| peer.theirs.remove(i)) {
            Some(theirs) if theirs.live => theirs,
            // known, but its answer's secret is gone: answer it anew
            _ => answer(offer, &mut self.rng)?,
        };
        let answers_mine = *answers == peer.mine.hash;
        let peer_has_it = answers_mine && *has_my_answer == 1;
        let mut made = None;
        if theirs.link_mine != Some(peer.mine.hash)
            && answers_mine
            && their_answer.len() == CT_LEN
            && let Some(mut link) = make_link(
                &self.me,
                &self.identity,
                from,
                peer,
                &theirs,
                their_answer,
                now_ms,
            )
        {
            link.order = peer.next_order;
            peer.next_order += 1;
            // the peer made these keys before this hello: it has them
            link.send_ok = peer_has_it;
            theirs.link = Some(link.kid);
            theirs.link_mine = Some(peer.mine.hash);
            made = Some(confirm(&link));
            peer.add_link(link);
        }
        if peer.theirs.len() >= OFFERS {
            let dropped = peer.theirs.remove(0);
            if dropped.link != peer.confirmed {
                peer.links.retain(|l| Some(l.kid) != dropped.link);
            }
        }
        peer.theirs.push(theirs);
        // the peer lacks this peer's offer, or its answer to the offer just taken: say it. When it lacks nothing, and keys were made here just now, say so.
        // A hello with an offer already seen that led to no keys brings nothing new (a retransmission, or a recording played back): it is answered at
        // most once per `hello_again_ms`, so replaying it does not draw a 3 kB reply every time
        let nothing_new = known.is_some() && made.is_none();
        let reply = if peer_has_it {
            if made.is_some() {
                made
            } else if peer
                .repeat_answered_at
                .is_none_or(|at| now_ms.saturating_sub(at) >= settings.hello_again_ms)
            {
                // A lost confirmation must not authorize sending on an unconfirmed link. Repeat it when the peer retries its hello.
                let kid = peer.theirs.last().and_then(|offer| offer.link);
                let reply = peer
                    .links
                    .iter()
                    .find(|link| Some(link.kid) == kid)
                    .map(confirm);
                if reply.is_some() {
                    peer.repeat_answered_at = Some(now_ms);
                }
                reply
            } else {
                None
            }
        } else if nothing_new
            && peer
                .repeat_answered_at
                .is_some_and(|t| now_ms.saturating_sub(t) < settings.hello_again_ms)
        {
            None
        } else {
            peer.repeat_answered_at = Some(now_ms);
            issue_hello(&mut self.hello_n, &self.me, from, peer)
        };
        self.index(from);
        Some(reply)
    }

    /// Whether one more hello may be looked at in this window. Counts it when it may.
    fn hello_budget_allows(&mut self, now_ms: u64) -> bool {
        let Settings {
            max_hellos_per_window: max,
            hello_window_ms: window,
            ..
        } = self.settings;
        if max == 0 {
            return true;
        }
        // a clock that went back starts a new window instead of freezing the old one
        if now_ms < self.budget_from_ms || now_ms - self.budget_from_ms >= window {
            self.budget_from_ms = now_ms;
            self.budget_used = 0;
        }
        if self.budget_used >= max {
            return false;
        }
        self.budget_used += 1;
        true
    }

    /// Take a confirmation: the peer has these keys, so messages may now be sealed under them. Whether it was genuine.
    fn take_confirm(
        &mut self,
        from: &str,
        frame: &[u8],
        report: bool,
        authentication: &mut Option<PeerAuthentication>,
    ) -> Option<Opened> {
        let peer = self.peers.get_mut(from)?;
        let (body, tag) = frame.split_last_chunk::<TAG>()?;
        let kid = <[u8; KEY_ID]>::try_from(body.get(1..)?).ok()?;
        let link = peer.links.iter_mut().find(|l| l.kid == kid)?;
        // Confirmation never proves liveness or updates the silence timer.
        if !tag_is_right(&link.recv_confirm, &[body], tag) {
            return None;
        }
        link.send_ok = true;
        *authentication = link.take_proof(&peer.public, report);
        Some(Opened {
            reply: authentication
                .is_some()
                .then(|| confirm(link))
                .into_iter()
                .collect(),
            ..Opened::default()
        })
    }

    fn take_data(
        &mut self,
        from: &str,
        frame: &[u8],
        now_ms: u64,
        report: bool,
        authentication: &mut Option<PeerAuthentication>,
    ) -> Opened {
        let refused = Opened {
            rejected: true,
            ..Opened::default()
        };
        let settings = self.settings;
        let Some(peer) = self.peers.get_mut(from) else {
            return refused;
        };
        let parsed = parse_data(frame);
        let Some((header, header_tag, sealed, kid, n)) = parsed else {
            return refused;
        };
        let Some(link) = peer.links.iter_mut().find(|l| l.kid == kid) else {
            // sealed with keys this peer does not have: it, or the other, has restarted. Say hello, if allowed (not for every such frame: they may be junk)
            let due = settings.answer_unknown_keys
                && peer
                    .hello_again_at
                    .is_none_or(|t| now_ms.saturating_sub(t) >= settings.hello_again_ms);
            let mut out = refused;
            if due {
                peer.hello_again_at = Some(now_ms);
                out.reply = issue_hello(&mut self.hello_n, &self.me, from, peer)
                    .into_iter()
                    .collect();
            }
            return out;
        };
        // which keys and which number, said by the peer and nobody else: only then is anything derived
        if !tag_is_right(&link.recv_header, &[header], header_tag) {
            return refused;
        }
        let message = match link.recv.open(n, header, sealed, &settings) {
            OpenData::Message(message) => message,
            OpenData::Rejected => return refused,
            OpenData::TooFar => {
                // more was lost in a row than is derived for one frame: new keys instead
                let mut out = refused;
                if let Some(mine) = Mine::new(&peer.public.clone(), &mut self.rng) {
                    peer.mine = mine;
                    peer.theirs.clear();
                    peer.links.clear();
                    peer.confirmed = None;
                    out.reply = issue_hello(&mut self.hello_n, &self.me, from, peer)
                        .into_iter()
                        .collect();
                }
                self.index(from);
                return out;
            }
        };
        link.send_ok = true;
        *authentication = link.take_proof(&peer.public, report);
        let order = link.order;
        let full = link.authentication == AuthenticationKind::FullHandshake;
        let made_ms = link.made_ms;
        // only the peer could have sealed it: if these keys are newer than the ones in use, they are the ones in use now. The keys they replace are
        // kept for receiving (frames under them may still be on their way) until newer ones again are proven; anything older goes. So does everything
        // that could make these keys again: the one-time secrets behind this peer's offer (a new offer takes its place, for the next handshake) and the
        // secret in its answer
        let in_use = peer
            .confirmed
            .and_then(|c| peer.links.iter().find(|l| l.kid == c))
            .map(|l| l.order);
        if in_use.is_none_or(|o| order > o) {
            peer.confirmed = Some(kid);
            // with nothing proven before, the keys just older than these may still have frames on their way under them: keep them too
            let keep_from = in_use
                .or_else(|| {
                    peer.links
                        .iter()
                        .map(|l| l.order)
                        .filter(|&o| o < order)
                        .max()
                })
                .unwrap_or(order);
            peer.links.retain(|l| l.order >= keep_from);
            let root_limit = self.lifetimes.resumption_ms;
            if full {
                peer.roots_since = Some(made_ms);
            }
            if settings.resume
                && (root_limit == 0
                    || peer
                        .roots_since
                        .is_some_and(|since| now_ms.saturating_sub(since) < root_limit))
            {
                // these keys are proven: a resumption starts from theirs, or from another set made as new as theirs (two peers that resumed at once each prove
                // a different one). The roots of anything older are gone, so a root copied before is of no use.
                let mut kept: Vec<(u64, [u8; 32])> = peer
                    .links
                    .iter()
                    .filter(|l| l.order >= order)
                    .map(|l| (l.order, l.root))
                    .collect();
                kept.sort_by_key(|(o, _)| core::cmp::Reverse(*o));
                for old in &mut peer.roots {
                    old.zeroize();
                }
                peer.roots = kept.into_iter().map(|(_, r)| r).take(4).collect();
                peer.resume_pending = None;
                peer.resume_tries = 0;
            }
            peer.theirs.retain(|t| t.link == Some(kid));
            for theirs in &mut peer.theirs {
                theirs.answer_secret.zeroize();
                theirs.live = false;
            }
            if let Some(mine) = Mine::new(&peer.public.clone(), &mut self.rng) {
                peer.mine = mine;
            }
            self.index(from);
        }
        Opened {
            message: Some(message),
            ..Opened::default()
        }
    }
}

/// The end of a seal: the message's frame with its tag after it, or, when the cipher refused the message, no frame at all. What was not sealed is wiped,
/// so it is not left in memory as it was.
fn finish_seal(
    mut frame: Vec<u8>,
    sealed: Result<chacha20poly1305::Tag, chacha20poly1305::aead::Error>,
) -> Vec<Vec<u8>> {
    match sealed {
        Ok(body_tag) => {
            frame.extend_from_slice(&body_tag);
            vec![frame]
        }
        Err(_) => {
            frame.zeroize();
            Vec::new()
        }
    }
}

#[cfg(kani)]
#[macro_use]
#[path = "../tests/kani_frames.rs"]
mod kani_frames;
#[cfg(kani)]
frame_proofs!();

#[cfg(test)]
mod finish_seal_tests {
    use super::finish_seal;
    use alloc::vec;

    /// The cipher refusing a message is not reachable through the API (the message limit is far below what it can seal), so this tests the step that
    /// handles the refusal.
    #[test]
    fn a_message_the_cipher_refused_is_not_sent_and_a_sealed_one_gets_its_tag() {
        let refused = finish_seal(vec![2, 9, 9], Err(chacha20poly1305::aead::Error));
        assert!(refused.is_empty(), "nothing is sent for a refused message");
        let sent = finish_seal(vec![2, 9], Ok(chacha20poly1305::Tag::from([7u8; 16])));
        let mut want = vec![2, 9];
        want.extend_from_slice(&[7u8; 16]);
        assert_eq!(sent, vec![want]);
    }
}

#[cfg(all(test, feature = "std"))]
mod tests;

/// The README's examples are compiled and run with the doc tests, so they cannot go stale.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
