//! [`Sealed`]: per-node identities and encrypted, authenticated frames, with keys agreed by X25519 and ML-KEM-768 together. The whole account is on [`Sealed`].

use crate::transport::Transport;
use crate::wire::NodeId;
use chacha20poly1305::aead::{Aead, AeadCore, KeyInit, OsRng, Payload, rand_core::RngCore};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use church_stm::{TMap, atomically_blocking};
use hkdf::Hkdf;
use ml_kem::kem::{Decapsulate, Encapsulate};
use ml_kem::{Ciphertext, Encoded, EncodedSizeUser, KemCore, MlKem768};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use x25519_dalek::{PublicKey, StaticSecret};

type Dk = <MlKem768 as KemCore>::DecapsulationKey;
type Ek = <MlKem768 as KemCore>::EncapsulationKey;

/// The length of an ML-KEM-768 public key and of its ciphertext.
const EK_LEN: usize = 1184;
const CT_LEN: usize = 1088;
const HELLO: u8 = 1;
const DATA: u8 = 2;
const KID: usize = 16;
const NONCE: usize = 24;
/// Keys offered and not yet proven by a frame, per peer. More than one so that a forged hello cannot push out a real one that is about to be proven.
const CANDIDATES: usize = 2;
/// A frame that cannot be opened is answered with a hello at most this often per peer: a restarted peer gets its answer, a flood of junk gets one.
const HELLO_AGAIN: Duration = Duration::from_millis(250);

/// A node's secret identity: an X25519 key and an ML-KEM-768 key, both made from 96 secret bytes. Keep those bytes like a private key.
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

    /// The public half, to give to the nodes that should trust this one.
    #[must_use]
    pub fn public(&self) -> PublicIdentity {
        self.public.clone()
    }
}

/// A node's public identity: what other nodes need to trust it. Not secret; it must reach them unaltered (a configuration file, not the network it protects).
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

/// The keys of one pair of nodes, for one life of each.
struct Link {
    /// Names the key on the wire.
    kid: [u8; KID],
    /// The peer's hello this key came from.
    their_hello: [u8; KID],
    send: [u8; 32],
    recv: [u8; 32],
}

/// What this node sends a peer to agree on a key, and the secret inside it.
struct Mine {
    ciphertext: Vec<u8>,
    secret: [u8; 32],
    hash: [u8; KID],
}

/// What is known of one trusted peer.
#[derive(Clone)]
struct Peer {
    public: PublicIdentity,
    /// The X25519 agreement of the two identities.
    agreed: [u8; 32],
    mine: Arc<Mine>,
    /// The key a frame from the peer has proven.
    confirmed: Option<Arc<Link>>,
    /// Keys from hellos in the peer's name, newest last: any of them may be the real one until a frame says which.
    candidates: Vec<Arc<Link>>,
    said_hello_again: Option<Instant>,
}

impl Peer {
    fn links(&self) -> impl Iterator<Item = &Arc<Link>> {
        self.confirmed.iter().chain(&self.candidates)
    }
}

fn short(hash: &[u8]) -> [u8; KID] {
    let mut out = [0u8; KID];
    out.copy_from_slice(&hash[..KID]);
    out
}

/// A [`Transport`] on which every node has its own identity, and frames between two nodes are encrypted and authenticated with a key only those two can know:
/// it seals every frame for the node it goes to and opens only frames sealed by a node it trusts.
///
/// **Post-quantum, hybrid.** An [`Identity`] is two key pairs: X25519 and ML-KEM-768 (FIPS 203). The key of a pair of nodes is derived (HKDF-SHA256) from three
/// secrets together: the X25519 agreement of their two identities, a secret the first encapsulated to the second's ML-KEM key, and one the second encapsulated to the
/// first's. So reading the traffic, or speaking as a node, needs that node's X25519 secret **and** its ML-KEM secret: an attacker who can break X25519 (a quantum
/// computer, also one that comes later and is fed traffic recorded today) still has ML-KEM in the way, and a flaw found in ML-KEM still leaves X25519. Frames are
/// sealed with XChaCha20-Poly1305.
///
/// **What it gives.** Secrecy and integrity of every frame; each node is told apart (a node can speak only in its own name, and only to nodes that trust its public
/// identity); and a frame recorded earlier is useless against a node that has restarted, because each life of a node puts a fresh secret into the key.
///
/// **What it does not.** Forward secrecy: someone who later steals a node's identity *and* has the recorded traffic can read it (the secrets are fresh per life, but
/// encapsulated to long-lived keys). Hiding who talks to whom, or how much. And the cryptography is the RustCrypto implementations, which have not all been
/// audited; this composition has not been reviewed by a cryptographer.
///
/// **How two nodes get a key.** Each sends the other one `hello` (1.1 kB: its ML-KEM ciphertext) the first time it has something to say; after that every frame
/// costs 57 bytes more than its content. Nothing is trusted because of a hello: a key counts once a frame arrives that it opens, so a forged hello in a node's name
/// cannot replace the key in use. When a node restarts, the first frame it cannot open makes it say hello again, and the pair has a new key one resend later.
pub struct Sealed<T> {
    inner: T,
    me: NodeId,
    identity: Identity,
    peers: TMap<NodeId, Peer>,
    rejected: AtomicU64,
    not_sent: AtomicU64,
}

impl<T> std::fmt::Debug for Sealed<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sealed")
            .field("node", &self.me)
            .field("identity", &self.identity.public)
            .field("rejected", &self.rejected())
            .finish_non_exhaustive()
    }
}

impl<T> Sealed<T> {
    /// `inner`, as node `me` with `identity`, trusting nobody yet: see [`trust`](Self::trust).
    #[must_use]
    pub fn new(inner: T, me: &NodeId, identity: Identity) -> Self {
        Self {
            inner,
            me: me.clone(),
            identity,
            peers: TMap::new(),
            rejected: AtomicU64::new(0),
            not_sent: AtomicU64::new(0),
        }
    }

    /// Talk to `node`, which must hold the secret half of `public`. Calling it again for a node replaces what was trusted (and forgets the keys agreed with it).
    /// Returns whether `public` is usable: a malformed one, or this node's own name, is refused.
    pub fn trust(&self, node: &NodeId, public: &PublicIdentity) -> bool {
        let Ok(encoded) = Encoded::<Ek>::try_from(public.kem.as_slice()) else {
            return false;
        };
        if *node == self.me {
            return false;
        }
        let shared = self.identity.x.diffie_hellman(&PublicKey::from(public.x));
        // a public key of low order would make the agreement the same for everyone
        if !shared.was_contributory() {
            return false;
        }
        let Ok((ciphertext, secret)) = Ek::from_bytes(&encoded).encapsulate(&mut OsRng) else {
            return false;
        };
        let peer = Peer {
            public: public.clone(),
            agreed: shared.to_bytes(),
            mine: Arc::new(Mine {
                hash: short(&Sha256::digest(ciphertext.as_slice())),
                ciphertext: ciphertext.to_vec(),
                secret: secret.into(),
            }),
            confirmed: None,
            candidates: Vec::new(),
            said_hello_again: None,
        };
        atomically_blocking(|tx| self.peers.insert(tx, node.clone(), peer.clone()));
        true
    }

    /// Stop talking to `node`: its frames are dropped from now on. Whether it was trusted.
    pub fn distrust(&self, node: &NodeId) -> bool {
        atomically_blocking(|tx| self.peers.remove(tx, node)).is_some()
    }

    /// Frames dropped on arrival: from a node not trusted, not sealed with a key this node shares, or altered.
    #[must_use]
    pub fn rejected(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }

    /// Frames not sent: to a node not trusted, or while no key was agreed yet (a hello went instead; the node sends the frame again).
    #[must_use]
    pub fn not_sent(&self) -> u64 {
        self.not_sent.load(Ordering::Relaxed)
    }

    /// The keys this node and `peer` share, given the peer's hello. Both sides compute the same from their own halves.
    fn link(&self, node: &NodeId, peer: &Peer, their_ciphertext: &[u8]) -> Option<Link> {
        let ct = Ciphertext::<MlKem768>::try_from(their_ciphertext).ok()?;
        // never fails for a ciphertext of the right length: a wrong one gives a secret nobody else has
        let theirs: [u8; 32] = self.identity.dk.decapsulate(&ct).ok()?.into();
        // one order for both sides: by name
        let i_am_first = self.me.as_str() < node.as_str();
        let pick = |mine: &'_ [u8], theirs: &'_ [u8]| -> Vec<u8> {
            if i_am_first {
                [mine, theirs].concat()
            } else {
                [theirs, mine].concat()
            }
        };
        let secrets = [peer.agreed.as_slice(), &pick(&peer.mine.secret, &theirs)].concat();
        let ciphertexts = pick(&peer.mine.ciphertext, their_ciphertext);
        let names = |a: &str, b: &str| {
            let mut out = Vec::new();
            for n in [a, b] {
                out.extend((n.len() as u64).to_le_bytes());
                out.extend(n.as_bytes());
            }
            out
        };
        // the key is bound to who the two are (names and identities) and to this exchange
        let (first, second) = if i_am_first {
            (self.me.as_str(), node.as_str())
        } else {
            (node.as_str(), self.me.as_str())
        };
        let context = [
            names(first, second),
            pick(
                &self.identity.public.fingerprint(),
                &peer.public.fingerprint(),
            ),
            Sha256::digest(&ciphertexts).to_vec(),
        ]
        .concat();
        let kdf = Hkdf::<Sha256>::new(Some(b"church-actor sealed v1"), &secrets);
        let key = |label: &[u8]| -> Option<[u8; 32]> {
            let mut out = [0u8; 32];
            kdf.expand_multi_info(&[&context, label], &mut out).ok()?;
            Some(out)
        };
        let (first_to_second, second_to_first) =
            (key(b"first to second")?, key(b"second to first")?);
        let (send, recv) = if i_am_first {
            (first_to_second, second_to_first)
        } else {
            (second_to_first, first_to_second)
        };
        Some(Link {
            kid: short(&key(b"key id")?),
            their_hello: short(&Sha256::digest(their_ciphertext)),
            send,
            recv,
        })
    }

    /// This node's hello for a peer: its ciphertext, and which hello of the peer it has (so the peer knows whether to say its own again).
    fn hello(peer: &Peer) -> Vec<u8> {
        let has = peer
            .links()
            .last()
            .map_or([0u8; KID], |link| link.their_hello);
        [&[HELLO][..], &peer.mine.ciphertext, &has].concat()
    }

    fn seal(link: &Link, frame: &[u8]) -> Option<Vec<u8>> {
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let header = [&[DATA][..], &link.kid].concat();
        let sealed = XChaCha20Poly1305::new(&link.send.into())
            .encrypt(
                &nonce,
                Payload {
                    msg: frame,
                    aad: &header,
                },
            )
            .ok()?;
        Some([header.as_slice(), &nonce, &sealed].concat())
    }

    fn open(link: &Link, header: &[u8], rest: &[u8]) -> Option<Vec<u8>> {
        let (nonce, sealed) = rest.split_first_chunk::<NONCE>()?;
        XChaCha20Poly1305::new(&link.recv.into())
            .decrypt(
                XNonce::from_slice(nonce),
                Payload {
                    msg: sealed,
                    aad: header,
                },
            )
            .ok()
    }
}

impl<T: Transport> Sealed<T> {
    /// A hello came in `from`'s name. It proves nothing yet: the key it leads to is kept beside the others until a frame arrives that it opens.
    async fn on_hello(&self, from: &NodeId, peer: &Peer, body: &[u8]) {
        let Some((ciphertext, has_mine)) = body.split_last_chunk::<KID>() else {
            return;
        };
        if ciphertext.len() != CT_LEN {
            self.rejected.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let hash = short(&Sha256::digest(ciphertext));
        let mut answer_with = None;
        if peer.links().all(|link| link.their_hello != hash)
            && let Some(link) = self.link(from, peer, ciphertext)
        {
            let link = Arc::new(link);
            answer_with = atomically_blocking(|tx| {
                self.peers.update(tx, from, |mut p| {
                    if p.candidates.len() >= CANDIDATES {
                        p.candidates.remove(0);
                    }
                    p.candidates.push(Arc::clone(&link));
                    p
                })
            });
        }
        // the peer does not have this node's hello (it is new, or has restarted): say it
        if *has_mine != peer.mine.hash {
            let hello = Self::hello(answer_with.as_ref().unwrap_or(peer));
            let _ = self.inner.send(from, hello).await;
        }
    }

    /// A sealed frame came in `from`'s name: the frame, if a key shared with that node opens it.
    async fn on_data(&self, from: &NodeId, peer: &Peer, body: &[u8]) -> Option<Vec<u8>> {
        let (kid, rest) = body.split_first_chunk::<KID>()?;
        let header = [&[DATA][..], kid].concat();
        let Some(link) = peer.links().find(|link| link.kid == *kid) else {
            // sealed with a key this node does not have: it, or the peer, has restarted. Say hello (not for every such frame: they may be junk)
            let now = Instant::now();
            let due = peer
                .said_hello_again
                .is_none_or(|t| now.duration_since(t) >= HELLO_AGAIN);
            if due {
                atomically_blocking(|tx| {
                    self.peers.update(tx, from, |mut p| {
                        p.said_hello_again = Some(now);
                        p
                    })
                });
                let _ = self.inner.send(from, Self::hello(peer)).await;
            }
            return None;
        };
        let frame = Self::open(link, &header, rest)?;
        // only the peer could have sealed it: this is the key, the others in its name were not
        if peer.confirmed.as_ref().is_none_or(|c| c.kid != link.kid) {
            let proven = Arc::clone(link);
            atomically_blocking(|tx| {
                self.peers.update(tx, from, |mut p| {
                    p.confirmed = Some(Arc::clone(&proven));
                    p.candidates.clear();
                    p
                })
            });
        }
        Some(frame)
    }
}

impl<T: Transport> Transport for Sealed<T> {
    type Error = T::Error;

    async fn send(&self, to: &NodeId, frame: Vec<u8>) -> Result<(), T::Error> {
        let Some(peer) = atomically_blocking(|tx| self.peers.get(tx, to)) else {
            self.not_sent.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        };
        if peer.links().next().is_none() {
            // no key yet: say hello; the node sends the frame again, and by then there is one
            self.not_sent.fetch_add(1, Ordering::Relaxed);
            return self.inner.send(to, Self::hello(&peer)).await;
        }
        // normally one key. After a hello in the peer's name there may be more, and which is real shows only when the peer answers: until then, under each
        for link in peer.links() {
            if let Some(sealed) = Self::seal(link, &frame) {
                self.inner.send(to, sealed).await?;
            }
        }
        Ok(())
    }

    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, T::Error> {
        loop {
            let Some((from, bytes)) = self.inner.receive().await? else {
                return Ok(None);
            };
            let peer = atomically_blocking(|tx| self.peers.get(tx, &from));
            let opened = match (peer, bytes.split_first()) {
                (Some(peer), Some((&HELLO, body))) => {
                    self.on_hello(&from, &peer, body).await;
                    continue;
                }
                (Some(peer), Some((&DATA, body))) => self.on_data(&from, &peer, body).await,
                _ => None,
            };
            match opened {
                Some(frame) => return Ok(Some((from, frame))),
                None => {
                    self.rejected.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::{MemoryNetwork, MemoryTransport};

    fn sealed(net: &MemoryNetwork, name: &str, identity: Identity) -> Sealed<MemoryTransport> {
        let id = NodeId::new(name);
        Sealed::new(net.endpoint(&id), &id, identity)
    }

    /// Whether node "a" (as `a`) and node "b" end up with the same key: what "a" sends, "b" can open.
    fn agree(a: &Sealed<MemoryTransport>, b: &Sealed<MemoryTransport>) -> bool {
        let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
        let peer = |s: &Sealed<MemoryTransport>, who: &NodeId| {
            atomically_blocking(|tx| s.peers.get(tx, who)).expect("trusted")
        };
        let (b_in_a, a_in_b) = (peer(a, &idb), peer(b, &ida));
        let at_a = a
            .link(&idb, &b_in_a, &a_in_b.mine.ciphertext)
            .expect("a link");
        let at_b = b
            .link(&ida, &a_in_b, &b_in_a.mine.ciphertext)
            .expect("a link");
        at_a.send == at_b.recv && at_a.recv == at_b.send && at_a.kid == at_b.kid
    }

    /// The real node "a", and an attacker who presents a's public identity with secrets of its own choosing: the hardest case for the key derivation,
    /// since everything public (names, fingerprints, ciphertexts) is as it should be.
    #[test]
    fn the_key_of_a_pair_needs_the_x25519_secret_and_the_ml_kem_secret() {
        let net = MemoryNetwork::new();
        let (real, other, ib) = (
            Identity::generate(),
            Identity::generate(),
            Identity::generate(),
        );
        let b = sealed(&net, "b", ib);
        assert!(b.trust(&NodeId::new("a"), &real.public()));
        let as_a = |identity: Identity| {
            let a = sealed(&net, "a", identity);
            assert!(a.trust(&NodeId::new("b"), &b.identity.public()));
            a
        };
        let with = |x: &Identity, kem: &Identity| {
            let (x, kem) = (
                Identity::from_secret_bytes(&x.seed),
                Identity::from_secret_bytes(&kem.seed),
            );
            Identity {
                seed: [0; 96],
                x: x.x.clone(),
                dk: kem.dk.clone(),
                public: real.public(),
            }
        };
        assert!(agree(&as_a(with(&real, &real)), &b), "the real node");
        assert!(
            !agree(&as_a(with(&real, &other)), &b),
            "the X25519 secret alone (a quantum computer broke it) is not enough"
        );
        assert!(
            !agree(&as_a(with(&other, &real)), &b),
            "the ML-KEM secret alone (ML-KEM was flawed) is not enough"
        );
        assert!(!agree(&as_a(with(&other, &other)), &b));
    }

    #[test]
    fn the_key_is_bound_to_the_two_names() {
        // the same two identities under other names: another key (a frame for one pair is no use to another)
        let net = MemoryNetwork::new();
        let (seed_a, seed_b) = (
            Identity::generate().secret_bytes(),
            Identity::generate().secret_bytes(),
        );
        let b = sealed(&net, "b", Identity::from_secret_bytes(&seed_b));
        let pa = Identity::from_secret_bytes(&seed_a).public();
        assert!(b.trust(&NodeId::new("a"), &pa));
        // b knows the identity as "a"; it calls itself "a2" at its own end
        let id = NodeId::new("a2");
        let a2 = Sealed::new(net.endpoint(&id), &id, Identity::from_secret_bytes(&seed_a));
        assert!(a2.trust(&NodeId::new("b"), &b.identity.public()));
        let peer = |s: &Sealed<MemoryTransport>, who: &str| {
            atomically_blocking(|tx| s.peers.get(tx, &NodeId::new(who))).expect("trusted")
        };
        let (b_in_a, a_in_b) = (peer(&a2, "b"), peer(&b, "a"));
        let at_a = a2
            .link(&NodeId::new("b"), &b_in_a, &a_in_b.mine.ciphertext)
            .expect("a link");
        let at_b = b
            .link(&NodeId::new("a"), &a_in_b, &b_in_a.mine.ciphertext)
            .expect("a link");
        assert_ne!(at_a.send, at_b.recv);
    }
}
