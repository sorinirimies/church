//! [`Sealed`]: per-node identities and encrypted, authenticated frames, with keys agreed by X25519 and ML-KEM-768 together and forward secrecy. The whole account
//! is on [`Sealed`].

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
use std::time::Duration;
use tokio::time::Instant;
use x25519_dalek::{PublicKey, StaticSecret};

type Dk = <MlKem768 as KemCore>::DecapsulationKey;
type Ek = <MlKem768 as KemCore>::EncapsulationKey;

/// The length of an ML-KEM-768 public key and of its ciphertext.
const EK_LEN: usize = 1184;
const CT_LEN: usize = 1088;
/// What a node offers a peer: a ciphertext to the peer's identity, and a one-time X25519 key and ML-KEM key.
const OFFER: usize = CT_LEN + 32 + EK_LEN;
const HELLO: u8 = 1;
const DATA: u8 = 2;
const KID: usize = 16;
const NONCE: usize = 24;
const TAG: usize = 16;
/// Offers of a peer kept at a time (the one in use, and newer ones not yet proven by a frame).
const OFFERS: usize = 4;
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

/// The keys of one pair of nodes, for one offer of each.
struct Link {
    /// Names the key on the wire.
    kid: [u8; KID],
    send: [u8; 32],
    recv: [u8; 32],
}

/// What this node offers one peer, and the secrets behind it. The one-time keys exist only in memory: when the node stops (or trusts the peer anew) they are
/// gone, and with them the way back to every key made from them.
struct Mine {
    /// The offer as sent: the ciphertext, the one-time X25519 public key, the one-time ML-KEM public key.
    offer: Vec<u8>,
    hash: [u8; KID],
    /// The secret inside the ciphertext to the peer's identity.
    secret: [u8; 32],
    once_x: StaticSecret,
    once_dk: Dk,
}

/// An offer received in a peer's name, and this node's answer to it.
#[derive(Clone)]
struct Theirs {
    offer: Arc<[u8]>,
    hash: [u8; KID],
    /// This node's ciphertext to the offer's one-time ML-KEM key, and the secret in it.
    answer: Arc<[u8]>,
    answer_secret: [u8; 32],
    /// The keys, once the peer's answer to this node's offer has come.
    link: Option<Arc<Link>>,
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
    /// The peer's offers, newest last.
    theirs: Vec<Theirs>,
    said_hello_again: Option<Instant>,
}

impl Peer {
    fn links(&self) -> impl Iterator<Item = &Arc<Link>> {
        self.confirmed.iter().chain(
            self.theirs
                .iter()
                .filter_map(|t| t.link.as_ref())
                .filter(|l| self.confirmed.as_ref().is_none_or(|c| c.kid != l.kid)),
        )
    }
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

/// A [`Transport`] on which every node has its own identity, and frames between two nodes are encrypted and authenticated with a key only those two can know:
/// it seals every frame for the node it goes to and opens only frames sealed by a node it trusts.
///
/// **Post-quantum, hybrid.** An [`Identity`] is two key pairs: X25519 and ML-KEM-768 (FIPS 203). The key of a pair of nodes is derived (HKDF-SHA256) from the
/// X25519 agreement of their identities, a secret each encapsulated to the other's ML-KEM identity, and the same again with keys made for the occasion. So reading
/// the traffic, or speaking as a node, needs that node's X25519 secret **and** its ML-KEM secret: an attacker who can break X25519 (a quantum computer, also one
/// that comes later and is fed traffic recorded today) still has ML-KEM in the way, and a flaw found in ML-KEM still leaves X25519. Frames are sealed with
/// XChaCha20-Poly1305.
///
/// **Forward secrecy.** Besides its identity each node makes a one-time X25519 key and a one-time ML-KEM key per peer, kept only in memory, and the key of the pair
/// needs those too. Once a node has stopped, or has called [`trust`](Self::trust) for the peer again (which makes new ones), the keys it used cannot be made again:
/// someone who records the traffic and later steals both identities still cannot read it. There is no ratchet within a life: what one set of one-time keys
/// protected stands or falls together.
///
/// **What it gives.** Secrecy and integrity of every frame; each node is told apart (a node can speak only in its own name, and only to nodes that trust its
/// public identity); and a frame recorded earlier is useless against a node that has restarted.
///
/// **What it does not.** Hiding who talks to whom, or how much. And the cryptography is the RustCrypto implementations, which have not all been audited; this
/// composition has not been reviewed by a cryptographer.
///
/// **How two nodes get a key.** Three hellos (about 2.4 kB, 3.5 kB and 3.5 kB) the first time one has something to say; after that every frame costs 57 bytes
/// more than its content. A hello carries a tag only the two identities can make (from their X25519 agreement), so a stranger's hello is dropped unread; and a key
/// counts only once a frame arrives that it opens. When a node restarts, the first frame it cannot open makes it say hello again, and the pair has new keys one
/// resend later.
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

    /// Talk to `node`, which must hold the secret half of `public`. Calling it again for a node replaces what was trusted, forgets the keys agreed with it and
    /// makes new one-time keys (so it is also how to change keys with a peer while running). Returns whether `public` is usable: a malformed one, or this node's
    /// own name, is refused.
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
        let once_x = StaticSecret::from(random32());
        let (once_dk, once_ek) = MlKem768::generate(&mut OsRng);
        let offer = [
            ciphertext.as_slice(),
            PublicKey::from(&once_x).as_bytes(),
            once_ek.as_bytes().as_slice(),
        ]
        .concat();
        let peer = Peer {
            public: public.clone(),
            agreed: shared.to_bytes(),
            mine: Arc::new(Mine {
                hash: short(&Sha256::digest(&offer)),
                offer,
                secret: secret.into(),
                once_x,
                once_dk,
            }),
            confirmed: None,
            theirs: Vec::new(),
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

    /// The key that authenticates hellos from `sender` to `receiver`: from the X25519 agreement of the two identities, so only they can make one.
    fn hello_key(peer: &Peer, sender: &str, receiver: &str) -> Option<XChaCha20Poly1305> {
        let mut key = [0u8; 32];
        Hkdf::<Sha256>::new(Some(b"church-actor sealed v2 hello"), &peer.agreed)
            .expand(&names(sender, receiver), &mut key)
            .ok()?;
        Some(XChaCha20Poly1305::new(&key.into()))
    }

    /// This node's hello for a peer: its offer, its answer to the peer's newest offer (if it has one), and whether it has the peer's answer to its own.
    fn hello(&self, node: &NodeId, peer: &Peer) -> Option<Vec<u8>> {
        let mut body = [&[HELLO][..], &peer.mine.offer].concat();
        match peer.theirs.last() {
            Some(theirs) => {
                body.extend(theirs.hash);
                body.push(u8::from(theirs.link.is_some()));
                body.extend(theirs.answer.iter());
            }
            None => body.extend([0u8; KID + 1]),
        }
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let tag = Self::hello_key(peer, self.me.as_str(), node.as_str())?
            .encrypt(
                &nonce,
                Payload {
                    msg: &[],
                    aad: &body,
                },
            )
            .ok()?;
        Some([body.as_slice(), &nonce, &tag].concat())
    }

    /// An answer to `offer`: a secret encapsulated to its one-time ML-KEM key.
    fn answer(offer: &[u8]) -> Option<Theirs> {
        let ek = Encoded::<Ek>::try_from(&offer[CT_LEN + 32..]).ok()?;
        let (ciphertext, secret) = Ek::from_bytes(&ek).encapsulate(&mut OsRng).ok()?;
        Some(Theirs {
            offer: Arc::from(offer),
            hash: short(&Sha256::digest(offer)),
            answer: Arc::from(ciphertext.as_slice()),
            answer_secret: secret.into(),
            link: None,
        })
    }

    /// The keys this node and `peer` share for one offer of each, given the peer's answer to this node's offer. Both sides compute the same from their halves.
    fn link(
        &self,
        node: &NodeId,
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
        let to_my_identity = decapsulate(&self.identity.dk, their_ct)?;
        let to_my_once = decapsulate(&peer.mine.once_dk, their_answer)?;
        let once = peer
            .mine
            .once_x
            .diffie_hellman(&PublicKey::from(their_once_x));
        if !once.was_contributory() {
            return None;
        }
        // one order for both sides: by name
        let i_am_first = self.me.as_str() < node.as_str();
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
        // the key is bound to who the two are (names and identities) and to everything they exchanged
        let (first, second) = if i_am_first {
            (self.me.as_str(), node.as_str())
        } else {
            (node.as_str(), self.me.as_str())
        };
        let exchanged = [
            pick(&peer.mine.offer, &theirs.offer),
            pick(&theirs.answer, their_answer),
        ]
        .concat();
        let context = [
            names(first, second),
            pick(
                &self.identity.public.fingerprint(),
                &peer.public.fingerprint(),
            ),
            Sha256::digest(&exchanged).to_vec(),
        ]
        .concat();
        let kdf = Hkdf::<Sha256>::new(Some(b"church-actor sealed v2"), &secrets);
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
            send,
            recv,
        })
    }

    /// Take a hello that came in `from`'s name. `Err` when it is not one the two identities could have made; otherwise the hello to answer with, if the peer
    /// still lacks something from this node.
    fn take_hello(&self, from: &NodeId, peer: &Peer, hello: &[u8]) -> Result<Option<Vec<u8>>, ()> {
        let (body, tag) = hello.split_last_chunk::<{ NONCE + TAG }>().ok_or(())?;
        let (nonce, tag) = tag.split_at(NONCE);
        Self::hello_key(peer, from.as_str(), self.me.as_str())
            .ok_or(())?
            .decrypt(
                XNonce::from_slice(nonce),
                Payload {
                    msg: tag,
                    aad: body,
                },
            )
            .map_err(drop)?;
        let rest = body.get(1..).ok_or(())?;
        let (offer, rest) = rest.split_at_checked(OFFER).ok_or(())?;
        let (answers, rest) = rest.split_first_chunk::<KID>().ok_or(())?;
        let (has_my_answer, their_answer) = rest.split_first().ok_or(())?;
        let hash = short(&Sha256::digest(offer));
        let mut theirs = match peer.theirs.iter().find(|t| t.hash == hash) {
            Some(known) => known.clone(),
            None => Self::answer(offer).ok_or(())?,
        };
        let answers_mine = *answers == peer.mine.hash;
        if theirs.link.is_none() && answers_mine && their_answer.len() == CT_LEN {
            theirs.link = self.link(from, peer, &theirs, their_answer).map(Arc::new);
        }
        let now = atomically_blocking(|tx| {
            self.peers.update(tx, from, |mut p| {
                p.theirs.retain(|t| t.hash != theirs.hash);
                if p.theirs.len() >= OFFERS {
                    p.theirs.remove(0);
                }
                p.theirs.push(theirs.clone());
                p
            })
        })
        .ok_or(())?;
        // the peer lacks this node's offer, or its answer to the offer just taken: say it
        Ok(if answers_mine && *has_my_answer == 1 {
            None
        } else {
            self.hello(from, &now)
        })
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
                if let Some(hello) = self.hello(from, peer) {
                    let _ = self.inner.send(from, hello).await;
                }
            }
            return None;
        };
        let frame = Self::open(link, &header, rest)?;
        // only the peer could have sealed it: this is the key in use, and older offers are done with
        if peer.confirmed.as_ref().is_none_or(|c| c.kid != link.kid) {
            let proven = Arc::clone(link);
            atomically_blocking(|tx| {
                self.peers.update(tx, from, |mut p| {
                    p.theirs
                        .retain(|t| t.link.as_ref().is_some_and(|l| l.kid == proven.kid));
                    p.confirmed = Some(Arc::clone(&proven));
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
            return match self.hello(to, &peer) {
                Some(hello) => self.inner.send(to, hello).await,
                None => Ok(()),
            };
        }
        // normally one key. After a peer's restart there are two for a moment, and which one the peer has shows only when it answers: until then, under each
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
            let opened = match (peer, bytes.first()) {
                (Some(peer), Some(&HELLO)) => match self.take_hello(&from, &peer, &bytes) {
                    Ok(reply) => {
                        if let Some(hello) = reply {
                            let _ = self.inner.send(&from, hello).await;
                        }
                        continue;
                    }
                    Err(()) => None,
                },
                (Some(peer), Some(&DATA)) => self.on_data(&from, &peer, &bytes[1..]).await,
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

    type Node = Sealed<MemoryTransport>;

    fn sealed(net: &MemoryNetwork, name: &str, identity: Identity) -> Node {
        let id = NodeId::new(name);
        Sealed::new(net.endpoint(&id), &id, identity)
    }

    fn peer(s: &Node, who: &str) -> Peer {
        atomically_blocking(|tx| s.peers.get(tx, &NodeId::new(who))).expect("trusted")
    }

    /// Run the three hellos between `a` (called `a_name` by `b`) and "b"; the keys each ends up with for the other.
    fn handshake(a: &Node, a_name: &str, b: &Node) -> (Option<Arc<Link>>, Option<Arc<Link>>) {
        let (ida, idb) = (NodeId::new(a_name), NodeId::new("b"));
        let first = a.hello(&idb, &peer(a, "b")).expect("a hello");
        if let Ok(Some(second)) = b.take_hello(&ida, &peer(b, a_name), &first)
            && let Ok(Some(third)) = a.take_hello(&idb, &peer(a, "b"), &second)
        {
            assert_eq!(
                b.take_hello(&ida, &peer(b, a_name), &third),
                Ok(None),
                "three hellos are enough"
            );
        }
        // the newest: after a change of keys the older ones are still there until a frame proves the new
        let link = |s: &Node, who: &str| peer(s, who).links().last().cloned();
        (link(a, "b"), link(b, a_name))
    }

    fn agree(a: &Node, b: &Node) -> bool {
        match handshake(a, "a", b) {
            (Some(at_a), Some(at_b)) => {
                at_a.send == at_b.recv && at_a.recv == at_b.send && at_a.kid == at_b.kid
            }
            _ => false,
        }
    }

    /// The real node "a", and an attacker who presents a's public identity with secrets of its own choosing: the hardest case for the key derivation,
    /// since everything public (names, fingerprints) is as it should be.
    #[test]
    fn the_key_of_a_pair_needs_the_x25519_secret_and_the_ml_kem_secret() {
        let net = MemoryNetwork::new();
        let (real, other, ib) = (
            Identity::generate(),
            Identity::generate(),
            Identity::generate(),
        );
        let pb = ib.public();
        let b = sealed(&net, "b", ib);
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
        let try_as = |identity: Identity| {
            assert!(b.trust(&NodeId::new("a"), &real.public()));
            let a = sealed(&net, "a", identity);
            assert!(a.trust(&NodeId::new("b"), &pb));
            agree(&a, &b)
        };
        assert!(try_as(with(&real, &real)), "the real node");
        assert!(
            !try_as(with(&real, &other)),
            "the X25519 secret alone (a quantum computer broke it) is not enough"
        );
        assert!(
            !try_as(with(&other, &real)),
            "the ML-KEM secret alone (ML-KEM was flawed) is not enough"
        );
        assert!(!try_as(with(&other, &other)));
    }

    #[test]
    fn the_key_is_bound_to_the_two_names() {
        // the same two identities, but one calls itself by another name than the other knows it by: no common key
        let net = MemoryNetwork::new();
        let (ia, ib) = (Identity::generate(), Identity::generate());
        let (pa, pb) = (ia.public(), ib.public());
        let b = sealed(&net, "b", ib);
        assert!(b.trust(&NodeId::new("a"), &pa));
        let a2 = sealed(&net, "a2", ia);
        assert!(a2.trust(&NodeId::new("b"), &pb));
        let (at_a, at_b) = handshake(&a2, "a", &b);
        assert!(
            at_a.is_none() && at_b.is_none(),
            "not even the hello is taken"
        );
    }

    #[test]
    fn stealing_both_identities_later_does_not_give_the_keys_of_an_earlier_life() {
        let net = MemoryNetwork::new();
        let (seed_a, seed_b) = (
            Identity::generate().secret_bytes(),
            Identity::generate().secret_bytes(),
        );
        let make = || {
            let a = sealed(&net, "a", Identity::from_secret_bytes(&seed_a));
            let b = sealed(&net, "b", Identity::from_secret_bytes(&seed_b));
            assert!(a.trust(&NodeId::new("b"), &b.identity.public()));
            assert!(b.trust(&NodeId::new("a"), &a.identity.public()));
            (a, b)
        };
        // the life that was recorded
        let (a, b) = make();
        let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
        let first = a.hello(&idb, &peer(&a, "b")).expect("a hello");
        let second = b
            .take_hello(&ida, &peer(&b, "a"), &first)
            .expect("taken")
            .expect("an answer");
        let third = a
            .take_hello(&idb, &peer(&a, "b"), &second)
            .expect("taken")
            .expect("an answer");
        assert_eq!(b.take_hello(&ida, &peer(&b, "a"), &third), Ok(None));
        let used = peer(&a, "b").links().next().cloned().expect("a key");
        drop((a, b));

        // later: both identities are stolen, and the thief has the three hellos. Everything in them that an identity opens, it opens: the secrets the
        // two encapsulated to each other's identities. What it cannot have is what was only ever in the memory of the two nodes
        let part = |hello: &[u8], at: usize, len: usize| hello[at..at + len].to_vec();
        let (a_offer, b_offer) = (part(&first, 1, OFFER), part(&second, 1, OFFER));
        let b_answer = part(&second, 1 + OFFER + KID + 1, CT_LEN);
        let a_answer = part(&third, 1 + OFFER + KID + 1, CT_LEN);
        let open = |seed: &[u8; 96], ct: &[u8]| -> [u8; 32] {
            let ct = Ciphertext::<MlKem768>::try_from(ct).expect("a ciphertext");
            Identity::from_secret_bytes(seed)
                .dk
                .decapsulate(&ct)
                .expect("decapsulated")
                .into()
        };
        let (thief, _) = make();
        let mut as_a = peer(&thief, "b");
        let (unknown_dk, _) = MlKem768::generate(&mut OsRng);
        as_a.mine = Arc::new(Mine {
            hash: short(&Sha256::digest(&a_offer)),
            secret: open(&seed_b, &a_offer[..CT_LEN]),
            offer: a_offer,
            once_x: StaticSecret::from([7; 32]),
            once_dk: unknown_dk,
        });
        let theirs = Theirs {
            hash: short(&Sha256::digest(&b_offer)),
            offer: Arc::from(b_offer),
            answer: Arc::from(a_answer),
            answer_secret: [0; 32],
            link: None,
        };
        let guess = thief
            .link(&idb, &as_a, &theirs, &b_answer)
            .expect("some key");
        assert!(
            guess.send != used.send && guess.recv != used.recv,
            "both identities and the recording gave the old key back"
        );
        // and trusting a peer anew changes the keys of a running pair
        let (a, b) = make();
        assert!(agree(&a, &b));
        let before = peer(&a, "b").links().next().cloned().expect("a key");
        assert!(a.trust(&idb, &b.identity.public()));
        assert!(agree(&a, &b));
        assert_ne!(peer(&a, "b").links().last().expect("a key").kid, before.kid);
    }
}
