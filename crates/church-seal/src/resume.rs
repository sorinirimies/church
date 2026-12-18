//! Session resumption: a peer pair that has had keys can make **new** keys from a secret they both kept, with two frames of 49 and 65 bytes instead of the 9 kB
//! handshake. For phones and microcontrollers that sleep, and for a peer that restarts and kept its [`export_sessions`](Channel::export_sessions).
//!
//! It is **off** unless [`Settings::resume`](crate::Settings::resume) is on, and it is additive: a peer that does not know it ignores the frames (they are kinds 4 and 5), and the full handshake
//! is what happens when resuming cannot.
//!
//! # The secret is a key
//!
//! The thing kept between runs, the **root**, is secret: whoever holds it can resume as that peer, exactly as whoever holds the identity can. Store it where secrets are
//! stored (and encrypted at rest). Each resumption makes a **new root** from the old one and fresh numbers from both sides, so a root stolen at one time does not
//! give the keys of sessions that were resumed before it; the old root is dropped as soon as the new keys are proven (a message under them opened).
//!
//! # The protocol
//!
//! ```text
//! A -> B   REQ  = 4 | rid(8) | n(8) | nonce_a(16) | tag                     49 bytes
//! B -> A   ACK  = 5 | rid(8) | n(8) | nonce_a(16) | nonce_b(16) | tag       65 bytes
//! A -> B   CONFIRM (the usual one, under the new keys)            25 bytes
//! ```
//!
//! `rid` is 8 bytes of `HMAC(root, "resume id")` naming which root; `n` is a hello number of A's (it must be above every one B has taken from A, so a recorded REQ
//! is refused); each nonce is fresh from its respective peer. Tags are `HMAC-SHA256(HMAC(root, "resume tag"), frame || names(sender, receiver))[..16]`.
//! Both sides derive the same labelled outputs as the full handshake, using `HKDF-SHA256(salt "church-seal resume both nonces", ikm = root || n || nonce_a || nonce_b)`
//! and the context `names(initiator, responder) || rid`.

use super::{
    ACK_LEN, Channel, Hkdf, Link, Opened, Peer, REQ_LEN, RESUME_ACK, RESUME_REQ, Sha256, TAG,
    confirm, derive, hello_key, issue_hello, mac, names, next_hello, short, tag, tag_is_right,
};
use crate::state::StateError;
use alloc::collections::BTreeMap;
use alloc::string::ToString;
use alloc::vec;
use alloc::vec::Vec;
use rand_core::RngCore;
use sha2::Digest;
use subtle::ConstantTimeEq;
use zeroize::{Zeroize, Zeroizing};

/// How many roots a peer keeps: the newest, and those a resumption in doubt may still need (a lost ACK, or two peers resuming at once).
const MAX_ROOTS: usize = 4;
const MAGIC: &[u8; 4] = b"CSR2";

#[derive(Clone)]
pub(crate) struct SavedRoots {
    binding: [u8; 32],
    roots: Zeroizing<Vec<[u8; 32]>>,
}

fn binding(me: &str, identity: &super::Identity, name: &str, peer: &Peer) -> [u8; 32] {
    use hmac::Mac;
    let key = Zeroizing::new(hello_key(peer, me, name));
    mac(
        &*key,
        &[
            b"church-seal saved roots with directional confirmation",
            &identity.public.fingerprint(),
            &peer.public.fingerprint(),
        ],
    )
    .finalize()
    .into_bytes()
    .into()
}
const SUM: usize = 8;

fn rid(root: &[u8; 32]) -> [u8; 8] {
    short(&derive(root, b"resume id"))
}

fn resume_key(root: &[u8; 32]) -> [u8; 32] {
    derive(root, b"resume tag")
}

/// The bytes of [`Channel::export_sessions`](super::Channel::export_sessions). The header counts the peers it writes: at most `count` of `kept`, and never
/// more than the format's `u32`, so the count and the entries always agree. A peer keeps at most `u8::MAX` roots (in practice [`MAX_ROOTS`]).
fn encode_sessions<'a>(
    count: usize,
    kept: impl IntoIterator<Item = (&'a str, [u8; 32], &'a [[u8; 32]])>,
) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    let at = out.len();
    out.extend_from_slice(&[0; 4]);
    let mut written: u32 = 0;
    for (name, binding, roots) in kept.into_iter().take(count.min(u32::MAX as usize)) {
        written += 1;
        let name = crate::state::bounded_name(name);
        let roots = &roots[..roots.len().min(usize::from(u8::MAX))];
        out.extend_from_slice(&u16::try_from(name.len()).unwrap_or(u16::MAX).to_le_bytes());
        out.extend_from_slice(name);
        out.extend_from_slice(&binding);
        out.push(u8::try_from(roots.len()).unwrap_or(u8::MAX));
        for root in roots {
            out.extend_from_slice(root);
        }
    }
    out[at..at + 4].copy_from_slice(&written.to_le_bytes());
    let sum = Sha256::digest(&out);
    out.extend_from_slice(&sum[..SUM]);
    out
}

#[cfg(test)]
mod tests {
    use super::encode_sessions;

    #[cfg(feature = "std")]
    #[test]
    fn long_session_names_are_cut_at_a_character_boundary_through_the_count_seam() {
        let prefix = "a".repeat(usize::from(u16::MAX) - 1);
        let name = format!("{prefix}é-tail");
        let roots = [[1u8; 32]];
        let peers = [
            (name.as_str(), [9u8; 32], &roots[..]),
            ("other", [8; 32], &roots[..]),
        ];
        let bytes = encode_sessions(usize::MAX, peers);
        let settings = crate::Settings {
            resume: true,
            ..Default::default()
        };
        let mut channel = crate::Channel::with_settings(
            "me",
            crate::Identity::from_secret_bytes(&[7; 96]),
            settings,
        );
        channel
            .import_sessions(&bytes)
            .expect("UTF-8 names and count match");
        assert_eq!(
            channel.export_sessions(),
            encode_sessions(
                2,
                [
                    (prefix.as_str(), [9u8; 32], &roots[..]),
                    ("other", [8; 32], &roots[..])
                ]
            )
        );
    }

    /// The header counts the peers it writes, whatever count the caller claims (a count past `u32::MAX` is tested with two peers: that many would take
    /// far too much memory).
    #[test]
    fn the_session_header_counts_the_peers_it_writes() {
        let roots = [[1u8; 32], [2; 32]];
        let peers = [("a", [9u8; 32], &roots[..]), ("bb", [8; 32], &roots[..1])];
        // magic (4), then the count
        let count_at = |bytes: &[u8]| u32::from_le_bytes(bytes[4..8].try_into().expect("header"));
        assert_eq!(count_at(&encode_sessions(1, peers)), 1);
        let past_u32 = (u32::MAX as usize).saturating_add(1);
        let whole = encode_sessions(past_u32, peers);
        assert_eq!(count_at(&whole), 2);
        // magic, count, then per peer: name (2 + len), binding (32), root count (1), roots (32 each), then the checksum (8)
        assert_eq!(
            whole.len(),
            4 + 4 + (2 + 1 + 32 + 1 + 64) + (2 + 2 + 32 + 1 + 32) + 8
        );
        let empty = encode_sessions(past_u32, core::iter::empty());
        assert_eq!(count_at(&empty), 0);
        assert_eq!(empty.len(), 4 + 4 + 8);
    }
}

#[derive(Clone)]
pub(crate) struct Pending {
    n: u64,
    nonce_a: [u8; 16],
    root: Zeroizing<[u8; 32]>,
}

/// Session keys bind the two nonces and ordered initiator/responder roles.
fn resumed_link(
    me: &str,
    node: &str,
    root: &[u8; 32],
    n: u64,
    nonces: &[u8; 32],
    initiated: bool,
    now_ms: u64,
) -> Option<Link> {
    let i_am_first = me < node;
    let mut ikm = Zeroizing::new([0u8; 72]);
    ikm[..32].copy_from_slice(root);
    ikm[32..40].copy_from_slice(&n.to_le_bytes());
    ikm[40..].copy_from_slice(nonces);
    let kdf = Hkdf::<Sha256>::new(Some(b"church-seal resume both nonces"), ikm.as_slice());
    drop(ikm);
    let (initiator, responder) = if initiated { (me, node) } else { (node, me) };
    let context = [names(initiator, responder), rid(root).to_vec()].concat();
    let key = |label: &[u8]| -> Option<[u8; 32]> {
        let mut out = [0u8; 32];
        kdf.expand_multi_info(&[&context, label], &mut out).ok()?;
        Some(out)
    };
    let mut link = Link::from_schedule(key, i_am_first, now_ms)?;
    link.authentication = crate::AuthenticationKind::Resumption;
    Some(link)
}

pub(crate) fn remember(peer: &mut Peer, root: [u8; 32]) {
    if let Some(i) = peer.roots.iter().position(|r| *r == root) {
        peer.roots.remove(i).zeroize();
    }
    if peer.roots.len() == MAX_ROOTS {
        if let Some(last) = peer.roots.last_mut() {
            last.zeroize();
        }
        peer.roots.pop();
    }
    peer.roots.insert(0, root);
}

impl Channel {
    /// Whether a resumption could be tried with `peer` now: resuming is on and a root is held.
    #[must_use]
    pub fn can_resume(&self, peer: &str) -> bool {
        self.settings.resume && self.peers.get(peer).is_some_and(|p| !p.roots.is_empty())
    }

    /// The first frame of a resumption, when there are no keys and a root is held: what [`seal`](Self::seal) sends instead of a hello. After
    /// [`Settings::resume_attempts`] of them with no answer the root is dropped and the full handshake takes over.
    pub(crate) fn resume_request(&mut self, peer: &str) -> Option<Vec<u8>> {
        if !self.settings.resume {
            return None;
        }
        let state = self.peers.get_mut(peer)?;
        // the newest root first, and on each retry the next: a peer that made two sets of keys at once may know only one of them
        let root = Zeroizing::new(
            *state
                .roots
                .get(state.resume_tries as usize % state.roots.len().max(1))?,
        );
        if state.resume_tries >= self.settings.resume_attempts {
            // the peer does not answer: it has lost the root. The full handshake is the way back.
            for r in &mut state.roots {
                r.zeroize();
            }
            state.roots.clear();
            state.resume_tries = 0;
            state.resume_pending = None;
            return None;
        }
        state.resume_tries += 1;
        let n = next_hello(&mut self.hello_n)?;
        let mut nonce_a = [0u8; 16];
        self.rng.fill_bytes(&mut nonce_a);
        let body = [&[RESUME_REQ][..], &rid(&root), &n.to_le_bytes(), &nonce_a].concat();
        let key = Zeroizing::new(resume_key(&root));
        let tag = tag(key.as_slice(), &[&body, &names(&self.me, peer)]);
        state.resume_pending = Some(Pending { n, nonce_a, root });
        Some([body.as_slice(), &tag].concat())
    }

    /// A resumption asked for by `from`: `None` when it is not one this peer can answer (the frame is refused).
    pub(crate) fn take_resume_req(
        &mut self,
        from: &str,
        frame: &[u8],
        now_ms: u64,
    ) -> Option<Opened> {
        if !self.settings.resume || frame.len() != REQ_LEN {
            return None;
        }
        let peer = self.peers.get_mut(from)?;
        let (body, their_tag) = frame.split_last_chunk::<TAG>()?;
        let id: [u8; 8] = body.get(1..9)?.try_into().ok()?;
        let n = u64::from_le_bytes(body.get(9..17)?.try_into().ok()?);
        let Some(root) = peer.roots.iter().find(|r| rid(r) == id).copied() else {
            // a root this peer does not hold (it lost it, or never had it): the full handshake, when answering unknown keys is allowed
            if self.settings.answer_unknown_keys
                && peer
                    .hello_again_at
                    .is_none_or(|at| now_ms.saturating_sub(at) >= self.settings.hello_again_ms)
            {
                peer.hello_again_at = Some(now_ms);
                let reply = vec![issue_hello(&mut self.hello_n, &self.me, from, peer)?];
                return Some(Opened {
                    reply,
                    rejected: true,
                    ..Opened::default()
                });
            }
            return None;
        };
        let root = Zeroizing::new(root);
        let key = Zeroizing::new(resume_key(&root));
        if !tag_is_right(key.as_slice(), &[body, &names(from, &self.me)], their_tag) {
            return None;
        }
        // a recorded request is a request numbered no higher than one taken: refused before any key is made
        if peer.hello_seen.is_some_and(|seen| n <= seen) {
            return None;
        }
        if !self.hello_budget_allows(now_ms) {
            self.shed += 1;
            return None;
        }
        let peer = self.peers.get_mut(from)?;
        peer.hello_seen = Some(n);
        let mut nonces = [0u8; 32];
        nonces[..16].copy_from_slice(body.get(17..33)?);
        self.rng.fill_bytes(&mut nonces[16..]);
        let mut link = resumed_link(&self.me, from, &root, n, &nonces, false, now_ms)?;
        link.order = peer.next_order;
        peer.next_order += 1;
        remember(peer, link.root);
        peer.add_link(link);
        let ack = [&[RESUME_ACK][..], &rid(&root), &n.to_le_bytes(), &nonces].concat();
        let tag = tag(key.as_slice(), &[&ack, &names(&self.me, from)]);
        self.index(from);
        Some(Opened {
            reply: vec![[ack.as_slice(), &tag].concat()],
            ..Opened::default()
        })
    }

    /// The answer to a resumption this peer asked for.
    pub(crate) fn take_resume_ack(
        &mut self,
        from: &str,
        frame: &[u8],
        now_ms: u64,
    ) -> Option<Opened> {
        if !self.settings.resume || frame.len() != ACK_LEN {
            return None;
        }
        let peer = self.peers.get_mut(from)?;
        let (body, their_tag) = frame.split_last_chunk::<TAG>()?;
        let id: [u8; 8] = body.get(1..9)?.try_into().ok()?;
        let n = u64::from_le_bytes(body.get(9..17)?.try_into().ok()?);
        let nonces: &[u8; 32] = body.get(17..49)?.try_into().ok()?;
        let Pending {
            n: pending_n,
            nonce_a,
            root,
        } = peer.resume_pending.as_ref()?;
        if n != *pending_n || nonces[..16] != *nonce_a || id != rid(root) {
            return None;
        }
        let key = Zeroizing::new(resume_key(root));
        if !tag_is_right(key.as_slice(), &[body, &names(from, &self.me)], their_tag) {
            return None;
        }
        let mut link = resumed_link(&self.me, from, root, n, nonces, true, now_ms)?;
        link.order = peer.next_order;
        peer.next_order += 1;
        // the peer made these keys before it answered: it has them
        link.send_ok = true;
        remember(peer, link.root);
        peer.resume_pending = None;
        peer.resume_tries = 0;
        let confirmation = confirm(&link);
        peer.add_link(link);
        self.index(from);
        Some(Opened {
            reply: vec![confirmation],
            ..Opened::default()
        })
    }

    /// The roots kept for resuming, as bytes. **Secret**: store them where secrets are stored (see the specification, section 6A).
    #[must_use]
    pub fn export_sessions(&self) -> Vec<u8> {
        let kept: Vec<_> = self
            .peers
            .iter()
            .filter(|(_, p)| !p.roots.is_empty())
            .map(|(name, p)| {
                (
                    name.as_str(),
                    binding(&self.me, &self.identity, name, p),
                    p.roots.as_slice(),
                )
            })
            .chain(
                self.pending_roots
                    .iter()
                    .map(|(name, saved)| (name.as_str(), saved.binding, saved.roots.as_slice())),
            )
            .collect();
        encode_sessions(kept.len(), kept)
    }

    /// [`export_sessions`](Self::export_sessions), only when it differs from the last time this was called. Save what it gives **before** sending the frame that the
    /// change came with (the reply to a resumption, or a confirmation): a root that is used and not kept cannot be resumed from.
    pub fn take_sessions_if_changed(&mut self) -> Option<Vec<u8>> {
        let mut now = self.export_sessions();
        let digest = Sha256::digest(&now).into();
        if self.last_sessions == Some(digest) {
            now.zeroize();
            return None;
        }
        self.last_sessions = Some(digest);
        Some(now)
    }

    /// Take back roots from [`export_sessions`](Self::export_sessions) (for a peer not trusted yet, when it is). Does nothing unless [`Settings::resume`](crate::Settings::resume) is on.
    /// This does not restore hello numbers: restore replay state as well, or use an atomic checkpoint with trusted freshness. A checksum does not prevent rollback.
    ///
    /// # Errors
    ///
    /// The bytes are not sessions of this version, or are damaged. Nothing is changed then.
    pub fn import_sessions(&mut self, bytes: &[u8]) -> Result<(), StateError> {
        let (body, sum, rest) = crate::state::split_export(bytes, MAGIC)?;
        if Sha256::digest(body)[..SUM] != *sum {
            return Err(StateError::Damaged);
        }
        let (count, mut rest) = split_sessions_header(rest)?;
        let mut parsed = BTreeMap::new();
        for _ in 0..u32::from_le_bytes(*count) {
            let (name, binding, n, mut r) = split_session_entry(rest)?;
            if usize::from(*n) > MAX_ROOTS || *n == 0 {
                return Err(StateError::Damaged);
            }
            let mut roots = Zeroizing::new(Vec::with_capacity(usize::from(*n)));
            for _ in 0..*n {
                let (root, r2) = split_session_root(r)?;
                roots.push(*root);
                r = r2;
            }
            let name = core::str::from_utf8(name)
                .map_err(|_| StateError::Damaged)?
                .to_string();
            if parsed
                .insert(
                    name,
                    SavedRoots {
                        binding: *binding,
                        roots,
                    },
                )
                .is_some()
            {
                return Err(StateError::Damaged);
            }
            rest = r;
        }
        if !rest.is_empty() {
            return Err(StateError::Damaged);
        }
        if !self.settings.resume {
            return Ok(());
        }
        // Persisted roots have no trustworthy age on a new monotonic clock.
        if self.lifetimes.resumption_ms != 0 {
            return Ok(());
        }
        for (name, saved) in parsed {
            if let Some(peer) = self.peers.get_mut(&name) {
                apply_binding(&self.me, &self.identity, &name, peer, &saved);
            } else {
                self.pending_roots.insert(name, saved);
            }
        }
        Ok(())
    }

    pub(crate) fn adopt_pending_roots(&mut self, name: &str) {
        if let (Some(saved), Some(peer)) =
            (self.pending_roots.remove(name), self.peers.get_mut(name))
        {
            apply_binding(&self.me, &self.identity, name, peer, &saved);
        }
    }
}

pub(crate) fn split_sessions_header(bytes: &[u8]) -> Result<(&[u8; 4], &[u8]), StateError> {
    bytes.split_first_chunk::<4>().ok_or(StateError::Damaged)
}

pub(crate) fn split_session_root(bytes: &[u8]) -> Result<(&[u8; 32], &[u8]), StateError> {
    bytes.split_first_chunk::<32>().ok_or(StateError::Damaged)
}

type SessionEntry<'a> = (&'a [u8], &'a [u8; 32], &'a u8, &'a [u8]);

pub(crate) fn split_session_entry(bytes: &[u8]) -> Result<SessionEntry<'_>, StateError> {
    let (name, rest) = crate::state::split_name(bytes)?;
    let (binding, rest) = rest.split_first_chunk::<32>().ok_or(StateError::Damaged)?;
    let (n, rest) = rest.split_first().ok_or(StateError::Damaged)?;
    Ok((name, binding, n, rest))
}

fn apply_binding(
    me: &str,
    identity: &super::Identity,
    name: &str,
    peer: &mut Peer,
    saved: &SavedRoots,
) {
    if bool::from(binding(me, identity, name, peer).ct_eq(&saved.binding)) {
        for root in saved.roots.iter().rev() {
            remember(peer, *root);
        }
    }
}
