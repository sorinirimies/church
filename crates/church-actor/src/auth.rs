//! [`Authenticated`]: a transport whose frames carry a tag only a holder of the shared key can make.
//!
//! Without it, the name a frame claims to come from proves nothing: anyone who can reach the transport (publish to the broker) can send a node messages in another
//! node's name, acknowledge messages that never arrived, or announce a far-future session so the real node is ignored. With it, a frame is read only if its tag
//! (HMAC-SHA256 over the sender's name, the receiver's name and the frame) is right for the key; everything else is dropped and counted.
//!
//! **What it gives:** frames come from a holder of the key, were meant for this node from that name, and were not altered. **What it does not:** secrecy (the frame
//! is not encrypted: use TLS on the transport for that), telling holders of the key apart (it is one key for the fleet: any holder can speak in any name), or
//! protection against replaying an old frame to a receiver that has restarted and forgotten it (a running receiver ignores repeats and earlier sessions).

use crate::transport::Transport;
use crate::wire::NodeId;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::sync::atomic::{AtomicU64, Ordering};

const TAG: usize = 32;

/// A [`Transport`] that signs what it sends and drops what is not signed with the same key.
pub struct Authenticated<T> {
    inner: T,
    me: NodeId,
    /// Keyed once; cloned per frame.
    mac: Hmac<Sha256>,
    rejected: AtomicU64,
}

/// Never shows the key.
impl<T> std::fmt::Debug for Authenticated<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Authenticated")
            .field("node", &self.me)
            .field("rejected", &self.rejected())
            .finish_non_exhaustive()
    }
}

impl<T> Authenticated<T> {
    /// `inner`, as node `me`, under `key`: use at least 32 random bytes, the same on every node, and keep it out of the repository.
    #[must_use]
    pub fn new(inner: T, me: &NodeId, key: &[u8]) -> Self {
        Self {
            inner,
            me: me.clone(),
            // HMAC takes a key of any length
            mac: <Hmac<Sha256> as KeyInit>::new_from_slice(key)
                .expect("HMAC accepts any key length"),
            rejected: AtomicU64::new(0),
        }
    }

    /// Frames dropped because their tag was missing or wrong.
    #[must_use]
    pub fn rejected(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }

    /// The keyed hash over who sends, who receives and what. The names are length-prefixed, so no two different triples hash the same bytes.
    fn mac(&self, from: &NodeId, to: &NodeId, frame: &[u8]) -> Hmac<Sha256> {
        let mut mac = self.mac.clone();
        for name in [from.as_str(), to.as_str()] {
            mac.update(&(name.len() as u64).to_le_bytes());
            mac.update(name.as_bytes());
        }
        mac.update(frame);
        mac
    }
}

impl<T: Transport> Transport for Authenticated<T> {
    type Error = T::Error;

    async fn send(&self, to: &NodeId, frame: Vec<u8>) -> Result<(), T::Error> {
        let tag = self.mac(&self.me, to, &frame).finalize().into_bytes();
        let mut signed = Vec::with_capacity(TAG + frame.len());
        signed.extend_from_slice(&tag);
        signed.extend_from_slice(&frame);
        self.inner.send(to, signed).await
    }

    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, T::Error> {
        loop {
            let Some((from, signed)) = self.inner.receive().await? else {
                return Ok(None);
            };
            if let Some((tag, frame)) = signed.split_first_chunk::<TAG>()
                // compared in constant time
                && self.mac(&from, &self.me, frame).verify_slice(tag).is_ok()
            {
                return Ok(Some((from, frame.to_vec())));
            }
            self.rejected.fetch_add(1, Ordering::Relaxed);
        }
    }
}
