//! [`Sealed`]: a transport whose frames go through a [`church_seal::Channel`].

use crate::transport::Transport;
use crate::wire::NodeId;
use church_seal::{Channel, Identity, PublicIdentity};
use std::sync::{Mutex, MutexGuard, PoisonError};
use tokio::time::Instant;

/// A [`Transport`] on which every node has its own identity, and frames between two nodes are encrypted and authenticated with keys only those two can know.
/// It wraps any transport: what the node sends is sealed for the node it goes to, and only frames sealed by a trusted node are handed to the node.
///
/// The work is done by [`church-seal`](church_seal), which says exactly what is and is not given. In short: keys agreed by X25519 **and** ML-KEM-768
/// together (post-quantum), a key per frame that is forgotten after use (forward secrecy), a node speaks only in its own name, and a frame is opened once
/// (no replays, also not against a node that has restarted). It costs three hellos (about 9 kB) per pair of nodes and 81 bytes per frame. The cryptography has
/// not been reviewed by a cryptographer.
///
/// A frame that goes out before the two nodes have keys is replaced by a hello, and a frame refused on arrival is dropped: the node sends again either way,
/// which is what its resend schedule is for.
pub struct Sealed<T> {
    inner: T,
    /// The channel is a plain state machine with no I/O. A lock, and not transactional memory: it draws random numbers, which a transaction that may
    /// run twice must not, and it is never held across an await.
    channel: Mutex<Channel>,
    started: Instant,
}

impl<T> std::fmt::Debug for Sealed<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sealed")
            .field("channel", &*self.channel())
            .finish_non_exhaustive()
    }
}

impl<T> Sealed<T> {
    /// `inner`, as node `me` with `identity`, trusting nobody yet: see [`trust`](Self::trust).
    #[must_use]
    pub fn new(inner: T, me: &NodeId, identity: Identity) -> Self {
        Self {
            inner,
            channel: Mutex::new(Channel::new(me.as_str(), identity)),
            started: Instant::now(),
        }
    }

    fn channel(&self) -> MutexGuard<'_, Channel> {
        // the channel changes its state only at the end of an operation: after a panic elsewhere it is still whole
        self.channel.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Talk to `node`, which must hold the secret half of `public`. Calling it again for a node makes the pair agree on new keys. Returns whether `public`
    /// is usable: a malformed one, or this node's own name, is refused.
    pub fn trust(&self, node: &NodeId, public: &PublicIdentity) -> bool {
        self.channel().trust(node.as_str(), public)
    }

    /// Stop talking to `node`: its frames are dropped from now on. Whether it was trusted.
    pub fn distrust(&self, node: &NodeId) -> bool {
        self.channel().distrust(node.as_str())
    }

    /// Frames dropped on arrival: from a node not trusted, not sealed with keys this node shares, altered, or a repeat.
    #[must_use]
    pub fn rejected(&self) -> u64 {
        self.channel().rejected()
    }

    /// Frames not sent: to a node not trusted, or while no key was agreed yet (a hello went instead; the node sends the frame again).
    #[must_use]
    pub fn not_sent(&self) -> u64 {
        self.channel().not_sent()
    }
}

impl<T: Transport> Transport for Sealed<T> {
    type Error = T::Error;

    async fn send(&self, to: &NodeId, frame: Vec<u8>) -> Result<(), T::Error> {
        let sealing = self.channel().seal(to.as_str(), &frame);
        for sealed in sealing.frames {
            self.inner.send(to, sealed).await?;
        }
        Ok(())
    }

    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, T::Error> {
        loop {
            let Some((from, bytes)) = self.inner.receive().await? else {
                return Ok(None);
            };
            let now_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
            let opened = self.channel().open(from.as_str(), &bytes, now_ms);
            for reply in opened.reply {
                // a lost hello is said again when the next frame cannot be opened
                let _ = self.inner.send(&from, reply).await;
            }
            if let Some(frame) = opened.message {
                return Ok(Some((from, frame)));
            }
        }
    }
}
