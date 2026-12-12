//! [`Sealed`]: a transport whose frames go through a [`church_seal::Channel`].

use crate::transport::Transport;
use crate::wire::NodeId;
use church_seal::{Channel, Identity, PublicIdentity, StateStore};
use std::sync::Arc;

use std::sync::{Mutex, MutexGuard, PoisonError};
use tokio::time::Instant;

/// A [`Transport`] on which every node has its own identity, and frames between two nodes are encrypted and authenticated with keys only those two can know.
/// It wraps any transport: what the node sends is sealed for the node it goes to, and only frames sealed by a trusted node are handed to the node.
///
/// The work is done by [`church-seal`](church_seal), which says exactly what is and is not given. In short: keys agreed by X25519 **and** ML-KEM-768
/// together (post-quantum), a key per frame that is forgotten after use (forward secrecy), a node speaks only in its own name, and a frame is opened once
/// (no replays, also not against a node that has restarted). It costs a handshake (about 9 kB) per pair of nodes and 49 bytes per frame. The cryptography has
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
    /// Where the channel's state (hello numbers) is kept across restarts, when it is.
    store: Option<Arc<dyn StateStore>>,
    /// Where the secret roots of resumable sessions are kept, when they are (see [`with_session_store`](Self::with_session_store)).
    session_store: Option<Arc<dyn StateStore>>,
    /// Atomic combined checkpoint. Mutually exclusive with split legacy stores.
    checkpoint: Option<Arc<dyn StateStore>>,
    /// Saves of the state that failed.
    store_errors: std::sync::atomic::AtomicU64,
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
        Self::with_channel(inner, Channel::new(me.as_str(), identity))
    }

    /// `inner`, with a channel set up as you need it: [`church_seal::Settings`] (on UDP, turn `answer_unknown_keys` off), your own random numbers, and
    /// peers trusted with a pre-shared key ([`Channel::trust_with_psk`]). Its name must be the node's.
    #[must_use]
    pub fn with_channel(inner: T, channel: Channel) -> Self {
        Self {
            inner,
            channel: Mutex::new(channel),
            started: Instant::now(),
            store: None,
            session_store: None,
            checkpoint: None,
            store_errors: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Keep the channel's state (the highest hello number taken from each peer, and the channel's own hello numbering) in `store`: what is saved there is taken back now
    /// (so a recorded hello is refused even the first time after a restart, and a device with no clock numbers above its earlier life), and every change is saved
    /// as it happens. Call it **before** trusting the peers or after: both orders work. A store that cannot be read or holds damaged state is ignored (the node starts
    /// as if it had none) and counted in [`state_errors`](Self::state_errors); one that cannot be written is counted too, and the node goes on.
    /// This legacy setter is ignored once a checkpoint store is configured.
    #[must_use]
    pub fn with_store(mut self, store: Arc<dyn StateStore>) -> Self {
        if self.checkpoint.is_some() {
            return self;
        }
        match store.load() {
            Ok(Some(bytes)) => {
                if self.channel().import_state(&bytes).is_err() {
                    self.store_errors
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
            Ok(None) => {}
            Err(_) => {
                self.store_errors
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        self.store = Some(store);
        self.save_state(&mut self.channel());
        self
    }

    /// Keep the **secret roots** of resumable sessions ([`church_seal::Settings::resume`]) in `store`, so that after a restart a pair makes new keys with two small
    /// frames instead of the 9 kB handshake. What is saved is a key: whoever reads it can resume as this node, so give a store that is as safe as the identity's
    /// (protected at rest). This legacy split-store path is best effort and does not promise atomic crash recovery. Use [`Self::with_checkpoint_store`] when
    /// a frame must not escape before its replay state and roots are committed together. Split-store setters are ignored once a checkpoint store is configured.
    #[must_use]
    pub fn with_session_store(mut self, store: Arc<dyn StateStore>) -> Self {
        if self.checkpoint.is_some() {
            return self;
        }
        match store.load() {
            Ok(Some(bytes)) => {
                if self.channel().import_sessions(&bytes).is_err() {
                    self.store_errors
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
            Ok(None) => {}
            Err(_) => {
                self.store_errors
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        self.session_store = Some(store);
        self.save_state(&mut self.channel());
        self
    }

    /// Use a single protected, durable store for replay counters and resumption roots. Configure on a fresh transport before attaching any legacy stores.
    /// If a write fails during traffic, dependent output is withheld and [`Self::state_errors`] counts the failure. Retry by sending a new frame through the channel.
    /// Store callbacks must not reenter this transport. Keep authorization policy independent of the checkpoint and check [`Self::checkpoint_now`] after revocation.
    ///
    /// # Errors
    /// A legacy store is already attached, or the checkpoint cannot be loaded, validated, or committed.
    pub fn with_checkpoint_store(mut self, store: Arc<dyn StateStore>) -> Result<Self, String> {
        if self.store.is_some() || self.session_store.is_some() || self.checkpoint.is_some() {
            return Err("a channel store is already configured".into());
        }
        if let Some(bytes) = store.load()? {
            self.channel()
                .restore_checkpoint(&bytes)
                .map_err(|e| e.to_string())?;
        }
        self.channel().persist_checkpoint(&*store)?;
        self.checkpoint = Some(store);
        Ok(self)
    }

    /// Try to commit a pending checkpoint immediately, for example after revoking a peer. Returns `Ok(())` when no strict checkpoint is configured.
    ///
    /// # Errors
    /// The checkpoint store could not confirm a save.
    pub fn checkpoint_now(&self) -> Result<(), String> {
        self.checkpoint
            .as_ref()
            .map_or(Ok(()), |store| self.channel().persist_checkpoint(&**store))
    }

    /// Times the state could not be read, taken back or saved.
    #[must_use]
    pub fn state_errors(&self) -> u64 {
        self.store_errors.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn save_state(&self, channel: &mut Channel) -> bool {
        let count_error = || {
            self.store_errors
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        };
        if let Some(store) = &self.checkpoint {
            if channel.persist_checkpoint(&**store).is_err() {
                count_error();
                return false;
            }
        } else {
            if let Some(store) = &self.store
                && channel.persist_state(&**store).is_err()
            {
                count_error();
            }
            if let Some(store) = &self.session_store
                && channel.persist_sessions(&**store).is_err()
            {
                count_error();
            }
        }
        true
    }

    // Serialize mutation and persistence, but never hold the lock across transport I/O.
    fn committed<R>(&self, op: impl FnOnce(&mut Channel) -> R) -> Option<R> {
        let mut channel = self.channel();
        let output = op(&mut channel);
        self.save_state(&mut channel).then_some(output)
    }

    /// [`trust`](Self::trust), with a key the two nodes share by other means: see [`Channel::trust_with_psk`].
    pub fn trust_with_psk(&self, node: &NodeId, public: &PublicIdentity, psk: [u8; 32]) -> bool {
        self.committed(|ch| ch.trust_with_psk(node.as_str(), public, psk))
            .unwrap_or(false)
    }

    /// Start making new keys with `node` (the keys in use go on working until the new ones are proven). For a timer: see [`Channel::key_age_ms`].
    pub async fn rekey(&self, node: &NodeId) -> Result<(), T::Error>
    where
        T: Transport,
    {
        let hellos = self
            .committed(|ch| ch.rekey(node.as_str()))
            .unwrap_or_default();
        for hello in hellos {
            self.inner.send(node, hello).await?;
        }
        Ok(())
    }

    /// The highest hello number taken from `node`: store it and give it back after a restart ([`remember_hellos_from`](Self::remember_hellos_from)),
    /// so that not even the first replay of a recorded hello is answered. See [`Channel::hellos_seen_from`].
    #[must_use]
    pub fn hellos_seen_from(&self, node: &NodeId) -> Option<u64> {
        self.channel().hellos_seen_from(node.as_str())
    }

    /// Refuse hellos from `node` numbered `n` or lower. Call it after [`trust`](Self::trust).
    pub fn remember_hellos_from(&self, node: &NodeId, n: u64) -> bool {
        self.committed(|ch| ch.remember_hellos_from(node.as_str(), n))
            .unwrap_or(false)
    }

    /// Drop every key shared with `node` now (see [`Channel::expire`]): what a restart that kept only the identity looks like from outside. Whether `node` is trusted.
    pub fn expire_keys(&self, node: &NodeId) -> bool {
        self.committed(|ch| ch.expire(node.as_str()))
            .unwrap_or(false)
    }

    /// How long ago the keys in use with `node` were made; `None` when there are none.
    #[must_use]
    pub fn key_age(&self, node: &NodeId) -> Option<std::time::Duration> {
        self.channel()
            .key_age_ms(node.as_str(), self.now_ms())
            .map(std::time::Duration::from_millis)
    }

    /// Milliseconds since this transport was made: the clock the channel is given (monotonic, as it asks).
    fn now_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn channel(&self) -> MutexGuard<'_, Channel> {
        // the channel changes its state only at the end of an operation: after a panic elsewhere it is still whole
        self.channel.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Talk to `node`, which must hold the secret half of `public`. Calling it again for a node makes the pair agree on new keys. Returns whether `public`
    /// is usable: a malformed one, or this node's own name, is refused.
    pub fn trust(&self, node: &NodeId, public: &PublicIdentity) -> bool {
        self.trust_with_psk(node, public, [0; 32])
    }

    /// Stop talking to `node`: its frames are dropped from now on. Whether it was trusted.
    pub fn distrust(&self, node: &NodeId) -> bool {
        self.committed(|ch| ch.distrust(node.as_str()))
            .unwrap_or(false)
    }

    /// Frames dropped on arrival: from a node not trusted, not sealed with keys this node shares, altered, or a repeat.
    #[must_use]
    pub fn rejected(&self) -> u64 {
        self.channel().rejected()
    }

    /// Hellos refused for want of budget ([`church_seal::Settings::max_hellos_per_window`]); see [`Channel::hellos_shed`].
    #[must_use]
    pub fn hellos_shed(&self) -> u64 {
        self.channel().hellos_shed()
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
        let now_ms = self.now_ms();
        let Some((sealing, rekey)) = self.committed(|channel| {
            let sealing = channel.seal_at(to.as_str(), &frame, now_ms);
            // a peer that has said nothing for as long as [`church_seal::Settings::silent_rekey_ms`] may have dropped the keys: new keys are the way back, and
            // this is where a resend (the only thing that keeps sending into silence) passes
            let rekey = if channel.wants_rekey(to.as_str(), now_ms) {
                channel.rekey_at(to.as_str(), now_ms)
            } else {
                Vec::new()
            };
            (sealing, rekey)
        }) else {
            return Ok(());
        };
        for hello in rekey {
            self.inner.send(to, hello).await?;
        }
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
            let now_ms = self.now_ms();
            let Some(opened) = self.committed(|ch| ch.open(from.as_str(), &bytes, now_ms)) else {
                continue;
            };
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
