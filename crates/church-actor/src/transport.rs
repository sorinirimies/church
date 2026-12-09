//! How frames get from one node to another: the [`Transport`] trait, and [`MemoryNetwork`], an in-process network that can drop, duplicate and partition, for tests and for several
//! nodes in one process. A real transport (MQTT, TCP, a message bus) is one `impl Transport`.

use crate::wire::{Frame, Kind, NodeId};
use church_stm::{TMap, TSet, atomically_blocking};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use tokio::sync::{Mutex as AsyncMutex, mpsc};

/// Moves opaque frames between named nodes. It need not be reliable or ordered: delivery guarantees are the node's job.
pub trait Transport: Send + Sync + 'static {
    /// What can go wrong (a broken connection).
    type Error: std::error::Error + Send + Sync + 'static;

    /// Hand `frame` to the network for node `to`. `Ok` means "accepted for sending", not "arrived".
    fn send(
        &self,
        to: &NodeId,
        frame: Vec<u8>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// The next frame addressed to this node and who sent it; `None` when the transport has shut down.
    fn receive(
        &self,
    ) -> impl Future<Output = Result<Option<(NodeId, Vec<u8>)>, Self::Error>> + Send;
}

/// A transport behind an `Arc` is a transport: keep a handle to it (to read its counters, or to change whom it trusts) after giving it to a node.
impl<T: Transport> Transport for Arc<T> {
    type Error = T::Error;

    fn send(
        &self,
        to: &NodeId,
        frame: Vec<u8>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        T::send(self, to, frame)
    }

    fn receive(
        &self,
    ) -> impl Future<Output = Result<Option<(NodeId, Vec<u8>)>, Self::Error>> + Send {
        T::receive(self)
    }
}

/// A [`MemoryTransport`] cannot fail; this is its error type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryError {}

impl std::fmt::Display for MemoryError {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {}
    }
}

impl std::error::Error for MemoryError {}

#[derive(Default)]
struct Faults {
    drop_next: AtomicU32,
    drop_acks: AtomicU32,
    duplicate_next: AtomicU32,
    sent: AtomicU32,
    delivered: AtomicU32,
}

struct NetInner {
    inboxes: TMap<NodeId, mpsc::UnboundedSender<(NodeId, Vec<u8>)>>,
    /// Pairs `(from, to)` that cannot reach each other.
    cut: TSet<(NodeId, NodeId)>,
    faults: Faults,
}

/// A network inside the process: every [`endpoint`](MemoryNetwork::endpoint) is a [`MemoryTransport`] that can reach the others. Cheap to clone.
#[derive(Clone)]
pub struct MemoryNetwork {
    inner: Arc<NetInner>,
}

impl std::fmt::Debug for MemoryNetwork {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryNetwork")
            .field("sent", &self.sent())
            .field("delivered", &self.delivered())
            .finish_non_exhaustive()
    }
}

impl Default for MemoryNetwork {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryNetwork {
    /// An empty network with no faults.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(NetInner {
                inboxes: TMap::new(),
                cut: TSet::new(),
                faults: Faults::default(),
            }),
        }
    }

    /// The transport of node `id`. Asking again for the same name replaces the earlier one (its receiver stops getting frames).
    #[must_use]
    pub fn endpoint(&self, id: &NodeId) -> MemoryTransport {
        let (tx, rx) = mpsc::unbounded_channel();
        atomically_blocking(|t| self.inner.inboxes.insert(t, id.clone(), tx.clone()));
        MemoryTransport {
            me: id.clone(),
            net: self.clone(),
            rx: AsyncMutex::new(rx),
        }
    }

    /// Put `frame` into node `to`'s inbox as if node `from` had sent it, without touching `from`'s own endpoint: what someone who can write to the network
    /// can do. Faults do not apply to it.
    pub fn inject(&self, from: &NodeId, to: &NodeId, frame: Vec<u8>) {
        if let Some(inbox) = atomically_blocking(|tx| self.inner.inboxes.get(tx, to)) {
            let _ = inbox.send((from.clone(), frame));
        }
    }

    /// Lose the next `n` frames sent (whatever they are).
    pub fn drop_next(&self, n: u32) {
        self.inner.faults.drop_next.store(n, Ordering::SeqCst);
    }

    /// Lose the next `n` acknowledgements (data frames pass): the sender must resend and the receiver must not deliver twice.
    pub fn drop_next_acks(&self, n: u32) {
        self.inner.faults.drop_acks.store(n, Ordering::SeqCst);
    }

    /// Deliver each of the next `n` frames twice.
    pub fn duplicate_next(&self, n: u32) {
        self.inner.faults.duplicate_next.store(n, Ordering::SeqCst);
    }

    /// Frames lost in both directions between `a` and `b` until [`heal`](Self::heal).
    pub fn partition(&self, a: &NodeId, b: &NodeId) {
        atomically_blocking(|tx| {
            self.inner.cut.insert(tx, (a.clone(), b.clone()))?;
            self.inner.cut.insert(tx, (b.clone(), a.clone()))?;
            Ok(())
        });
    }

    /// Undo every [`partition`](Self::partition).
    pub fn heal(&self) {
        atomically_blocking(|tx| self.inner.cut.clear(tx));
    }

    /// Frames handed to the network so far.
    #[must_use]
    pub fn sent(&self) -> u32 {
        self.inner.faults.sent.load(Ordering::SeqCst)
    }

    /// Frames that reached an inbox (a duplicated one counts twice).
    #[must_use]
    pub fn delivered(&self) -> u32 {
        self.inner.faults.delivered.load(Ordering::SeqCst)
    }

    /// Take one from a countdown; whether there was one.
    fn take(counter: &AtomicU32) -> bool {
        let mut n = counter.load(Ordering::SeqCst);
        while n > 0 {
            match counter.compare_exchange_weak(n, n - 1, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => return true,
                Err(now) => n = now,
            }
        }
        false
    }

    fn route(&self, from: &NodeId, to: &NodeId, frame: Vec<u8>) {
        let f = &self.inner.faults;
        f.sent.fetch_add(1, Ordering::SeqCst);
        if Self::take(&f.drop_next) {
            return;
        }
        if Frame::decode(&frame).is_ok_and(|fr| fr.kind == Kind::Ack) && Self::take(&f.drop_acks) {
            return;
        }
        let key = (from.clone(), to.clone());
        if atomically_blocking(|tx| self.inner.cut.contains(tx, &key)) {
            return;
        }
        let inbox = atomically_blocking(|tx| self.inner.inboxes.get(tx, to));
        let Some(inbox) = inbox else {
            return;
        };
        let copies = if Self::take(&f.duplicate_next) { 2 } else { 1 };
        for _ in 0..copies {
            if inbox.send((from.clone(), frame.clone())).is_ok() {
                f.delivered.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
}

/// One node's end of a [`MemoryNetwork`].
pub struct MemoryTransport {
    me: NodeId,
    net: MemoryNetwork,
    rx: AsyncMutex<mpsc::UnboundedReceiver<(NodeId, Vec<u8>)>>,
}

impl std::fmt::Debug for MemoryTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryTransport")
            .field("node", &self.me)
            .finish_non_exhaustive()
    }
}

impl Transport for MemoryTransport {
    type Error = MemoryError;

    async fn send(&self, to: &NodeId, frame: Vec<u8>) -> Result<(), MemoryError> {
        self.net.route(&self.me, to, frame);
        Ok(())
    }

    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, MemoryError> {
        Ok(self.rx.lock().await.recv().await)
    }
}
