//! [`UdpTransport`]: frames as datagrams, and [`Segmented`]: a transport adapter that splits a frame to fit a datagram and puts it back together.
//!
//! **Who sent a datagram is only what it says.** A UDP source address is forged with one packet, and the node name in the datagram is as good as the sender
//! makes it. Put [`Authenticated`](crate::Authenticated) or `Sealed` (feature `secure`) on top, which is what makes the name mean something.

use crate::transport::Transport;
use crate::wire::NodeId;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError, RwLock};
use tokio::net::UdpSocket;

/// What a [`UdpTransport`] can fail with.
#[derive(Debug)]
pub enum UdpError {
    /// The socket failed.
    Io(io::Error),
    /// No address is known for the node: [`UdpTransport::add_peer`] it first.
    UnknownPeer(NodeId),
    /// The node's name is longer than 255 bytes and does not fit the datagram header.
    NameTooLong,
}

impl std::fmt::Display for UdpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "udp: {e}"),
            Self::UnknownPeer(n) => write!(f, "no address known for node {n}"),
            Self::NameTooLong => f.write_str("a node name longer than 255 bytes"),
        }
    }
}

impl std::error::Error for UdpError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::UnknownPeer(_) | Self::NameTooLong => None,
        }
    }
}

/// Frames over one UDP socket: a datagram is the sender's name (one length byte, then the name) and the frame. Peers are given by address
/// ([`add_peer`](Self::add_peer)); the address a datagram came from is never learned, so a forged source cannot redirect what is sent.
/// A frame larger than the path allows is lost or refused by the system: wrap it in [`Segmented`] (1 200 bytes fits nearly every path).
pub struct UdpTransport {
    me: NodeId,
    socket: UdpSocket,
    peers: RwLock<HashMap<NodeId, SocketAddr>>,
    /// The buffer datagrams are read into, kept between reads (64 kB zeroed once, not once per datagram).
    buffer: tokio::sync::Mutex<Vec<u8>>,
}

impl std::fmt::Debug for UdpTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UdpTransport")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl UdpTransport {
    /// Node `me` on the socket bound to `bind`.
    ///
    /// # Errors
    ///
    /// The socket could not be bound, or `me` is longer than 255 bytes.
    pub async fn bind(me: NodeId, bind: impl tokio::net::ToSocketAddrs) -> io::Result<Self> {
        if me.as_str().len() > 255 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                UdpError::NameTooLong,
            ));
        }
        Ok(Self {
            me,
            socket: UdpSocket::bind(bind).await?,
            peers: RwLock::new(HashMap::new()),
            buffer: tokio::sync::Mutex::new(vec![0u8; 65_536]),
        })
    }

    /// The address the socket is bound to (to give to the peers, when it was bound to port 0).
    ///
    /// # Errors
    ///
    /// The system could not say.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    /// Where node `node` is. Replaces an address given before.
    pub fn add_peer(&self, node: NodeId, addr: SocketAddr) {
        self.peers
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(node, addr);
    }
}

impl Transport for UdpTransport {
    type Error = UdpError;

    async fn send(&self, to: &NodeId, frame: Vec<u8>) -> Result<(), UdpError> {
        let addr = *self
            .peers
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(to)
            .ok_or_else(|| UdpError::UnknownPeer(to.clone()))?;
        let name = self.me.as_str().as_bytes();
        let mut datagram = Vec::with_capacity(1 + name.len() + frame.len());
        datagram.push(u8::try_from(name.len()).map_err(|_| UdpError::NameTooLong)?);
        datagram.extend_from_slice(name);
        datagram.extend_from_slice(&frame);
        self.socket
            .send_to(&datagram, addr)
            .await
            .map_err(UdpError::Io)?;
        Ok(())
    }

    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, UdpError> {
        let mut buf = self.buffer.lock().await;
        loop {
            let (n, _) = match self.socket.recv_from(&mut buf).await {
                Ok(read) => read,
                // Windows reports an earlier send to a port nobody listens on (an ICMP "unreachable") as an error of the next receive: it says nothing about the
                // datagrams still to come, and is not this socket failing
                Err(e) if e.kind() == io::ErrorKind::ConnectionReset => continue,
                Err(e) => return Err(UdpError::Io(e)),
            };
            let datagram = &buf[..n];
            // a datagram that is not ours in shape is noise: skipped, not an error
            let Some((&len, rest)) = datagram.split_first() else {
                continue;
            };
            let Some((name, frame)) = rest.split_at_checked(len as usize) else {
                continue;
            };
            let Ok(name) = std::str::from_utf8(name) else {
                continue;
            };
            return Ok(Some((NodeId::new(name), frame.to_vec())));
        }
    }
}

/// What [`Segmented`] can fail with.
#[derive(Debug)]
pub enum SegmentError<E> {
    /// The transport underneath failed.
    Inner(E),
    /// The frame needs more segments than the header can count, or than [`Segmented::max_frame`] allows.
    TooLarge,
}

impl<E: std::fmt::Display> std::fmt::Display for SegmentError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Inner(e) => e.fmt(f),
            Self::TooLarge => f.write_str("a frame too large to segment"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for SegmentError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Inner(error) => Some(error),
            Self::TooLarge => None,
        }
    }
}

/// Segment header: message number (8), index (2), count (2).
const HEADER: usize = 12;

struct Partial {
    count: usize,
    parts: Vec<Option<Vec<u8>>>,
    got: usize,
}

#[derive(Default)]
struct Pending {
    by_key: HashMap<(NodeId, u64), Partial>,
    /// Oldest first, to make room.
    order: VecDeque<(NodeId, u64)>,
}

/// Splits each frame into segments of at most `mtu` bytes (header included) and joins what arrives. Delivery stays the node's job: a frame missing a segment
/// is never delivered, is dropped when newer ones need the room (at most [`max_pending`](Self::max_pending) are kept), and is sent again by the node
/// with its resend schedule, as a lost frame is. A segment that contradicts the others of its frame is ignored.
///
/// **Without [`pacing`](Self::pacing)** the segments of a frame go out back to back. On a fast link a frame of hundreds of segments can overflow the receiver's socket buffer
/// (measured on loopback: 100 kB arrives, 300 kB is lost every time, resends included). Pace it, or keep frames small (tens of kB).
pub struct Segmented<T> {
    inner: T,
    mtu: usize,
    max_frame: usize,
    max_pending: usize,
    /// Segments sent back to back before a pause, and how long the pause is.
    pacing: Option<(usize, std::time::Duration)>,
    next: AtomicU64,
    pending: Mutex<Pending>,
}

impl<T> std::fmt::Debug for Segmented<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Segmented")
            .field("mtu", &self.mtu)
            .finish_non_exhaustive()
    }
}

impl<T: Transport> Segmented<T> {
    /// Segments of at most `mtu` bytes (at least 13, so each carries some of the frame). Frames up to 1 MiB, 64 half-joined frames kept.
    #[must_use]
    pub fn new(inner: T, mtu: usize) -> Self {
        let start = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(0));
        Self {
            inner,
            mtu: mtu.max(HEADER + 1),
            max_frame: 1 << 20,
            max_pending: 64,
            pacing: None,
            // a restart does not number from 0 again, where it could meet the leftovers of its earlier life
            next: AtomicU64::new(start),
            pending: Mutex::new(Pending::default()),
        }
    }

    /// The largest frame sent or joined (default 1 MiB): what a stranger can make this node hold for one frame.
    #[must_use]
    pub fn max_frame(mut self, bytes: usize) -> Self {
        self.max_frame = bytes;
        self
    }

    /// How many half-joined frames are kept (default 64), in all, from all senders.
    #[must_use]
    pub fn max_pending(mut self, n: usize) -> Self {
        self.max_pending = n.max(1);
        self
    }

    /// Send at most `burst` segments back to back and then wait `pause` before the next ones (default: no pacing). A frame of hundreds of segments goes out faster than
    /// the receiver's socket buffer is emptied and is lost whole, again and again: `pacing(32, Duration::from_millis(1))` lets a 300 kB frame through where
    /// unpaced it never arrives. The pause is on tokio's clock. A `burst` of 0 is 1.
    #[must_use]
    pub fn pacing(mut self, burst: usize, pause: std::time::Duration) -> Self {
        self.pacing = Some((burst.max(1), pause));
        self
    }

    /// The transport underneath.
    #[must_use]
    pub fn inner(&self) -> &T {
        &self.inner
    }

    fn chunk(&self) -> usize {
        self.mtu - HEADER
    }

    /// Take one segment; the whole frame when it was the last missing one.
    fn take(&self, from: &NodeId, segment: &[u8]) -> Option<Vec<u8>> {
        let (head, body) = segment.split_at_checked(HEADER)?;
        let id = u64::from_le_bytes(head[..8].try_into().ok()?);
        let index = usize::from(u16::from_le_bytes(head[8..10].try_into().ok()?));
        let count = usize::from(u16::from_le_bytes(head[10..12].try_into().ok()?));
        if count == 0 || index >= count || body.len() > self.chunk() {
            return None;
        }
        if count == 1 {
            // One segment is the whole frame, including an empty frame at a zero limit.
            return (body.len() <= self.max_frame).then(|| body.to_vec());
        }
        // A frame that would be larger than allowed is never started. The configured
        // MTU may be very large, so a stranger's segment count must not overflow.
        if (count - 1).saturating_mul(self.chunk()) >= self.max_frame {
            return None;
        }
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (from.clone(), id);
        if !pending.by_key.contains_key(&key) {
            while pending.by_key.len() >= self.max_pending {
                let oldest = pending.order.pop_front()?;
                pending.by_key.remove(&oldest);
            }
            pending.order.push_back(key.clone());
            pending.by_key.insert(
                key.clone(),
                Partial {
                    count,
                    parts: vec![None; count],
                    got: 0,
                },
            );
        }
        let partial = pending.by_key.get_mut(&key)?;
        if partial.count != count {
            return None;
        }
        if partial.parts[index].is_none() {
            partial.parts[index] = Some(body.to_vec());
            partial.got += 1;
        }
        if partial.got < partial.count {
            return None;
        }
        let done = pending.by_key.remove(&key)?;
        pending.order.retain(|k| k != &key);
        let whole: Vec<u8> = done.parts.into_iter().flatten().flatten().collect();
        (whole.len() <= self.max_frame).then_some(whole)
    }
}

impl<T: Transport> Transport for Segmented<T> {
    type Error = SegmentError<T::Error>;

    async fn send(&self, to: &NodeId, frame: Vec<u8>) -> Result<(), Self::Error> {
        let chunks: Vec<&[u8]> = if frame.is_empty() {
            vec![&[]]
        } else {
            frame.chunks(self.chunk()).collect()
        };
        let count = u16::try_from(chunks.len()).map_err(|_| SegmentError::TooLarge)?;
        if frame.len() > self.max_frame {
            return Err(SegmentError::TooLarge);
        }
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        for (index, chunk) in chunks.into_iter().enumerate() {
            if let Some((burst, pause)) = self.pacing
                && index > 0
                && index % burst == 0
            {
                tokio::time::sleep(pause).await;
            }
            let mut segment = Vec::with_capacity(HEADER + chunk.len());
            segment.extend_from_slice(&id.to_le_bytes());
            segment.extend_from_slice(&u16::try_from(index).unwrap_or(u16::MAX).to_le_bytes());
            segment.extend_from_slice(&count.to_le_bytes());
            segment.extend_from_slice(chunk);
            self.inner
                .send(to, segment)
                .await
                .map_err(SegmentError::Inner)?;
        }
        Ok(())
    }

    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, Self::Error> {
        loop {
            let Some((from, segment)) = self.inner.receive().await.map_err(SegmentError::Inner)?
            else {
                return Ok(None);
            };
            if let Some(frame) = self.take(&from, &segment) {
                return Ok(Some((from, frame)));
            }
        }
    }
}
