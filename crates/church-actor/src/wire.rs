//! What travels between nodes: node names, the [`Codec`] that turns a message into bytes, and the [`Frame`] that carries those bytes with what delivery needs.

use std::sync::Arc;

/// The name of a node, unique in the network.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(Arc<str>);

impl NodeId {
    /// The node called `name`.
    #[must_use]
    pub fn new(name: &str) -> Self {
        Self(Arc::from(name))
    }

    /// The name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for NodeId {
    fn from(name: &str) -> Self {
        Self::new(name)
    }
}

impl std::fmt::Display for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::fmt::Debug for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NodeId({:?})", &*self.0)
    }
}

/// A message that could not be turned into a value (bad bytes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodecError(pub String);

impl std::fmt::Display for CodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "could not decode the message: {}", self.0)
    }
}

impl std::error::Error for CodecError {}

/// Turns a message into bytes and back. Implement it with protobuf, JSON or anything else; [`FnCodec`] wraps two closures.
pub trait Codec<M>: Send + Sync + 'static {
    /// The bytes of `message`.
    fn encode(&self, message: &M) -> Vec<u8>;

    /// The message in `bytes`.
    ///
    /// # Errors
    ///
    /// A [`CodecError`] when the bytes are not a message of this type.
    fn decode(&self, bytes: &[u8]) -> Result<M, CodecError>;
}

/// A [`Codec`] made of an encode function and a decode function.
#[derive(Clone, Copy)]
pub struct FnCodec<E, D> {
    encode: E,
    decode: D,
}

impl<E, D> std::fmt::Debug for FnCodec<E, D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FnCodec").finish_non_exhaustive()
    }
}

impl<E, D> FnCodec<E, D> {
    /// A codec from `encode` and `decode`.
    #[must_use]
    pub fn new(encode: E, decode: D) -> Self {
        Self { encode, decode }
    }
}

impl<M, E, D> Codec<M> for FnCodec<E, D>
where
    E: Fn(&M) -> Vec<u8> + Send + Sync + 'static,
    D: Fn(&[u8]) -> Result<M, CodecError> + Send + Sync + 'static,
{
    fn encode(&self, message: &M) -> Vec<u8> {
        (self.encode)(message)
    }

    fn decode(&self, bytes: &[u8]) -> Result<M, CodecError> {
        (self.decode)(bytes)
    }
}

/// What a frame is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// A message for an actor.
    Data,
    /// The receiver has the message numbered `seq` of this `session`.
    Ack,
}

/// One unit on the wire. `session` is chosen by the sender when its node starts, so a node that restarts and counts from 1 again is not mistaken for a repeat of its old messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    /// Data or ack.
    pub kind: Kind,
    /// The sender's session (for an ack: the session of the message acknowledged).
    pub session: u64,
    /// The number of the message among those of this session sent to this node.
    pub seq: u64,
    /// In a data frame: the lowest number the sender is still trying to deliver to this node. Every lower number is finished (acknowledged, or given up on) and
    /// will not be sent again, so the receiver need not remember it. 0 in an ack.
    pub low: u64,
    /// The name an actor is exposed under (empty in an ack).
    pub actor: String,
    /// The encoded message (empty in an ack).
    pub payload: Vec<u8>,
}

/// Why bytes are not a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameError {
    /// Shorter than its own header says.
    Truncated,
    /// Not a frame of this version (a stray message on a shared topic, a newer protocol).
    BadHeader,
    /// The actor name is not text.
    BadName,
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Truncated => "the frame is cut short",
            Self::BadHeader => "not a church-actor frame of this version",
            Self::BadName => "the actor name is not valid text",
        })
    }
}

impl std::error::Error for FrameError {}

const MAGIC: u8 = 0xC4;
const VERSION: u8 = 2;
/// magic, version, kind, session, seq, low, name length
const HEADER: usize = 1 + 1 + 1 + 8 + 8 + 8 + 2;

impl Frame {
    /// A data frame (with nothing said about lower numbers: see [`with_low`](Self::with_low)).
    #[must_use]
    pub fn data(session: u64, seq: u64, actor: &str, payload: Vec<u8>) -> Self {
        Self {
            kind: Kind::Data,
            session,
            seq,
            low: 0,
            actor: actor.to_string(),
            payload,
        }
    }

    /// The ack of message `seq` of `session`.
    #[must_use]
    pub fn ack(session: u64, seq: u64) -> Self {
        Self {
            kind: Kind::Ack,
            session,
            seq,
            low: 0,
            actor: String::new(),
            payload: Vec::new(),
        }
    }

    /// The same frame saying that every number below `low` is finished.
    #[must_use]
    pub fn with_low(mut self, low: u64) -> Self {
        self.low = low;
        self
    }

    /// The bytes: `0xC4`, version, kind, session, seq and low (little endian), name length (u16), name, payload. A name longer than 65 535 bytes is cut.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let name = self.actor.as_bytes();
        let name = &name[..name.len().min(usize::from(u16::MAX))];
        let mut out = Vec::with_capacity(HEADER + name.len() + self.payload.len());
        out.push(MAGIC);
        out.push(VERSION);
        out.push(match self.kind {
            Kind::Data => 0,
            Kind::Ack => 1,
        });
        out.extend_from_slice(&self.session.to_le_bytes());
        out.extend_from_slice(&self.seq.to_le_bytes());
        out.extend_from_slice(&self.low.to_le_bytes());
        out.extend_from_slice(&u16::try_from(name.len()).unwrap_or(u16::MAX).to_le_bytes());
        out.extend_from_slice(name);
        out.extend_from_slice(&self.payload);
        out
    }

    /// Read a frame.
    ///
    /// # Errors
    ///
    /// A [`FrameError`] for anything that is not exactly a frame. Never panics, whatever the bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, FrameError> {
        let head = bytes.get(..HEADER).ok_or(FrameError::Truncated)?;
        if head[0] != MAGIC || head[1] != VERSION {
            return Err(FrameError::BadHeader);
        }
        let kind = match head[2] {
            0 => Kind::Data,
            1 => Kind::Ack,
            _ => return Err(FrameError::BadHeader),
        };
        let word =
            |from: usize| u64::from_le_bytes(head[from..from + 8].try_into().unwrap_or([0; 8]));
        let name_len = usize::from(u16::from_le_bytes([head[27], head[28]]));
        let rest = &bytes[HEADER..];
        let name = rest.get(..name_len).ok_or(FrameError::Truncated)?;
        let actor = std::str::from_utf8(name).map_err(|_| FrameError::BadName)?;
        Ok(Self {
            kind,
            session: word(3),
            seq: word(11),
            low: word(19),
            actor: actor.to_string(),
            payload: rest[name_len..].to_vec(),
        })
    }
}
