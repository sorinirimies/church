//! What travels between nodes: node names, the [`Codec`] that turns a message into bytes, and the [`Frame`] that carries those bytes with what delivery needs.

use std::sync::Arc;

/// The name of a node, unique in the network.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(Arc<str>);

impl NodeId {
    /// Maximum name length in UTF-8 bytes. The last four values of the u16 range
    /// are reserved because old snapshots may contain names truncated to those lengths.
    pub const MAX_BYTES: usize = 65_531;

    /// The node called `name`.
    ///
    /// # Panics
    /// Panics if the name exceeds [`Self::MAX_BYTES`]. For untrusted input use [`Self::try_new`].
    #[must_use]
    pub fn new(name: &str) -> Self {
        Self::try_new(name).expect("node name exceeds the 65531-byte limit")
    }

    /// Construct a name from untrusted input.
    ///
    /// # Errors
    /// The name exceeds the 65531-byte UTF-8 limit.
    pub fn try_new(name: &str) -> Result<Self, &'static str> {
        if name.len() > Self::MAX_BYTES {
            return Err("node name exceeds the 65531-byte limit");
        }
        Ok(Self(Arc::from(name)))
    }

    /// The name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// A node named by what it **is**: the first 16 bytes of a fingerprint (for example `PublicIdentity::fingerprint()` of `church-seal`), in lower-case base 32: 26 characters,
    /// the same every time, and no two identities share one in practice (128 bits). A name that cannot be chosen by someone else, so a node that trusts an identity knows
    /// the name it will speak under. The cost against a binary id of 16 bytes is 10 bytes in each UDP datagram (a name goes in the datagram's header as text) and nothing in
    /// a frame (a frame does not carry its sender): `NodeId` stays a string.
    #[must_use]
    pub fn from_fingerprint(fingerprint: &[u8]) -> Self {
        const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
        let bytes = &fingerprint[..fingerprint.len().min(16)];
        let mut out = String::with_capacity(26);
        let (mut buffer, mut bits) = (0u32, 0u32);
        for byte in bytes {
            buffer = (buffer << 8) | u32::from(*byte);
            bits += 8;
            while bits >= 5 {
                bits -= 5;
                out.push(char::from(ALPHABET[((buffer >> bits) & 31) as usize]));
            }
        }
        if bits > 0 {
            out.push(char::from(ALPHABET[((buffer << (5 - bits)) & 31) as usize]));
        }
        Self::new(&out)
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
pub(crate) const MAX_ACK_BATCH: usize = 32;
const ACK_BATCH_KIND: u8 = 2;

pub(crate) fn ack_parts(bytes: &[u8]) -> Option<(u64, u64)> {
    if bytes.len() != HEADER || bytes.get(..3)? != [MAGIC, VERSION, 1] {
        return None;
    }
    Some((
        u64::from_le_bytes(bytes[3..11].try_into().ok()?),
        u64::from_le_bytes(bytes[11..19].try_into().ok()?),
    ))
}

pub(crate) fn encode_ack_batch(session: u64, seqs: &[u64]) -> Vec<u8> {
    let mut bytes = Frame::ack(session, 0).encode();
    bytes[2] = ACK_BATCH_KIND;
    bytes.extend(seqs.iter().flat_map(|n| n.to_le_bytes()));
    bytes
}

pub(crate) fn decode_ack_batch(bytes: &[u8]) -> Option<(u64, impl Iterator<Item = u64> + '_)> {
    if bytes.get(..3)? != [MAGIC, VERSION, ACK_BATCH_KIND]
        || bytes.get(11..HEADER)?.iter().any(|&byte| byte != 0)
    {
        return None;
    }
    let (words, tail) = bytes.get(HEADER..)?.as_chunks::<8>();
    if !tail.is_empty() || !(2..=MAX_ACK_BATCH).contains(&words.len()) {
        return None;
    }
    Some((
        u64::from_le_bytes(bytes[3..11].try_into().ok()?),
        words.iter().copied().map(u64::from_le_bytes),
    ))
}

const LOW_OFFSET: usize = 1 + 1 + 1 + 8 + 8;
const HEADER: usize = LOW_OFFSET + 8 + 2;

impl Frame {
    /// Patch the low-water mark of bytes produced by `encode` without encoding the contents again.
    pub(crate) fn set_encoded_low(bytes: &mut [u8], low: u64) {
        bytes[LOW_OFFSET..LOW_OFFSET + 8].copy_from_slice(&low.to_le_bytes());
    }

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

/// A [`Codec`] with a **version** in front of what it writes, and the means to read what older versions wrote: for a message whose shape changes while nodes of two
/// versions are on the network (a rolling upgrade). The newest version is what is written; each old version has a function that turns its bytes into the **current**
/// message. A version nobody knows is a [`CodecError`] (not a guess).
///
/// ```
/// use church_actor::{Codec, FnCodec, Versioned};
///
/// // version 2 writes "name:age"; version 1 wrote only the name
/// let v2 = FnCodec::new(
///     |m: &(String, u8)| format!("{}:{}", m.0, m.1).into_bytes(),
///     |b: &[u8]| {
///         let s = String::from_utf8_lossy(b);
///         let (name, age) = s.split_once(':').ok_or_else(|| church_actor::CodecError("no age".into()))?;
///         Ok((name.to_string(), age.parse().map_err(|_| church_actor::CodecError("age".into()))?))
///     },
/// );
/// let codec = Versioned::new(2, v2).older(1, |b| Ok((String::from_utf8_lossy(b).into_owned(), 0)));
/// // what version 1 wrote is still read, with the age it did not have filled in
/// assert_eq!(codec.decode(&[1, b'a', b'n', b'n']).unwrap(), ("ann".to_string(), 0));
/// assert_eq!(codec.decode(&codec.encode(&("bob".to_string(), 7))).unwrap(), ("bob".to_string(), 7));
/// ```
pub struct Versioned<M> {
    current: u8,
    codec: Box<dyn Codec<M>>,
    older: Vec<(u8, Upgrade<M>)>,
}

/// Turns what an older version wrote into the current message.
type Upgrade<M> = Box<dyn Fn(&[u8]) -> Result<M, CodecError> + Send + Sync>;

impl<M> std::fmt::Debug for Versioned<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Versioned")
            .field("current", &self.current)
            .field(
                "older",
                &self.older.iter().map(|(v, _)| *v).collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

impl<M: 'static> Versioned<M> {
    /// `codec` is version `current`: what is written, and what is read when the version says so.
    #[must_use]
    pub fn new(current: u8, codec: impl Codec<M>) -> Self {
        Self {
            current,
            codec: Box::new(codec),
            older: Vec::new(),
        }
    }

    /// Also read what `version` wrote, with `upgrade` turning those bytes (without the version byte) into the current message.
    #[must_use]
    pub fn older(
        mut self,
        version: u8,
        upgrade: impl Fn(&[u8]) -> Result<M, CodecError> + Send + Sync + 'static,
    ) -> Self {
        self.older.retain(|(v, _)| *v != version);
        self.older.push((version, Box::new(upgrade)));
        self
    }
}

impl<M: Send + Sync + 'static> Codec<M> for Versioned<M> {
    fn encode(&self, message: &M) -> Vec<u8> {
        let mut out = vec![self.current];
        out.extend(self.codec.encode(message));
        out
    }

    fn decode(&self, bytes: &[u8]) -> Result<M, CodecError> {
        let (version, rest) = bytes
            .split_first()
            .ok_or_else(|| CodecError("no version byte".into()))?;
        if *version == self.current {
            return self.codec.decode(rest);
        }
        match self.older.iter().find(|(v, _)| v == version) {
            Some((_, upgrade)) => upgrade(rest),
            None => Err(CodecError(format!(
                "a message of version {version}, which this node does not read (it reads {})",
                self.current
            ))),
        }
    }
}
