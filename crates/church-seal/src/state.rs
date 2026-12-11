//! What a channel must remember across a restart, and where to put it: the highest hello number taken from each peer (so a recording of a hello is refused even
//! the first time after a restart) and the channel's own hello numbering (so a device without a clock numbers above its earlier life).
//!
//! This is **not secret**: it holds peer names and numbers, never a key. Session keys are not stored at all: after a restart the peers make new ones.
//!
//! The channel itself does no I/O: [`Channel::take_state_if_changed`](crate::Channel::take_state_if_changed) hands you the bytes when they are different from the last
//! ones you took, you give them to a [`StateStore`], and after a restart [`Channel::import_state`](crate::Channel::import_state) takes them back.

use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt;
use sha2::{Digest, Sha256};

const MAGIC: &[u8; 4] = b"CSS1";
const SUM: usize = 8;

/// How far past the stored own hello number a restarted channel starts: it may have made hellos after the last time its state was taken.
pub(crate) const HELLO_HEADROOM: u64 = 1_000_000;

/// Why saved state could not be taken back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StateError {
    /// Not state of this version (or not state at all).
    Format,
    /// The checksum does not match: the bytes were cut short or damaged.
    Damaged,
}

impl fmt::Display for StateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Format => "channel state in another format",
            Self::Damaged => "channel state damaged",
        })
    }
}

#[cfg(feature = "std")]
impl std::error::Error for StateError {}

/// The decoded state.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct Saved {
    pub hello_n: u64,
    pub seen: Vec<(String, u64)>,
}

pub(crate) fn encode(hello_n: u64, seen: &[(&str, u64)]) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    out.extend_from_slice(&hello_n.to_le_bytes());
    out.extend_from_slice(&u32::try_from(seen.len()).unwrap_or(u32::MAX).to_le_bytes());
    for (name, n) in seen {
        let name = &name.as_bytes()[..name.len().min(usize::from(u16::MAX))];
        out.extend_from_slice(&u16::try_from(name.len()).unwrap_or(u16::MAX).to_le_bytes());
        out.extend_from_slice(name);
        out.extend_from_slice(&n.to_le_bytes());
    }
    let sum = Sha256::digest(&out);
    out.extend_from_slice(&sum[..SUM]);
    out
}

pub(crate) fn decode(bytes: &[u8]) -> Result<Saved, StateError> {
    let body_len = bytes.len().checked_sub(SUM).ok_or(StateError::Format)?;
    let (body, sum) = bytes.split_at(body_len);
    let rest = body.strip_prefix(MAGIC).ok_or(StateError::Format)?;
    if Sha256::digest(body)[..SUM] != *sum {
        return Err(StateError::Damaged);
    }
    let (n, rest) = rest.split_first_chunk::<8>().ok_or(StateError::Damaged)?;
    let (count, mut rest) = rest.split_first_chunk::<4>().ok_or(StateError::Damaged)?;
    let mut seen = Vec::new();
    for _ in 0..u32::from_le_bytes(*count) {
        let (len, r) = rest.split_first_chunk::<2>().ok_or(StateError::Damaged)?;
        let (name, r) = r
            .split_at_checked(usize::from(u16::from_le_bytes(*len)))
            .ok_or(StateError::Damaged)?;
        let (v, r) = r.split_first_chunk::<8>().ok_or(StateError::Damaged)?;
        seen.push((
            core::str::from_utf8(name)
                .map_err(|_| StateError::Damaged)?
                .to_string(),
            u64::from_le_bytes(*v),
        ));
        rest = r;
    }
    if !rest.is_empty() {
        return Err(StateError::Damaged);
    }
    Ok(Saved {
        hello_n: u64::from_le_bytes(*n),
        seen,
    })
}

/// Somewhere to keep a channel's state between runs. Synchronous and small: a file, a flash page, a key-value entry.
pub trait StateStore: Send + Sync {
    /// The state last saved, or `None` when there is none yet.
    ///
    /// # Errors
    ///
    /// The store could not be read; what it says.
    fn load(&self) -> Result<Option<Vec<u8>>, String>;

    /// Replace what is saved with `state`. When this returns `Ok` it must not be lost.
    ///
    /// # Errors
    ///
    /// The store could not be written; what it says.
    fn save(&self, state: &[u8]) -> Result<(), String>;
}

/// A [`StateStore`] in a file. A save writes a new file beside it and renames it over the old, so a crash leaves the old state or the new, never half.
#[cfg(feature = "std")]
#[derive(Debug, Clone)]
pub struct FileStateStore {
    path: std::path::PathBuf,
}

#[cfg(feature = "std")]
impl FileStateStore {
    /// A store in the file at `path` (made on the first save).
    pub fn new(path: impl Into<std::path::PathBuf>) -> Self {
        Self { path: path.into() }
    }
}

#[cfg(feature = "std")]
impl StateStore for FileStateStore {
    fn load(&self) -> Result<Option<Vec<u8>>, String> {
        match std::fs::read(&self.path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.to_string()),
        }
    }

    fn save(&self, state: &[u8]) -> Result<(), String> {
        use std::io::Write;
        let tmp = self.path.with_extension("saving");
        let mut file = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
        file.write_all(state).map_err(|e| e.to_string())?;
        file.sync_all().map_err(|e| e.to_string())?;
        drop(file);
        std::fs::rename(&tmp, &self.path).map_err(|e| e.to_string())
    }
}
