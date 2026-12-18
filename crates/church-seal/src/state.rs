//! What a channel must remember across a restart, and where to put it: the highest hello number taken from each peer (so a recording of a hello is refused even
//! the first time after a restart) and the channel's own hello numbering (so a device without a clock numbers above its earlier life).
//! Peer names in exports are limited to 65,535 bytes, cut at a UTF-8 boundary. Longer names do not round-trip and may collide; keep names within the limit.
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
const CHECKPOINT: &[u8; 4] = b"CSC1";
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

/// The longest UTF-8 prefix that fits the format's two-byte name length.
pub(crate) fn bounded_name(name: &str) -> &[u8] {
    let mut end = name.len().min(usize::from(u16::MAX));
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    &name.as_bytes()[..end]
}

pub(crate) fn encode(hello_n: u64, seen: &[(&str, u64)]) -> Vec<u8> {
    encode_counted(hello_n, seen.len(), seen)
}

/// [`encode`] with the count it claims given. The header counts the entries it writes: at most `count` of them, and never more than the format's `u32`, so
/// the count and the entries always agree.
fn encode_counted(hello_n: u64, count: usize, seen: &[(&str, u64)]) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    out.extend_from_slice(&hello_n.to_le_bytes());
    let at = out.len();
    out.extend_from_slice(&[0; 4]);
    let mut written: u32 = 0;
    for (name, n) in seen.iter().take(count.min(u32::MAX as usize)) {
        written += 1;
        let name = bounded_name(name);
        out.extend_from_slice(&u16::try_from(name.len()).unwrap_or(u16::MAX).to_le_bytes());
        out.extend_from_slice(name);
        out.extend_from_slice(&n.to_le_bytes());
    }
    out[at..at + 4].copy_from_slice(&written.to_le_bytes());
    let sum = Sha256::digest(&out);
    out.extend_from_slice(&sum[..SUM]);
    out
}

type ExportParts<'a> = (&'a [u8], &'a [u8], &'a [u8]);

pub(crate) fn split_export<'a>(
    bytes: &'a [u8],
    magic: &[u8; 4],
) -> Result<ExportParts<'a>, StateError> {
    let body_len = bytes.len().checked_sub(SUM).ok_or(StateError::Format)?;
    let (body, sum) = bytes.split_at(body_len);
    let rest = body.strip_prefix(magic).ok_or(StateError::Format)?;
    Ok((body, sum, rest))
}

pub(crate) fn split_name(bytes: &[u8]) -> Result<(&[u8], &[u8]), StateError> {
    let (len, rest) = bytes.split_first_chunk::<2>().ok_or(StateError::Damaged)?;
    rest.split_at_checked(usize::from(u16::from_le_bytes(*len)))
        .ok_or(StateError::Damaged)
}

type ReplayHeader<'a> = (&'a [u8; 8], &'a [u8; 4], &'a [u8]);

pub(crate) fn split_replay_header(bytes: &[u8]) -> Result<ReplayHeader<'_>, StateError> {
    let (n, rest) = bytes.split_first_chunk::<8>().ok_or(StateError::Damaged)?;
    let (count, rest) = rest.split_first_chunk::<4>().ok_or(StateError::Damaged)?;
    Ok((n, count, rest))
}

type ReplayEntry<'a> = (&'a [u8], &'a [u8; 8], &'a [u8]);

pub(crate) fn split_replay_entry(bytes: &[u8]) -> Result<ReplayEntry<'_>, StateError> {
    let (name, rest) = split_name(bytes)?;
    let (value, rest) = rest.split_first_chunk::<8>().ok_or(StateError::Damaged)?;
    Ok((name, value, rest))
}

pub(crate) fn decode(bytes: &[u8]) -> Result<Saved, StateError> {
    let (body, sum, rest) = split_export(bytes, MAGIC)?;
    if Sha256::digest(body)[..SUM] != *sum {
        return Err(StateError::Damaged);
    }
    let (n, count, mut rest) = split_replay_header(rest)?;
    let mut seen = Vec::new();
    for _ in 0..u32::from_le_bytes(*count) {
        let (name, v, r) = split_replay_entry(rest)?;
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

pub(crate) fn split_checkpoint(bytes: &[u8]) -> Result<(&[u8], &[u8]), StateError> {
    let data = bytes.strip_prefix(CHECKPOINT).ok_or(StateError::Format)?;
    let (len, body) = data.split_first_chunk::<8>().ok_or(StateError::Damaged)?;
    let len = usize::try_from(u64::from_le_bytes(*len)).map_err(|_| StateError::Damaged)?;
    body.split_at_checked(len).ok_or(StateError::Damaged)
}

impl crate::Channel {
    /// Restore a checkpoint written by [`Self::persist_checkpoint`]. Restore only at startup, from a trusted store. A checksum is not rollback protection.
    ///
    /// # Errors
    /// An invalid checkpoint is rejected without changing the channel.
    pub fn restore_checkpoint(&mut self, bytes: &[u8]) -> Result<(), StateError> {
        let (state, sessions) = split_checkpoint(bytes)?;
        decode(state)?;
        self.import_sessions(sessions)?;
        self.import_state(state)
    }

    /// Commit replay counters and secret roots in a single replacement. No output that depends on this checkpoint should be released before it succeeds.
    /// Use one store per channel and serialize commits. The store must protect confidentiality, integrity and freshness as required by the deployment.
    ///
    /// # Errors
    /// The store could not confirm a save. The checkpoint remains dirty for the next call.
    pub fn persist_checkpoint(&mut self, store: &dyn StateStore) -> Result<(), String> {
        use zeroize::Zeroizing;
        let state = self.export_state();
        let sessions = Zeroizing::new(self.export_sessions());
        let mut bytes = Zeroizing::new(Vec::with_capacity(12 + state.len() + sessions.len()));
        bytes.extend_from_slice(CHECKPOINT);
        bytes.extend_from_slice(&(state.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&state);
        bytes.extend_from_slice(&sessions);
        let digest = Sha256::digest(bytes.as_slice()).into();
        if Some(digest) != self.last_checkpoint {
            store.save(&bytes)?;
            self.last_checkpoint = Some(digest);
        }
        Ok(())
    }

    /// Save replay counters. Unlike `take_state_if_changed`, a failed save remains dirty. Use one method and one store for this state.
    ///
    /// # Errors
    /// The store could not confirm a save.
    pub fn persist_state(&mut self, store: &dyn StateStore) -> Result<(), String> {
        let bytes = self.export_state();
        if bytes != self.last_state {
            store.save(&bytes)?;
            self.last_state = bytes;
        }
        Ok(())
    }

    /// Save secret roots. Unlike `take_sessions_if_changed`, a failed save remains dirty. Use one method and one store for this state.
    ///
    /// # Errors
    /// The store could not confirm a save.
    pub fn persist_sessions(&mut self, store: &dyn StateStore) -> Result<(), String> {
        let bytes = zeroize::Zeroizing::new(self.export_sessions());
        let digest = Sha256::digest(bytes.as_slice()).into();
        if Some(digest) != self.last_sessions {
            store.save(&bytes)?;
            self.last_sessions = Some(digest);
        }
        Ok(())
    }
}

/// A [`StateStore`] in a file, with atomic replacement and parent-directory sync on Unix.
/// Stores plaintext, without tamper or rollback protection. For secret roots use a protected store.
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
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let tmp = self.path.with_extension(alloc::format!(
            "saving-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp).map_err(|e| e.to_string())?;
        let saved = file.write_all(state).and_then(|()| file.sync_all());
        drop(file);
        if let Err(error) = saved.and_then(|()| std::fs::rename(&tmp, &self.path)) {
            let _ = std::fs::remove_file(&tmp);
            return Err(error.to_string());
        }
        #[cfg(unix)]
        {
            let parent = self
                .path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| std::path::Path::new("."));
            std::fs::File::open(parent)
                .and_then(|dir| dir.sync_all())
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::format;

    #[test]
    fn long_names_are_cut_at_a_character_boundary_through_the_count_seam() {
        let prefix = "a".repeat(usize::from(u16::MAX) - 1);
        let name = format!("{prefix}é-tail");
        let exact = format!("{}é", "b".repeat(usize::from(u16::MAX) - 2));
        let seen = [(name.as_str(), 17), (exact.as_str(), 23)];
        let bytes = encode_counted(7, usize::MAX, &seen);
        let back = decode(&bytes).expect("UTF-8 names and count match");
        assert_eq!(back.seen, [(prefix, 17), (exact, 23)]);
    }

    /// The header counts the entries it writes, whatever count the caller claims. A count past `u32::MAX` (a state of 4 billion peers) is tested with
    /// two entries, since that many would take far too much memory.
    #[test]
    fn the_header_counts_the_entries_it_writes() {
        let seen = [("a", 1), ("bb", 2)];
        // magic (4) and hello number (8), then the count
        let count_at = |bytes: &[u8]| u32::from_le_bytes(bytes[12..16].try_into().expect("header"));
        assert_eq!(count_at(&encode_counted(7, 1, &seen)), 1);
        assert_eq!(count_at(&encode_counted(7, usize::MAX, &seen)), 2);
        let past_u32 = (u32::MAX as usize).saturating_add(1);
        let whole = encode_counted(7, past_u32, &seen);
        assert_eq!(count_at(&whole), 2);
        let back = decode(&whole).expect("what was written reads back");
        assert_eq!(back.hello_n, 7);
        assert_eq!(back.seen, [("a".to_string(), 1), ("bb".to_string(), 2)]);
        let empty = encode_counted(7, past_u32, &[]);
        assert_eq!(count_at(&empty), 0);
        assert_eq!(empty.len(), 12 + 4 + SUM);
    }
}
