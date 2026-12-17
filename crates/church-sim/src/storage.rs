//! The store a scenario owns: an in-memory journal whose writes can fail, tear or lose their bytes on a failed sync, as a file's can.

/// Bytes of a record's frame besides its payload: a length and a checksum, each a little-endian `u32`.
pub(crate) const FRAME_OVERHEAD: usize = 8;

/// An in-memory journal. Each record is framed as its length, its payload and a checksum of the payload. Appended bytes wait in `pending` until a
/// sync moves them to `durable`, as a file's writes wait in the page cache until `fsync`.
///
/// A failed sync discards `pending`: Linux drops the dirty pages after a failed `fsync`, so a retry cannot bring them back. The caller must append
/// again.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Journal {
    durable: Vec<u8>,
    pending: Vec<u8>,
    failures: Vec<StorageFailure>,
}

impl Journal {
    /// The bytes a sync has made durable: what a reopened file would hold.
    #[must_use]
    pub fn durable(&self) -> &[u8] {
        &self.durable
    }

    /// The bytes written since the last sync that a failed sync would lose.
    #[must_use]
    pub fn pending(&self) -> &[u8] {
        &self.pending
    }

    /// Every write and sync that failed, in order.
    #[must_use]
    pub fn failures(&self) -> &[StorageFailure] {
        &self.failures
    }

    /// Read the durable records from the start. Reading stops at the first frame that is incomplete or whose checksum is wrong; `damaged_tail`
    /// says that it did, and the records after that frame are not read.
    #[must_use]
    pub fn recover(&self) -> Recovered {
        let mut records = Vec::new();
        let mut rest = self.durable.as_slice();
        while !rest.is_empty() {
            let Some((record, used)) = unframe(rest) else {
                return Recovered {
                    records,
                    damaged_tail: true,
                };
            };
            records.push(record.to_vec());
            rest = &rest[used..];
        }
        Recovered {
            records,
            damaged_tail: false,
        }
    }

    /// Write a whole record into `pending`. `kept` is how many bytes of its frame reach the file before a failure: `None` for a write that succeeds,
    /// `Some(0)` for one that fails before any byte, and fewer than the frame's length for a torn one.
    pub(crate) fn write(&mut self, step: usize, record: &[u8], kept: Option<usize>) {
        let frame = frame(record);
        match kept {
            None => self.pending.extend_from_slice(&frame),
            Some(kept) => {
                self.pending
                    .extend_from_slice(&frame[..kept.min(frame.len())]);
                self.failures.push(StorageFailure {
                    step,
                    error: StorageError::Write,
                });
            }
        }
    }

    /// Move every pending byte to the durable bytes.
    pub(crate) fn sync(&mut self) {
        self.durable.append(&mut self.pending);
    }

    /// A sync that fails: the pending bytes are lost.
    pub(crate) fn fail_sync(&mut self, step: usize) {
        self.pending.clear();
        self.failures.push(StorageFailure {
            step,
            error: StorageError::Sync,
        });
    }
}

/// The records a journal's durable bytes hold, from the start, and whether reading stopped at a damaged frame.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Recovered {
    /// The payloads of the records read, in order.
    pub records: Vec<Vec<u8>>,
    /// Reading stopped at a frame that is incomplete or fails its checksum.
    pub damaged_tail: bool,
}

/// A write or sync that failed, and the scenario step that made it fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct StorageFailure {
    /// The step of the scenario.
    pub step: usize,
    /// What failed.
    pub error: StorageError,
}

/// What failed in the journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StorageError {
    /// A write returned an error. Some of its bytes may have reached the file.
    Write,
    /// A sync returned an error. The bytes not yet durable are lost.
    Sync,
}

impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Write => write!(f, "a write failed"),
            Self::Sync => write!(f, "a sync failed and the bytes not yet durable are lost"),
        }
    }
}

/// The frame of one record: its length, its payload and the checksum of the payload.
fn frame(record: &[u8]) -> Vec<u8> {
    let len = u32::try_from(record.len()).expect("records are bounded by Scenario::MAX_RECORD");
    let mut out = Vec::with_capacity(record.len() + FRAME_OVERHEAD);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(record);
    out.extend_from_slice(&checksum(record).to_le_bytes());
    out
}

/// The first record of `bytes` and how many bytes its frame takes, or `None` if the frame is incomplete or its checksum is wrong.
fn unframe(bytes: &[u8]) -> Option<(&[u8], usize)> {
    let (head, rest) = bytes.split_first_chunk::<4>()?;
    let len = usize::try_from(u32::from_le_bytes(*head)).ok()?;
    let (payload, rest) = (rest.get(..len)?, rest.get(len..)?);
    let (sum, _) = rest.split_first_chunk::<4>()?;
    (u32::from_le_bytes(*sum) == checksum(payload)).then_some((payload, FRAME_OVERHEAD + len))
}

/// FNV-1a over the payload: enough to tell a torn frame from a whole one, not a defence against corruption on purpose.
fn checksum(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0x811c_9dc5, |hash, &byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    })
}
