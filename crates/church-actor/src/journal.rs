//! A [`Journal`] keeps the messages a node is still delivering, so that a node that stops and starts again sends them after all.
//!
//! A message is written before it is first sent and crossed out when it is acknowledged or given up on. [`Node::recover`](crate::Node::recover) sends what is left.
//! A message that was delivered just before the stop, whose acknowledgement was not written down, is sent again by the new life and **arrives twice**: with a
//! journal, delivery across a restart is at-least-once, not once.

use crate::wire::NodeId;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// A message waiting to be delivered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The node it goes to.
    pub peer: NodeId,
    /// The name of the actor there.
    pub actor: String,
    /// The encoded message.
    pub payload: Vec<u8>,
}

/// Where a node writes down what it still has to deliver. Implement it for a database; [`FileJournal`] is a file.
pub trait Journal: Send + Sync + 'static {
    /// Write `entry` down and return a number for it. The message is sent only after this returns.
    ///
    /// # Errors
    ///
    /// The entry could not be written; the message is then not sent, and the sender is told.
    fn append(&self, entry: &Entry) -> io::Result<u64>;

    /// Cross out the entry with this number: it is delivered, or given up on.
    ///
    /// # Errors
    ///
    /// It could not be written. The entry may then be sent again after a restart.
    fn remove(&self, id: u64) -> io::Result<()>;

    /// The entries not crossed out, oldest first.
    ///
    /// # Errors
    ///
    /// The journal could not be read.
    fn pending(&self) -> io::Result<Vec<(u64, Entry)>>;
}

/// A [`Journal`] in one file: every entry and every crossing-out is appended, and the file is rewritten without the crossed-out entries when it is opened.
///
/// A record that was only half written when the process died (the last one) is recognised by its checksum and ignored. With `sync` every record is forced to
/// the disk before the message is sent, which survives a power cut and costs a disk flush per message; without, a record survives the process dying but
/// possibly not the machine.
pub struct FileJournal {
    path: PathBuf,
    /// The file is written by one caller at a time. A lock, and not a transaction: this is input and output, which a transaction may not do.
    file: Mutex<File>,
    next: AtomicU64,
    sync: bool,
}

impl std::fmt::Debug for FileJournal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileJournal")
            .field("path", &self.path)
            .field("sync", &self.sync)
            .finish_non_exhaustive()
    }
}

const PUT: u8 = 1;
const DEL: u8 = 2;

/// FNV-1a: enough to tell a whole record from a torn one (not a defence against someone who can write the file).
fn checksum(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
    })
}

fn record(body: &[u8]) -> Vec<u8> {
    let len = u32::try_from(body.len()).unwrap_or(u32::MAX);
    [
        len.to_le_bytes().as_slice(),
        body,
        &checksum(body).to_le_bytes(),
    ]
    .concat()
}

fn put(id: u64, e: &Entry) -> io::Result<Vec<u8>> {
    let short = |s: &str| {
        u16::try_from(s.len()).map(u16::to_le_bytes).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "a name longer than 65 535 bytes",
            )
        })
    };
    if u32::try_from(e.payload.len() + e.peer.as_str().len() + e.actor.len() + 16).is_err() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a message too large for the journal",
        ));
    }
    Ok(record(
        &[
            &[PUT][..],
            &id.to_le_bytes(),
            &short(e.peer.as_str())?,
            e.peer.as_str().as_bytes(),
            &short(&e.actor)?,
            e.actor.as_bytes(),
            &e.payload,
        ]
        .concat(),
    ))
}

/// The entries a journal's bytes leave standing. Reading stops at the first record that is not whole.
fn replay(mut bytes: &[u8]) -> BTreeMap<u64, Entry> {
    let mut live = BTreeMap::new();
    while let Some((len, rest)) = bytes.split_first_chunk::<4>() {
        let len = u32::from_le_bytes(*len) as usize;
        let Some((body, rest)) = rest.split_at_checked(len) else {
            break;
        };
        let Some((sum, rest)) = rest.split_first_chunk::<4>() else {
            break;
        };
        if u32::from_le_bytes(*sum) != checksum(body) {
            break;
        }
        bytes = rest;
        let Some(((kind, id), fields)) = body
            .split_first()
            .and_then(|(kind, rest)| Some((kind, rest.split_first_chunk::<8>()?)))
            .map(|(kind, (id, fields))| ((*kind, u64::from_le_bytes(*id)), fields))
        else {
            continue;
        };
        if kind == DEL {
            live.remove(&id);
        } else if kind == PUT {
            let text = |bytes: &[u8]| -> Option<(String, usize)> {
                let (len, rest) = bytes.split_first_chunk::<2>()?;
                let len = usize::from(u16::from_le_bytes(*len));
                let s = std::str::from_utf8(rest.get(..len)?).ok()?;
                Some((s.to_string(), 2 + len))
            };
            let entry = text(fields).and_then(|(peer, used)| {
                let (actor, more) = text(&fields[used..])?;
                Some(Entry {
                    peer: NodeId::new(&peer),
                    actor,
                    payload: fields[used + more..].to_vec(),
                })
            });
            if let Some(entry) = entry {
                live.insert(id, entry);
            }
        }
    }
    live
}

impl FileJournal {
    /// Open (or start) the journal at `path`, dropping what is crossed out. `sync`: force every record to the disk before going on.
    ///
    /// # Errors
    ///
    /// The file cannot be read, rewritten or opened for writing.
    pub fn open(path: impl AsRef<Path>, sync: bool) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut bytes = Vec::new();
        match File::open(&path) {
            Ok(mut f) => {
                f.read_to_end(&mut bytes)?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let live = replay(&bytes);
        // rewritten beside the old file and moved over it: a crash in between leaves one of the two, whole
        let fresh = path.with_extension("journal-new");
        {
            let mut out = File::create(&fresh)?;
            for (id, entry) in &live {
                out.write_all(&put(*id, entry)?)?;
            }
            out.sync_all()?;
        }
        std::fs::rename(&fresh, &path)?;
        let file = OpenOptions::new().append(true).open(&path)?;
        Ok(Self {
            path,
            file: Mutex::new(file),
            next: AtomicU64::new(live.keys().next_back().map_or(1, |id| id + 1)),
            sync,
        })
    }

    fn file(&self) -> MutexGuard<'_, File> {
        // a writer that panicked left at worst a torn record, which reading skips
        self.file.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self, record: &[u8]) -> io::Result<()> {
        let mut file = self.file();
        file.write_all(record)?;
        if self.sync {
            file.sync_data()?;
        }
        Ok(())
    }
}

impl Journal for FileJournal {
    fn append(&self, entry: &Entry) -> io::Result<u64> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.write(&put(id, entry)?)?;
        Ok(id)
    }

    fn remove(&self, id: u64) -> io::Result<()> {
        self.write(&record(&[&[DEL][..], &id.to_le_bytes()].concat()))
    }

    fn pending(&self) -> io::Result<Vec<(u64, Entry)>> {
        // with the file held: not while a record is half written
        let _held = self.file();
        let mut bytes = Vec::new();
        File::open(&self.path)?.read_to_end(&mut bytes)?;
        Ok(replay(&bytes).into_iter().collect())
    }
}
