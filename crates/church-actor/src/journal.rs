//! A [`Journal`] keeps the messages a node is still delivering, so that a node that stops and starts again sends them after all.
//!
//! A message is written before it is first sent and crossed out when it is acknowledged or given up on. [`Node::recover`](crate::Node::recover) sends what is left.
//! A message that was delivered just before the stop, whose acknowledgement was not written down, is sent again by the new life and **arrives twice**: with a
//! journal, delivery across a restart is at-least-once, not once.

use crate::durable::{CRC, checksum};
use crate::wire::NodeId;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};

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
/// the disk before the message is sent, which survives a power cut; without, a record survives the process dying but possibly not the machine.
/// If opening discards a torn, damaged or malformed record, the entire original file is synced to a uniquely named `.damaged-<time>` copy before replacement.
/// This does not protect against an older binary opening a new-format journal: back up separately before upgrading and do not open it with 0.12.0.
///
/// **Group commit:** with `sync`, writers that arrive while a flush is running do not each start one: they write their record, and the first of them to find no flush
/// running does one flush for all the records written so far, while the others wait for it. A burst of messages costs a few disk flushes, not one each, and no
/// caller returns before its own record is on the disk. A lone writer pays one flush, as before.
pub struct FileJournal {
    path: PathBuf,
    /// The file is written by one caller at a time. A lock, and not a transaction: this is input and output, which a transaction may not do.
    file: Mutex<File>,
    next: AtomicU64,
    sync: bool,
    /// What group commit counts: records written, records known to be on the disk, whether a flush is running, and the last flush that failed.
    commit: Mutex<Commit>,
    flushed: Condvar,
    /// Flushes of the file, to flush it without holding the lock the writers write under.
    flusher: Flusher,
    flushes: AtomicU64,
    skipped_on_open: usize,
}

/// What flushes the file to the disk (a closure holding a second handle to it). Unwind-safe, as the journal always was.
type Flusher = Box<
    dyn Fn() -> io::Result<()> + Send + Sync + std::panic::UnwindSafe + std::panic::RefUnwindSafe,
>;

#[derive(Default)]
struct Commit {
    written: u64,
    synced: u64,
    flushing: bool,
    /// Records up to this number were in a flush that failed, and what it said.
    failed: Option<(u64, io::ErrorKind, String)>,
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

fn record(body: &[u8]) -> Vec<u8> {
    let len = u32::try_from(body.len()).unwrap_or(u32::MAX);
    [
        len.to_le_bytes().as_slice(),
        body,
        &checksum(body).to_le_bytes(),
    ]
    .concat()
}

/// Whether a record with these sizes does not fit the 4-byte length the journal writes (its fixed part is 16 bytes).
fn too_large(payload: usize, peer: usize, actor: usize) -> bool {
    u32::try_from(
        payload
            .saturating_add(peer)
            .saturating_add(actor)
            .saturating_add(16),
    )
    .is_err()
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
    if too_large(e.payload.len(), e.peer.as_str().len(), e.actor.len()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a message too large for the journal",
        ));
    }
    // one buffer of the final size: length, body, checksum. This runs for every journaled message.
    let (peer, actor) = (e.peer.as_str(), e.actor.as_str());
    let body = 1 + 8 + 2 + peer.len() + 2 + actor.len() + e.payload.len();
    let mut out = Vec::with_capacity(4 + body + 4);
    out.extend_from_slice(&u32::try_from(body).unwrap_or(u32::MAX).to_le_bytes());
    out.push(PUT | CRC);
    out.extend_from_slice(&id.to_le_bytes());
    out.extend_from_slice(&short(peer)?);
    out.extend_from_slice(peer.as_bytes());
    out.extend_from_slice(&short(actor)?);
    out.extend_from_slice(actor.as_bytes());
    out.extend_from_slice(&e.payload);
    let sum = checksum(&out[4..]);
    out.extend_from_slice(&sum.to_le_bytes());
    Ok(out)
}

#[cfg(kani)]
#[path = "kani_journal.rs"]
mod kani_journal;

/// The entries a journal's bytes leave standing. Reading stops at the first record that is not whole.
fn replay(mut bytes: &[u8]) -> (BTreeMap<u64, Entry>, usize, bool) {
    let mut live = BTreeMap::new();
    let mut skipped = 0;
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
            .map(|(kind, (id, fields))| ((*kind & !CRC, u64::from_le_bytes(*id)), fields))
        else {
            skipped += 1;
            continue;
        };
        if kind == DEL && fields.is_empty() {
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
                    peer: NodeId::try_new(&peer).ok()?,
                    actor,
                    payload: fields[used + more..].to_vec(),
                })
            });
            if let Some(entry) = entry {
                live.insert(id, entry);
            } else {
                skipped += 1;
            }
        } else {
            skipped += 1;
        }
    }
    (live, skipped, !bytes.is_empty())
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
        let (live, skipped_on_open, damaged_tail) = replay(&bytes);
        // the next entry takes the number after the highest: a file that holds the last number there is has none left to give
        let next = match live.keys().next_back() {
            None => 1,
            Some(id) => id.checked_add(1).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "the journal holds the last entry number there is",
                )
            })?,
        };
        if damaged_tail || skipped_on_open != 0 {
            // Do not replace the only copy when replay discarded anything. Fail rather than overwrite an earlier backup.
            let mut aside = path.clone().into_os_string();
            aside.push(format!(
                ".damaged-{}",
                std::time::UNIX_EPOCH.elapsed().map_or(0, |d| d.as_nanos())
            ));
            let mut backup = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(aside)?;
            backup.write_all(&bytes)?;
            backup.sync_all()?;
            crate::durable::sync_parent(&path)?;
        }
        // rewritten beside the old file and moved over it: a crash in between leaves one of the two, whole
        let fresh = path.with_extension("journal-new");
        {
            let mut out = io::BufWriter::new(File::create(&fresh)?);
            for (id, entry) in &live {
                out.write_all(&put(*id, entry)?)?;
            }
            out.flush()?;
            out.get_ref().sync_all()?;
        }
        std::fs::rename(&fresh, &path)?;
        crate::durable::sync_parent(&path)?;
        let file = OpenOptions::new().append(true).open(&path)?;
        let handle = file.try_clone()?;
        let mut journal =
            Self::with_flusher(path, file, next, sync, Box::new(move || handle.sync_data()));
        journal.skipped_on_open = skipped_on_open;
        Ok(journal)
    }

    fn with_flusher(path: PathBuf, file: File, next: u64, sync: bool, flusher: Flusher) -> Self {
        Self {
            path,
            file: Mutex::new(file),
            next: AtomicU64::new(next),
            sync,
            commit: Mutex::new(Commit::default()),
            flushed: Condvar::new(),
            flusher,
            flushes: AtomicU64::new(0),
            skipped_on_open: 0,
        }
    }

    /// Number of checksum-valid records with malformed contents skipped during open.
    #[must_use]
    pub fn skipped_on_open(&self) -> usize {
        self.skipped_on_open
    }

    /// How many times the file was flushed to the disk (with `sync`): fewer than the records written when writers overlapped.
    #[must_use]
    pub fn flushes(&self) -> u64 {
        self.flushes.load(Ordering::Relaxed)
    }

    fn commit(&self) -> MutexGuard<'_, Commit> {
        self.commit.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn file(&self) -> MutexGuard<'_, File> {
        // a writer that panicked left at worst a torn record, which reading skips
        self.file.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self, record: &[u8]) -> io::Result<()> {
        // written under the file lock, and numbered under it too: record n is in the file when `written` says n
        let number = {
            let mut file = self.file();
            file.write_all(record)?;
            let mut commit = self.commit();
            commit.written += 1;
            commit.written
        };
        if !self.sync {
            return Ok(());
        }
        let mut commit = self.commit();
        loop {
            if let Some((through, kind, what)) = &commit.failed
                && number <= *through
            {
                return Err(io::Error::new(*kind, what.clone()));
            }
            if commit.synced >= number {
                return Ok(());
            }
            if commit.flushing {
                commit = self
                    .flushed
                    .wait(commit)
                    .unwrap_or_else(PoisonError::into_inner);
                continue;
            }
            // nobody is flushing and this record is not on the disk: flush, for every record written so far
            commit.flushing = true;
            let through = commit.written;
            drop(commit);
            let result = (self.flusher)();
            self.flushes.fetch_add(1, Ordering::Relaxed);
            commit = self.commit();
            commit.flushing = false;
            match result {
                Ok(()) => commit.synced = commit.synced.max(through),
                Err(e) => commit.failed = Some((through, e.kind(), e.to_string())),
            }
            self.flushed.notify_all();
        }
    }
}

impl Journal for FileJournal {
    fn append(&self, entry: &Entry) -> io::Result<u64> {
        // MAX cannot be written: reopening a journal containing it cannot choose a next id.
        // Do not wrap to zero and risk reusing an existing id either.
        let mut id = self.next.load(Ordering::Relaxed);
        loop {
            let next = id.checked_add(1).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "journal entry numbers exhausted",
                )
            })?;
            match self
                .next
                .compare_exchange_weak(id, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => id = actual,
            }
        }
        self.write(&put(id, entry)?)?;
        Ok(id)
    }

    fn remove(&self, id: u64) -> io::Result<()> {
        self.write(&record(&[&[DEL | CRC][..], &id.to_le_bytes()].concat()))
    }

    fn pending(&self) -> io::Result<Vec<(u64, Entry)>> {
        // with the file held: not while a record is half written
        let _held = self.file();
        let mut bytes = Vec::new();
        File::open(&self.path)?.read_to_end(&mut bytes)?;
        Ok(replay(&bytes).0.into_iter().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    fn temp(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("church-group-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a directory");
        dir.join("j")
    }

    fn entry(n: u8) -> Entry {
        Entry {
            peer: NodeId::new("b"),
            actor: "sink".into(),
            payload: vec![n],
        }
    }

    fn journal_with(path: &Path, sync: bool, flusher: Flusher) -> FileJournal {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .expect("a file");
        FileJournal::with_flusher(path.to_path_buf(), file, 1, sync, flusher)
    }

    /// A flush that takes a while, so that writers pile up behind it.
    fn slow() -> (Flusher, Arc<AtomicU64>) {
        let calls = Arc::new(AtomicU64::new(0));
        let c = Arc::clone(&calls);
        (
            Box::new(move || {
                c.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(20));
                Ok(())
            }),
            calls,
        )
    }

    #[test]
    fn a_record_is_too_large_exactly_when_its_parts_and_the_fixed_16_bytes_pass_four_gigabytes() {
        let max = u32::MAX as usize;
        assert!(!too_large(max - 16, 0, 0), "exactly the largest");
        assert!(too_large(max - 15, 0, 0), "one byte more");
        assert!(too_large(max - 16, 1, 0) && too_large(max - 16, 0, 1));
        assert!(
            !too_large(max - 18, 1, 1),
            "the three parts are added, not multiplied"
        );
        assert!(
            too_large(usize::MAX, usize::MAX, usize::MAX),
            "and cannot overflow"
        );
        assert!(!too_large(1_000, 100, 100));
    }

    #[test]
    fn writers_that_overlap_share_flushes_and_every_record_is_still_there() {
        let path = temp("group");
        let (flusher, calls) = slow();
        let j = Arc::new(journal_with(&path, true, flusher));
        let threads: Vec<_> = (0..16u8)
            .map(|t| {
                let j = Arc::clone(&j);
                std::thread::spawn(move || {
                    for i in 0..5u8 {
                        j.append(&entry(t * 5 + i)).expect("appended");
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().expect("joined");
        }
        let flushes = calls.load(Ordering::SeqCst);
        assert_eq!(flushes, j.flushes());
        assert!(
            flushes < 80 / 3,
            "80 records overlapped by 16 writers took {flushes} flushes, not about 80"
        );
        assert!(
            flushes >= 5,
            "each writer flushed at least its own last record"
        );
        assert_eq!(j.pending().expect("read").len(), 80);
    }

    #[test]
    fn a_lone_writer_flushes_once_per_record_and_returns_only_after_its_flush() {
        let path = temp("lone");
        let (flusher, calls) = slow();
        let j = journal_with(&path, true, flusher);
        let t0 = std::time::Instant::now();
        for n in 0..3 {
            j.append(&entry(n)).expect("appended");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(
            t0.elapsed() >= Duration::from_millis(60),
            "each append waited for its flush"
        );
        // a removal is a record too
        j.remove(1).expect("removed");
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn without_sync_nothing_is_flushed() {
        let path = temp("nosync");
        let (flusher, calls) = slow();
        let j = journal_with(&path, false, flusher);
        for n in 0..10 {
            j.append(&entry(n)).expect("appended");
        }
        assert_eq!((calls.load(Ordering::SeqCst), j.flushes()), (0, 0));
    }

    #[test]
    fn a_flush_that_fails_fails_every_writer_waiting_for_it_and_not_the_ones_after_it() {
        let path = temp("fail");
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let f = Arc::clone(&fail);
        let j = Arc::new(journal_with(
            &path,
            true,
            Box::new(move || {
                std::thread::sleep(Duration::from_millis(30));
                if f.load(Ordering::SeqCst) {
                    Err(io::Error::other("the disk is gone"))
                } else {
                    Ok(())
                }
            }),
        ));
        let threads: Vec<_> = (0..6u8)
            .map(|n| {
                let j = Arc::clone(&j);
                std::thread::spawn(move || j.append(&entry(n)))
            })
            .collect();
        let results: Vec<_> = threads
            .into_iter()
            .map(|t| t.join().expect("joined"))
            .collect();
        assert!(
            results.iter().all(Result::is_err),
            "every record was in a flush that failed"
        );
        assert!(
            results[0]
                .as_ref()
                .expect_err("an error")
                .to_string()
                .contains("the disk is gone")
        );
        // the disk is back: later records are flushed and succeed
        fail.store(false, Ordering::SeqCst);
        j.append(&entry(99)).expect("a later record is flushed");
    }
}
