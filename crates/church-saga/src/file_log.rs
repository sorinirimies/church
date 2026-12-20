//! Logs for [`DurableSaga`](crate::DurableSaga) in memory and in a file (with the `std` feature).

use crate::durable::{LogEvent, SagaLog};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// A [`SagaLog`] in memory: for tests, and for a saga that only has to survive a restart of a task, not of the process.
#[derive(Debug, Default)]
pub struct MemoryLog {
    runs: Mutex<BTreeMap<String, Vec<LogEvent>>>,
}

impl MemoryLog {
    /// An empty log.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Forget `runs`, with all their events; how many of them were there to forget. See [`FileSagaLog::compact_forgetting`] for which runs are safe to forget.
    pub fn forget<R: AsRef<str>>(&self, runs: impl IntoIterator<Item = R>) -> usize {
        let mut held = self.runs();
        runs.into_iter()
            .filter(|run| held.remove(run.as_ref()).is_some())
            .count()
    }

    /// The names of the runs held, in order.
    #[must_use]
    pub fn recorded_runs(&self) -> Vec<String> {
        self.runs().keys().cloned().collect()
    }

    fn runs(&self) -> MutexGuard<'_, BTreeMap<String, Vec<LogEvent>>> {
        self.runs.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl SagaLog for MemoryLog {
    fn append(&self, run: &str, event: &LogEvent) -> Result<(), String> {
        self.runs()
            .entry(run.to_string())
            .or_default()
            .push(event.clone());
        Ok(())
    }

    fn read(&self, run: &str) -> Result<Vec<LogEvent>, String> {
        Ok(self.runs().get(run).cloned().unwrap_or_default())
    }
}

const DONE: u8 = 1;
const FAILED: u8 = 2;
const COMPENSATED: u8 = 3;
// Legacy kinds 1–3 use FNV-1a. The high bit marks CRC32C. Mixed files are supported.
const CRC32C: u8 = 0x80;
const DEFLATED: u8 = 0x40;
const MAX_INFLATED: usize = 16 * 1024 * 1024;

/// FNV-1a: tells a whole record from a torn one (not a defence against someone who can write the file).
fn legacy_checksum(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
    })
}

const fn crc_table() -> [u32; 256] {
    let mut table = [0; 256];
    let mut i = 0;
    while i < table.len() {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ if crc & 1 == 1 { 0x82f6_3b78 } else { 0 };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

fn crc32c(bytes: &[u8]) -> u32 {
    static TABLE: [u32; 256] = crc_table();
    !bytes.iter().fold(u32::MAX, |crc, &byte| {
        (crc >> 8) ^ TABLE[usize::from(crc as u8 ^ byte)]
    })
}

fn text(out: &mut Vec<u8>, s: &str) -> Result<(), String> {
    let len = u16::try_from(s.len()).map_err(|_| "a name longer than 65 535 bytes".to_string())?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn encode(run: &str, event: &LogEvent) -> Result<Vec<u8>, String> {
    let mut body = Vec::new();
    let (kind, step, rest): (u8, &str, &[u8]) = match event {
        LogEvent::Done { step, output } => (DONE, step, output),
        LogEvent::Failed { step, message } => (FAILED, step, message.as_bytes()),
        LogEvent::Compensated { step } => (COMPENSATED, step, &[]),
    };
    body.push(kind | CRC32C);
    text(&mut body, run)?;
    text(&mut body, step)?;
    body.extend_from_slice(rest);
    wrap_record(&body)
}

fn wrap_record(body: &[u8]) -> Result<Vec<u8>, String> {
    let len = record_len(body.len())?;
    let mut out = len.to_vec();
    out.extend_from_slice(body);
    out.extend_from_slice(&crc32c(body).to_le_bytes());
    Ok(out)
}

/// The length of a record as the four bytes the log stores. Past `u32::MAX` it is refused before anything is written.
fn record_len(len: usize) -> Result<[u8; 4], String> {
    u32::try_from(len).map(u32::to_le_bytes).map_err(|_| {
        format!(
            "an event too large for the log: {len} bytes, at most {} are stored",
            u32::MAX
        )
    })
}

fn field(bytes: &[u8]) -> Option<(&str, &[u8])> {
    let (len, rest) = bytes.split_first_chunk::<2>()?;
    let (s, rest) = rest.split_at_checked(usize::from(u16::from_le_bytes(*len)))?;
    Some((std::str::from_utf8(s).ok()?, rest))
}

/// What the whole records of `bytes` say, as (run, event), and what became of the rest.
struct Replayed {
    events: Vec<(String, LogEvent, RecordRange)>,
    /// Bytes taken by the whole records.
    whole: usize,
    /// What follows them is the end of one record that was being written (a crash), not damage.
    torn: bool,
}

#[cfg(kani)]
#[path = "kani_file_log.rs"]
mod kani_file_log;

type RecordParts<'a> = (&'a [u8], &'a [u8; 4], &'a [u8]);

/// Split a record after its length, without interpreting the body.
fn split_record(rest: &[u8], len: u32) -> Option<RecordParts<'_>> {
    let (body, rest) = rest.split_at_checked(len as usize)?;
    let (sum, rest) = rest.split_first_chunk::<4>()?;
    Some((body, sum, rest))
}

/// Reading stops at the first record that is not whole.
fn replay(bytes: &[u8]) -> Replayed {
    let (mut events, mut at, mut largest, mut ran_out) = (Vec::new(), 0usize, 0usize, false);
    while let Some((len, rest)) = bytes[at..].split_first_chunk::<4>() {
        let Some((body, sum, _)) = split_record(rest, u32::from_le_bytes(*len)) else {
            ran_out = true;
            break;
        };
        let sum_matches = match body.first() {
            Some(kind) if kind & CRC32C != 0 => crc32c(body),
            _ => legacy_checksum(body),
        } == u32::from_le_bytes(*sum);
        if !sum_matches {
            break;
        }
        let parsed = (|| {
            let (kind, rest) = body.split_first()?;
            let expanded;
            let rest = if kind & DEFLATED != 0 {
                if kind & CRC32C == 0 {
                    return None;
                }
                expanded =
                    miniz_oxide::inflate::decompress_to_vec_with_limit(rest, MAX_INFLATED).ok()?;
                expanded.as_slice()
            } else {
                rest
            };
            let (run, rest) = field(rest)?;
            let (step, rest) = field(rest)?;
            let step = step.to_string();
            let event = match *kind & !(CRC32C | DEFLATED) {
                DONE => LogEvent::Done {
                    step,
                    output: rest.to_vec(),
                },
                FAILED => LogEvent::Failed {
                    step,
                    message: String::from_utf8_lossy(rest).into_owned(),
                },
                COMPENSATED => LogEvent::Compensated { step },
                _ => return None,
            };
            Some((run.to_string(), event))
        })();
        // a record whose checksum is right and whose content is not understood is damage: reading stops there too
        let Some(entry) = parsed else { break };
        let size = 4 + body.len() + 4;
        events.push((
            entry.0,
            entry.1,
            RecordRange {
                offset: at as u64,
                len: size,
            },
        ));
        largest = largest.max(size);
        at += size;
    }
    let torn = ran_out && bytes.len() - at <= 16 * largest.max(64);
    Replayed {
        events,
        whole: at,
        torn,
    }
}

#[derive(Clone, Copy, Debug)]
struct RecordRange {
    offset: u64,
    len: usize,
}

#[derive(Debug)]
struct IndexedLog {
    file: File,
    by_run: BTreeMap<String, Vec<RecordRange>>,
    end: u64,
    needs_reopen: bool,
}

/// A [`SagaLog`] in one file, for any number of runs. New records use CRC32C; legacy FNV-1a records remain readable.
/// Do not open a log containing new records with an older writer: it may cut them off as damage.
/// A record cut short by a crash is ignored.
/// With `sync` every event is flushed to the disk before the saga goes on (it survives a power cut, and costs a flush per step); without, it survives the
/// process dying but possibly not the machine. One open instance owns the log; do not append or replace it externally while open.
/// The index holds record locations, not output payloads. A read visits only that run's records. The file still grows: start a new file for a new period of runs.
///
/// [`open`](Self::open) cuts what a crash left half written at the end, so that what is written next is read back; damage in the middle (bit rot) also stops the reading
/// there, and the bytes cut are kept in a `.damaged-<time>` file beside the log. [`open_read_only`](Self::open_read_only) does neither.
#[derive(Debug)]
pub struct FileSagaLog {
    path: PathBuf,
    log: Mutex<IndexedLog>,
    sync: bool,
    read_only: bool,
    unreadable_tail: bool,
}

impl FileSagaLog {
    /// List run IDs with recorded events. Inspect each against its plan to determine whether work remains.
    ///
    /// # Errors
    /// An unconfirmed append requires reopening the log before it can be inspected.
    pub fn recorded_runs(&self) -> Result<Vec<String>, String> {
        let log = self.log.lock().unwrap_or_else(PoisonError::into_inner);
        if log.needs_reopen {
            return Err("reopen saga log after an unconfirmed write".into());
        }
        Ok(log.by_run.keys().cloned().collect())
    }

    /// Whether opening found bytes after the last complete, valid record. Those bytes are not described by reads or reports.
    #[must_use]
    pub fn has_unreadable_tail(&self) -> bool {
        self.unreadable_tail
    }

    /// Open an existing log for inspection without creating, truncating, replacing or moving any files.
    /// Reads stop at the first incomplete or damaged record; check [`has_unreadable_tail`](Self::has_unreadable_tail) before drawing conclusions.
    /// Appends and compaction are refused. Do not modify or replace the file externally while it is open.
    ///
    /// # Errors
    /// The file could not be opened or read.
    pub fn open_read_only(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = File::open(&path)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let Replayed { whole, events, .. } = replay(&bytes);
        let mut by_run: BTreeMap<String, Vec<RecordRange>> = BTreeMap::new();
        for (run, _, record) in events {
            by_run.entry(run).or_default().push(record);
        }
        Ok(Self {
            path,
            log: Mutex::new(IndexedLog {
                file,
                by_run,
                end: whole as u64,
                needs_reopen: false,
            }),
            sync: false,
            read_only: true,
            unreadable_tail: whole < bytes.len(),
        })
    }

    /// Open the log at `path`, creating it when it is not there.
    ///
    /// # Errors
    ///
    /// The file could not be opened.
    pub fn open(path: impl AsRef<Path>, sync: bool) -> std::io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut bytes = Vec::new();
        match File::open(&path) {
            Ok(mut f) => {
                f.read_to_end(&mut bytes)?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let Replayed {
            whole,
            torn,
            events,
        } = replay(&bytes);
        let unreadable_tail = whole < bytes.len();
        if unreadable_tail && !torn {
            // damage: what is cut is kept beside the file, so that a person can still read it
            let mut aside = path.clone().into_os_string();
            aside.push(format!(
                ".damaged-{}",
                std::time::UNIX_EPOCH.elapsed().map_or(0, |d| d.as_nanos())
            ));
            let mut copy = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(aside)?;
            copy.write_all(&bytes[whole..])?;
            copy.sync_all()?;
            // Do not truncate the original until the recovery copy has a durable name.
            #[cfg(unix)]
            sync_parent(&path)?;
        }
        if unreadable_tail {
            // a torn or damaged end is cut off, or what is written next would hide behind it. Through a handle of its own: on Windows a file opened to append
            // to has no right to be shortened.
            let repair = OpenOptions::new().write(true).open(&path)?;
            repair.set_len(whole as u64)?;
            repair.sync_all()?;
        }
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&path)?;
        #[cfg(unix)]
        if sync {
            sync_parent(&path)?;
        }
        let mut by_run: BTreeMap<String, Vec<RecordRange>> = BTreeMap::new();
        for (run, _, record) in events {
            by_run.entry(run).or_default().push(record);
        }
        Ok(Self {
            path,
            log: Mutex::new(IndexedLog {
                file,
                by_run,
                end: whole as u64,
                needs_reopen: false,
            }),
            sync,
            read_only: false,
            unreadable_tail,
        })
    }
}

impl FileSagaLog {
    /// Atomically rewrite the log, compressing records where it saves space without dropping any events or run IDs.
    /// Use only with a single owner; never open a compacted log with an older writer that cannot read compressed records.
    /// Returns bytes reclaimed. High-entropy outputs may not shrink.
    ///
    /// # Errors
    /// An unconfirmed prior write requires reopen; damaged records and filesystem failures are reported.
    pub fn compact(&self) -> std::io::Result<u64> {
        self.compact_forgetting::<&str>([])
    }

    /// [`compact`](Self::compact), and **forget `runs`**: their events are not written to the new file. This is how a log is kept from growing for ever: without it
    /// every run ever made stays. The file is replaced in one step, so a crash leaves either the old log or the new one, never a run half forgotten. A name the log
    /// does not hold is passed over. Returns bytes reclaimed.
    ///
    /// Forget only runs that are over: a run whose saga completed, or failed and was undone to the end
    /// ([`DurableSaga::recovery_status`](crate::DurableSaga::recovery_status) says which, without running anything: [`RecoveryStatus::is_over`](crate::RecoveryStatus::is_over)).
    /// A forgotten run is unknown again: a saga run under its name starts from the first step, so forgetting one that was interrupted repeats steps that had been done
    /// and never undoes them. The names are given beforehand, not chosen by a closure: the log is locked while it is rewritten, and a closure that asked a saga for its
    /// status in there would wait for itself.
    ///
    /// # Errors
    /// As [`compact`](Self::compact); on an error no run is forgotten.
    pub fn compact_forgetting<R: AsRef<str>>(
        &self,
        runs: impl IntoIterator<Item = R>,
    ) -> std::io::Result<u64> {
        if self.read_only {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "saga log is read-only",
            ));
        }
        let runs: Vec<R> = runs.into_iter().collect();
        let forget: BTreeSet<&str> = runs.iter().map(AsRef::as_ref).collect();
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let mut log = self.log.lock().unwrap_or_else(PoisonError::into_inner);
        if log.needs_reopen {
            return Err(std::io::Error::other("reopen saga log before compacting"));
        }
        let tmp = self.path.with_extension(format!(
            "compacting-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let replacement = OpenOptions::new()
            .create_new(true)
            .read(true)
            .append(true)
            .open(&tmp)?;
        let result = self.rewrite(&mut log, replacement, &tmp, &forget);
        if result.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        result
    }

    fn rewrite(
        &self,
        log: &mut IndexedLog,
        mut replacement: File,
        tmp: &Path,
        forget: &BTreeSet<&str>,
    ) -> std::io::Result<u64> {
        use std::io::Error;
        let mut records: Vec<_> = log
            .by_run
            .iter()
            .filter(|(run, _)| !forget.contains(run.as_str()))
            .flat_map(|(run, records)| {
                records
                    .iter()
                    .map(move |range| (range.offset, run.as_str(), range.len))
            })
            .collect();
        records.sort_unstable();
        let mut index: BTreeMap<String, Vec<RecordRange>> = BTreeMap::new();
        let mut offset = 0;
        let mut bytes = Vec::new();
        for (old_offset, run, len) in records {
            bytes.resize(len, 0);
            log.file.seek(SeekFrom::Start(old_offset))?;
            log.file.read_exact(&mut bytes)?;
            let parsed = replay(&bytes);
            if parsed.whole != len || parsed.events.len() != 1 || parsed.events[0].0 != run {
                return Err(Error::other(
                    "indexed saga record is damaged; reopen the log",
                ));
            }
            let body = &bytes[4..len - 4];
            let compressed;
            let use_bytes = if body[0] & DEFLATED == 0 && body.len() <= MAX_INFLATED {
                let mut packed = vec![body[0] | CRC32C | DEFLATED];
                packed.extend(miniz_oxide::deflate::compress_to_vec(&body[1..], 6));
                compressed = wrap_record(&packed).map_err(Error::other)?;
                if compressed.len() < len {
                    &compressed
                } else {
                    &bytes
                }
            } else {
                &bytes
            };
            replacement.write_all(use_bytes)?;
            index.entry(run.to_string()).or_default().push(RecordRange {
                offset,
                len: use_bytes.len(),
            });
            offset += use_bytes.len() as u64;
        }
        replacement.sync_all()?;
        std::fs::rename(tmp, &self.path)?;
        let reclaimed = log.end.saturating_sub(offset);
        *log = IndexedLog {
            file: replacement,
            by_run: index,
            end: offset,
            needs_reopen: false,
        };
        #[cfg(unix)]
        if let Err(error) = sync_parent(&self.path) {
            log.needs_reopen = true;
            return Err(error);
        }
        Ok(reclaimed)
    }
}

#[cfg(unix)]
fn sync_parent(path: &Path) -> std::io::Result<()> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    File::open(dir)?.sync_all()
}

#[cfg(test)]
#[test]
fn crc32c_matches_the_standard_check_value() {
    assert_eq!(crc32c(b"123456789"), 0xe306_9283);
}

impl SagaLog for FileSagaLog {
    fn append(&self, run: &str, event: &LogEvent) -> Result<(), String> {
        if self.read_only {
            return Err("saga log is read-only".into());
        }
        let bytes = encode(run, event)?;
        let mut log = self.log.lock().unwrap_or_else(PoisonError::into_inner);
        if log.needs_reopen {
            return Err("reopen saga log after an unconfirmed write".into());
        }
        let record = RecordRange {
            offset: log.end,
            len: bytes.len(),
        };
        let end = log
            .end
            .checked_add(bytes.len() as u64)
            .ok_or("saga log offset overflow")?;
        let result = log.file.write_all(&bytes).and_then(|()| {
            if self.sync {
                log.file.sync_data()
            } else {
                Ok(())
            }
        });
        if let Err(error) = result {
            // Do not append behind a possibly torn record or return stale indexed data to a runner.
            log.needs_reopen = true;
            return Err(error.to_string());
        }
        log.end = end;
        log.by_run.entry(run.to_string()).or_default().push(record);
        Ok(())
    }

    fn read(&self, run: &str) -> Result<Vec<LogEvent>, String> {
        let mut log = self.log.lock().unwrap_or_else(PoisonError::into_inner);
        if log.needs_reopen {
            return Err("reopen saga log after an unconfirmed write".into());
        }
        let IndexedLog { file, by_run, .. } = &mut *log;
        let Some(records) = by_run.get(run) else {
            return Ok(Vec::new());
        };
        let mut events = Vec::with_capacity(records.len());
        let mut bytes = Vec::new();
        for record in records {
            bytes.resize(record.len, 0);
            file.seek(SeekFrom::Start(record.offset))
                .and_then(|_| file.read_exact(&mut bytes))
                .map_err(|e| e.to_string())?;
            let mut parsed = replay(&bytes);
            if parsed.whole != record.len || parsed.events.len() != 1 {
                return Err("indexed saga record is damaged; reopen the log".into());
            }
            let (name, event, _) = parsed.events.pop().ok_or("missing indexed saga record")?;
            if name != run {
                return Err("indexed saga record belongs to a different run".into());
            }
            events.push(event);
        }
        Ok(events)
    }
}

#[cfg(test)]
mod tests {
    use super::{record_len, wrap_record};

    /// An event past 4 GiB cannot be framed: `encode` fails before the log is touched. Tested on the length, since a real event of that size would take 4 GiB.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn a_length_past_u32_is_a_clear_error_and_the_largest_still_fits() {
        let err = record_len(u32::MAX as usize + 1).expect_err("refused");
        assert!(err.starts_with("an event too large for the log"), "{err}");
        assert_eq!(
            record_len(u32::MAX as usize).expect("fits"),
            u32::MAX.to_le_bytes()
        );
    }

    #[test]
    fn a_small_record_is_framed_with_its_length_and_checksum() {
        let framed = wrap_record(b"abc").expect("framed");
        assert_eq!(framed.len(), 4 + 3 + 4);
        assert_eq!(framed[..4], 3u32.to_le_bytes());
    }

    #[cfg(target_os = "linux")]
    mod unconfirmed {
        use super::super::{FileSagaLog, LogEvent, OpenOptions, PoisonError, SagaLog};

        /// A log file for one test, removed when the test ends.
        struct Temp(std::path::PathBuf);

        impl Drop for Temp {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }

        fn temp(name: &str) -> Temp {
            let path = std::env::temp_dir().join(format!(
                "church-saga-unconfirmed-{}-{name}.log",
                std::process::id()
            ));
            let _ = std::fs::remove_file(&path);
            Temp(path)
        }

        fn done(step: &str) -> LogEvent {
            LogEvent::Done {
                step: step.into(),
                output: vec![1],
            }
        }

        /// A log whose first event is written and whose next write is refused: the file is swapped for `/dev/full`, which takes no bytes (Linux only).
        #[cfg(target_os = "linux")]
        fn log_with_a_refused_write(file: &Temp) -> FileSagaLog {
            let log = FileSagaLog::open(&file.0, false).expect("opened");
            log.append("run", &done("first"))
                .expect("the first write is confirmed");
            log.log.lock().unwrap_or_else(PoisonError::into_inner).file = OpenOptions::new()
                .write(true)
                .open("/dev/full")
                .expect("/dev/full");
            let err = log
                .append("run", &done("refused"))
                .expect_err("the refused write is reported");
            assert!(
                !err.contains("reopen"),
                "the first failure is the write itself: {err}"
            );
            log
        }

        /// After an unconfirmed write, every later use of the log says to reopen it: an append, a read, the run list and compaction. Reopening the file
        /// recovers the log: what was confirmed is there, what was refused is not, and the log takes writes again.
        #[cfg(target_os = "linux")]
        #[test]
        fn an_unconfirmed_write_makes_the_log_refuse_until_it_is_reopened() {
            let file = temp("reopen");
            let log = log_with_a_refused_write(&file);
            let reopen = |e: String| e.contains("reopen");
            assert!(reopen(
                log.append("run", &done("later")).expect_err("refused")
            ));
            assert!(reopen(log.read("run").expect_err("refused")));
            assert!(reopen(log.recorded_runs().expect_err("refused")));
            let compact = log.compact().expect_err("refused");
            assert!(compact.to_string().contains("reopen"), "{compact}");
            let forget = log.compact_forgetting(["run"]).expect_err("refused");
            assert!(forget.to_string().contains("reopen"), "{forget}");
            drop(log);

            let log = FileSagaLog::open(&file.0, false).expect("reopened");
            assert_eq!(log.recorded_runs(), Ok(vec!["run".to_string()]));
            assert_eq!(log.read("run"), Ok(vec![done("first")]));
            log.append("run", &done("after")).expect("writes again");
            assert_eq!(log.read("run"), Ok(vec![done("first"), done("after")]));
            assert!(log.compact().is_ok(), "compacts after the reopening");
        }
    }
}
