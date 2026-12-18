//! A [`DurableMap`]: a transactional map ([`TMap`]) that survives a restart, for what a coordinator must not forget (a registry of peers, leases, settings).
//!
//! Reads are the map's own: lock-free, and they compose with other variables in one transaction ([`DurableMap::get_in`], [`DurableMap::entries_in`]).
//! Writes go through one lock, because a write has an effect (a line in a file) that a transaction, which may run many times, must not have: the record is
//! written **before** the map changes (so a write that fails changes nothing), and the writes are in the order they took effect. A restart reads the file back.
//!
//! The file is a snapshot with a log behind it, in one: [`DurableMap::compact`] writes every entry to a new file and renames it over the old one (so a crash
//! leaves the old or the new, never half), and the log grows from there. It compacts by itself when the log has grown far past what the map holds.
//! A record cut short by a crash ends the reading and is cut off (the normal result of a crash, reported by [`DurableMap::recovery`]). A record that is damaged (bit rot, a bad block) also
//! ends the reading, **and the entries behind it are not read**: `open` reports it in [`Recovery::torn_tail_only`] and keeps the cut bytes in a `.damaged-<time>` file beside the
//! log; [`DurableMap::open_strict`] refuses such a file instead. Before truncation, the sidecar is synced and its directory synced on Unix, even when `sync` is false;
//! on platforms without directory sync support only the file is synced. A failed sync leaves the original intact. Check the recovery where a lost entry matters.
//!
//! New records carry a CRC32C flag; older FNV-1a records remain readable. An older binary cannot read the new records and may cut the file at the first one.
//! Back up independently before upgrading and do not open upgraded files with 0.12.0; see the crate README for rollback details.
//!
//! With `sync` on, every record is flushed to the disk before the write returns (a power cut loses nothing acknowledged); off, only a crash of the process
//! does not lose it.

use church_stm::{Stm, TMap, Tx, atomically_blocking};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::hash::Hash;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// A key or a value that can be written to a file and read back.
pub trait Persist: Sized {
    /// The bytes.
    fn to_bytes(&self) -> Vec<u8>;
    /// The value from `bytes`; `None` when they are not one (the record is then taken as damaged).
    fn from_bytes(bytes: &[u8]) -> Option<Self>;
}

impl Persist for String {
    fn to_bytes(&self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }
    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        String::from_utf8(bytes.to_vec()).ok()
    }
}

impl Persist for Vec<u8> {
    fn to_bytes(&self) -> Vec<u8> {
        self.clone()
    }
    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        Some(bytes.to_vec())
    }
}

macro_rules! persist_int {
    ($($t:ty),*) => {$(
        impl Persist for $t {
            fn to_bytes(&self) -> Vec<u8> {
                self.to_le_bytes().to_vec()
            }
            fn from_bytes(bytes: &[u8]) -> Option<Self> {
                Some(Self::from_le_bytes(bytes.try_into().ok()?))
            }
        }
    )*};
}
persist_int!(u8, u16, u32, u64, i32, i64);

const PUT: u8 = 1;
const DELETE: u8 = 2;
/// Set on the kind byte of a record written with CRC32C. A record without it is the earlier format, checked with FNV-1a, and is still read (its kinds are 1 and 2).
/// An older binary reads a record with this flag as damage and cuts the file there: see the crate README before upgrading.
pub(crate) const CRC: u8 = 0x80;
/// The log is compacted when it holds more than this many records and more than `COMPACT_RATIO` times what the map holds.
const COMPACT_MIN: u64 = 1_024;
const COMPACT_RATIO: u64 = 4;

/// The checksum of a record's body: CRC32C when its kind byte has [`CRC`] set, FNV-1a (the earlier format) when it does not. It tells a whole record from a torn
/// one, and is not a defence against someone who can write the file.
pub(crate) fn checksum(body: &[u8]) -> u32 {
    match body.first() {
        Some(kind) if kind & CRC != 0 => crc32c(body),
        _ => fnv1a(body),
    }
}

fn fnv1a(bytes: &[u8]) -> u32 {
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

#[cfg(kani)]
#[path = "kani_crc.rs"]
mod kani_crc;

fn record(kind: u8, key: &[u8], value: &[u8]) -> io::Result<Vec<u8>> {
    let mut body = vec![kind | CRC];
    body.extend_from_slice(&frame_len(key.len())?);
    body.extend_from_slice(key);
    body.extend_from_slice(value);
    let mut out = frame_len(body.len())?.to_vec();
    out.extend_from_slice(&body);
    out.extend_from_slice(&checksum(&body).to_le_bytes());
    Ok(out)
}

/// A length as the four bytes the format stores. A length past `u32::MAX` is refused before anything is written.
fn frame_len(len: usize) -> io::Result<[u8; 4]> {
    u32::try_from(len).map(u32::to_le_bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "a record too large: {len} bytes, at most {} are stored",
                u32::MAX
            ),
        )
    })
}

/// Body start, body end and checksum end, bounded by the address width of the reader.
fn record_bounds(at: u64, len: u32, max: u64) -> Option<(u64, u64, u64)> {
    let body_at = at.checked_add(4)?;
    let end = body_at.checked_add(u64::from(len))?;
    let whole = end.checked_add(4)?;
    (whole <= max).then_some((body_at, end, whole))
}

/// What the whole records of `bytes` say, and how many bytes they take (the rest is a torn or damaged end).
fn replay<K: Persist + Hash + Eq, V: Persist>(bytes: &[u8]) -> Replayed<K, V> {
    let (mut map, mut records, mut at, mut largest) = (HashMap::new(), 0u64, 0usize, 0usize);
    // why the reading stopped before the end: it ran out of bytes (a record being written when the process died) or found what cannot be a record
    let mut ran_out = false;
    while let Some(len) = bytes
        .get(at..)
        .and_then(|b| b.split_first_chunk::<4>())
        .map(|(len, _)| u32::from_le_bytes(*len))
    {
        let Some((body_at, end, whole)) = record_bounds(at as u64, len, usize::MAX as u64) else {
            ran_out = true;
            break;
        };
        // All three offsets fit the target's usize.
        let body_at = body_at as usize;
        let end = end as usize;
        let whole = whole as usize;
        let (Some(body), Some(sum)) = (
            bytes.get(body_at..end),
            bytes
                .get(end..whole)
                .and_then(|b| b.try_into().ok())
                .map(u32::from_le_bytes),
        ) else {
            ran_out = true;
            break;
        };
        if checksum(body) != sum {
            break;
        }
        let parsed = (|| {
            let (kind, rest) = body.split_first()?;
            let (klen, rest) = rest.split_first_chunk::<4>()?;
            let (key, value) = rest.split_at_checked(u32::from_le_bytes(*klen) as usize)?;
            let key = K::from_bytes(key)?;
            match *kind & !CRC {
                PUT => Some((key, Some(V::from_bytes(value)?))),
                DELETE => Some((key, None)),
                _ => None,
            }
        })();
        // a record whose checksum is right and whose content is not understood is damage of another kind: the reading stops there too
        let Some((key, value)) = parsed else { break };
        match value {
            Some(v) => map.insert(key, v),
            None => map.remove(&key),
        };
        records += 1;
        largest = largest.max(whole - at);
        at = whole;
    }
    // a record being written when the process died is at most one record long: a "tear" far longer than the records before it is a length that was damaged
    let remaining = bytes.len() - at;
    // The crash can also interrupt the four-byte length itself, before the loop can read it.
    let torn =
        (ran_out || (1..4).contains(&remaining)) && remaining <= largest.max(64).saturating_mul(16);
    Replayed {
        map,
        records,
        whole: at,
        torn,
    }
}

struct Replayed<K, V> {
    map: HashMap<K, V>,
    records: u64,
    /// Bytes taken by the whole records.
    whole: usize,
    /// What follows them (if anything) is the end of a record that was being written, not damage.
    torn: bool,
}

/// What opening the file found: whether anything was thrown away, and how much.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Recovery {
    /// Whole records read.
    pub records: u64,
    /// Bytes after the last whole record that were cut off (0: the file was whole).
    pub dropped_bytes: u64,
    /// The cut bytes are the end of one record that was being written when the process died (the expected result of a crash), not damage. A record that
    /// is whole but does not match its checksum, a length that runs far past the end, and anything after such a place is damage: the entries behind
    /// it are **not read**, so some are lost. [`DurableMap::open_strict`] refuses a file like that.
    pub torn_tail_only: bool,
}

struct Log {
    needs_reopen: bool,
    needs_parent_sync: bool,
    file: File,
    path: PathBuf,
    sync: bool,
    /// Records in the file, whole ones.
    records: u64,
}

/// A transactional map that is kept in a file. See the module docs above.
pub struct DurableMap<K, V> {
    map: TMap<K, V>,
    log: Mutex<Log>,
    recovery: Recovery,
}

impl<K, V> std::fmt::Debug for DurableMap<K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DurableMap").finish_non_exhaustive()
    }
}

impl<K, V> DurableMap<K, V>
where
    K: Persist + Hash + Eq + Clone + Send + Sync + 'static,
    V: Persist + Clone + Send + Sync + 'static,
{
    /// The map kept in the file at `path`: what the file holds is read, and a file that is not there is made. With `sync` every write is flushed to the
    /// disk before it returns.
    ///
    /// # Errors
    ///
    /// The file could not be read, cut back to its last whole record, or opened for writing.
    pub fn open(path: impl AsRef<Path>, sync: bool) -> io::Result<Self> {
        Self::open_with(path.as_ref(), sync, false)
    }

    /// [`open`](Self::open), except that a file with **damage** in it is refused (`InvalidData`) and left as it is, for a person to look at, instead of being cut
    /// back. The end of a record that was being written when the process died is not damage: it is cut, as `open` does. Use it where losing entries without
    /// being told is worse than not starting.
    ///
    /// # Errors
    ///
    /// Those of [`open`](Self::open), and `InvalidData` for a damaged file.
    pub fn open_strict(path: impl AsRef<Path>, sync: bool) -> io::Result<Self> {
        Self::open_with(path.as_ref(), sync, true)
    }

    fn open_with(path: &Path, sync: bool, strict: bool) -> io::Result<Self> {
        Self::open_with_repair_sync(path, sync, strict, File::sync_all, sync_parent)
    }

    fn open_with_repair_sync(
        path: &Path,
        sync: bool,
        strict: bool,
        sync_copy: impl FnOnce(&File) -> io::Result<()>,
        sync_copy_parent: impl FnOnce(&Path) -> io::Result<()>,
    ) -> io::Result<Self> {
        let path = path.to_path_buf();
        let mut bytes = Vec::new();
        match File::open(&path) {
            Ok(mut f) => {
                f.read_to_end(&mut bytes)?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let Replayed {
            map: entries,
            records,
            whole,
            torn,
        } = replay::<K, V>(&bytes);
        let dropped = bytes.len() - whole;
        let recovery = Recovery {
            records,
            dropped_bytes: dropped as u64,
            torn_tail_only: dropped == 0 || torn,
        };
        if strict && !recovery.torn_tail_only {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "{}: damaged after {records} records ({dropped} bytes cannot be read): entries behind it would be lost",
                    path.display()
                ),
            ));
        }
        if dropped > 0 && !torn {
            // damage: what is cut is kept beside the file, so that a person can still read what the map no longer holds
            let mut aside = path.clone().into_os_string();
            aside.push(format!(
                ".damaged-{}",
                std::time::UNIX_EPOCH.elapsed().map_or(0, |d| d.as_nanos())
            ));
            // never over a copy kept earlier: two damaged ends in one instant are an error, not one lost
            let mut copy = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&aside)?;
            copy.write_all(&bytes[whole..])?;
            sync_copy(&copy)?;
            sync_copy_parent(Path::new(&aside))?;
        }
        if dropped > 0 {
            // a torn or damaged end: cut it off, or what is written next would hide behind it. Through a handle of its own: on Windows a file opened to append
            // to has no right to be shortened.
            let repair = OpenOptions::new().write(true).open(&path)?;
            repair.set_len(whole as u64)?;
            repair.sync_all()?;
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        if sync {
            sync_parent(&path)?;
        }
        let map = TMap::new();
        atomically_blocking(|tx| {
            for (k, v) in &entries {
                map.insert(tx, k.clone(), v.clone())?;
            }
            Ok(())
        });
        Ok(Self {
            map,
            log: Mutex::new(Log {
                needs_reopen: false,
                needs_parent_sync: false,
                file,
                path,
                sync,
                records,
            }),
            recovery,
        })
    }

    /// What opening found: how many records were read and whether anything was cut off, and whether that was only a crash's torn end or damage. Check
    /// `torn_tail_only` after [`open`](Self::open) wherever a lost entry would matter.
    #[must_use]
    pub fn recovery(&self) -> Recovery {
        self.recovery
    }

    fn log(&self) -> MutexGuard<'_, Log> {
        // a writer that panicked left at worst a torn record, which reading cuts off
        self.log.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(log: &mut Log, bytes: &[u8]) -> io::Result<()> {
        if log.needs_reopen {
            return Err(io::Error::other(
                "reopen durable map after an unconfirmed write",
            ));
        }
        if log.needs_parent_sync {
            sync_parent(&log.path)?;
            log.needs_parent_sync = false;
        }
        let result = log.file.write_all(bytes).and_then(|()| {
            if log.sync {
                log.file.sync_data()
            } else {
                Ok(())
            }
        });
        if let Err(error) = result {
            log.needs_reopen = true;
            return Err(error);
        }
        log.records += 1;
        Ok(())
    }

    /// Set `key` to `value`; what it was. The record is on file before the map changes: when this fails, nothing changed.
    ///
    /// # Errors
    ///
    /// The record could not be written (or is too large).
    pub fn insert(&self, key: K, value: V) -> io::Result<Option<V>> {
        let bytes = record(PUT, &key.to_bytes(), &value.to_bytes())?;
        let mut log = self.log();
        Self::write(&mut log, &bytes)?;
        let old = atomically_blocking(|tx| self.map.insert(tx, key.clone(), value.clone()));
        // the write took effect: a compaction that fails now is tried again at the next one, it is not this write's error
        let _ = self.maybe_compact(&mut log);
        Ok(old)
    }

    /// Remove `key`; what it was. Nothing is written when it was not there.
    ///
    /// # Errors
    ///
    /// The record could not be written.
    pub fn remove(&self, key: &K) -> io::Result<Option<V>> {
        let mut log = self.log();
        // writers go one at a time (this lock), so what is there now is there when the record is written
        if !atomically_blocking(|tx| self.map.contains_key(tx, key)) {
            return Ok(None);
        }
        let bytes = record(DELETE, &key.to_bytes(), &[])?;
        Self::write(&mut log, &bytes)?;
        let old = atomically_blocking(|tx| self.map.remove(tx, key));
        // the write took effect: a compaction that fails now is tried again at the next one, it is not this write's error
        let _ = self.maybe_compact(&mut log);
        Ok(old)
    }

    /// The value for `key`.
    #[must_use]
    pub fn get(&self, key: &K) -> Option<V> {
        atomically_blocking(|tx| self.map.get(tx, key))
    }

    /// Every entry, taken together at one moment.
    #[must_use]
    pub fn entries(&self) -> Vec<(K, V)> {
        atomically_blocking(|tx| self.map.entries(tx))
    }

    /// How many entries.
    #[must_use]
    pub fn len(&self) -> usize {
        atomically_blocking(|tx| self.map.len(tx))
    }

    /// Whether there are none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// [`get`](Self::get) inside a transaction, to read it together with other variables at one moment.
    ///
    /// # Errors
    ///
    /// An `Abort` to pass on with `?`.
    pub fn get_in(&self, tx: &mut Tx, key: &K) -> Stm<Option<V>> {
        self.map.get(tx, key)
    }

    /// [`entries`](Self::entries) inside a transaction.
    ///
    /// # Errors
    ///
    /// An `Abort` to pass on with `?`.
    pub fn entries_in(&self, tx: &mut Tx) -> Stm<Vec<(K, V)>> {
        self.map.entries(tx)
    }

    /// Records in the file now (the entries, and what was changed since the last compaction).
    #[must_use]
    pub fn log_records(&self) -> u64 {
        self.log().records
    }

    /// Write the file anew with one record per entry, and put it in place of the old one. A crash in the middle leaves the old file or the new one.
    ///
    /// # Errors
    ///
    /// The replacement could not be written, installed or synced. If the rename succeeded, later appends use the replacement and retry the parent sync.
    pub fn compact(&self) -> io::Result<()> {
        let mut log = self.log();
        self.compact_locked(&mut log)
    }

    fn maybe_compact(&self, log: &mut Log) -> io::Result<()> {
        if log.records > COMPACT_MIN {
            let live = atomically_blocking(|tx| self.map.len(tx)) as u64;
            if log.records > COMPACT_RATIO * live.max(1) {
                return self.compact_locked(log);
            }
        }
        Ok(())
    }

    fn compact_locked(&self, log: &mut Log) -> io::Result<()> {
        if log.needs_reopen {
            return Err(io::Error::other(
                "reopen durable map after an unconfirmed write",
            ));
        }
        let entries = atomically_blocking(|tx| self.map.entries(tx));
        let mut bytes = Vec::new();
        for (k, v) in &entries {
            bytes.extend(record(PUT, &k.to_bytes(), &v.to_bytes())?);
        }
        let tmp = log.path.with_extension("compacting");
        // the handle that writes the new file is the one kept: it follows the file through the rename, so there is no moment when the log
        // is a file nobody can find
        let mut out = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .append(false)
            .open(&tmp)?;
        out.write_all(&bytes)?;
        out.sync_all()?;
        drop(out);
        let new = OpenOptions::new().append(true).open(&tmp)?;
        fs::rename(&tmp, &log.path)?;
        // Rename already happened, even if persisting its directory entry now fails.
        log.file = new;
        log.records = entries.len() as u64;
        log.needs_parent_sync = true;
        sync_parent(&log.path)?;
        log.needs_parent_sync = false;
        Ok(())
    }
}

/// Persist a replacement's directory entry where directory fsync is supported.
pub(crate) fn sync_parent(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let dir = path
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        File::open(dir)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{CRC, PUT, checksum, crc32c, frame_len};

    #[test]
    fn record_bounds_respect_32_bit_address_space() {
        let max = u64::from(u32::MAX);
        assert_eq!(
            super::record_bounds(0, 0xffff_fff7, max),
            Some((4, 0xffff_fffb, max))
        );
        assert_eq!(super::record_bounds(0, 0xffff_fffb, max), None);
        assert_eq!(super::record_bounds(u64::MAX - 2, 0, u64::MAX), None);
        let replayed = super::replay::<String, String>(&0xffff_fffbu32.to_le_bytes());
        assert_eq!((replayed.whole, replayed.torn), (0, true));
    }

    #[test]
    fn damaged_sidecar_sync_failures_leave_original_intact() {
        use super::{DurableMap, record};
        use std::{cell::RefCell, fs, io};
        let dir = std::env::temp_dir().join(format!("church-damage-sync-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("directory");
        let path = dir.join("map");
        let mut bytes = record(PUT, b"key", b"value").expect("record");
        bytes[6] ^= 1;
        for fail_file in [true, false] {
            fs::write(&path, &bytes).expect("damaged original");
            let calls = RefCell::new(Vec::new());
            let result = DurableMap::<String, String>::open_with_repair_sync(
                &path,
                false,
                false,
                |file| {
                    calls.borrow_mut().push("file");
                    assert_eq!(fs::read(&path).expect("original"), bytes);
                    if fail_file {
                        Err(io::Error::other("file sync"))
                    } else {
                        file.sync_all()
                    }
                },
                |sidecar| {
                    calls.borrow_mut().push("dir");
                    assert_eq!(fs::read(&path).expect("original"), bytes);
                    assert_eq!(fs::read(sidecar).expect("sidecar"), bytes);
                    Err(io::Error::other("directory sync"))
                },
            );
            assert!(result.is_err());
            assert_eq!(fs::read(&path).expect("original intact"), bytes);
            assert_eq!(
                *calls.borrow(),
                if fail_file {
                    vec!["file"]
                } else {
                    vec!["file", "dir"]
                }
            );
        }
        fs::remove_dir_all(dir).expect("cleanup");
    }

    /// The checksum is part of the file format: a value that changes makes every file written before unreadable.
    #[test]
    fn the_checksum_is_the_fnv_1a_of_the_bytes_and_never_a_constant() {
        assert_eq!(checksum(b""), 0x811c_9dc5);
        assert_eq!(checksum(b"a"), 0xe40c_292c);
        assert_eq!(checksum(b"foobar"), 0xbf9c_f968);
        assert_ne!(checksum(b"ab"), checksum(b"ba"));
    }

    /// A body whose kind byte has the flag is checked with CRC32C (the standard one: its check value for "123456789"); one without it is the earlier format and
    /// is checked with FNV-1a, as every file written before the flag was.
    #[test]
    fn new_records_are_checked_with_crc32c_and_the_earlier_ones_with_fnv_1a() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        let new = [PUT | CRC, 1, 0, 0, 0, b'k'];
        assert_eq!(checksum(&new), crc32c(&new));
        assert_ne!(checksum(&new), super::fnv1a(&new));
        let old = [PUT, 1, 0, 0, 0, b'k'];
        assert_eq!(checksum(&old), super::fnv1a(&old));
    }

    /// What is written now carries the flag and the CRC32C of its body.
    #[test]
    fn a_record_is_written_with_the_flag_and_its_crc32c() {
        let out = super::record(PUT, b"k", b"v").unwrap();
        let body = &out[4..out.len() - 4];
        assert_eq!(body[0], PUT | CRC);
        let sum = u32::from_le_bytes(out[out.len() - 4..].try_into().unwrap());
        assert_eq!(sum, crc32c(body));
    }

    /// A record past 4 GiB cannot be framed, so nothing reaches the file. Tested on the length alone, since a real record of that size would
    /// take 4 GiB of memory. `record` currently builds the body before checking its total length.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn a_length_past_u32_is_a_clear_error_and_the_largest_still_fits() {
        let err = frame_len(u32::MAX as usize + 1).expect_err("refused");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(err.to_string().starts_with("a record too large"), "{err}");
        assert_eq!(
            frame_len(u32::MAX as usize).expect("fits"),
            u32::MAX.to_le_bytes()
        );
    }
}
