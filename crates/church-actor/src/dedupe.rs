//! Where the receiver's memory of what it has seen is kept across a restart, so that a message that was handed to an actor and acknowledged is not handed over again
//! when its sender, which never heard the acknowledgement, sends it once more to a node that has restarted since.
//!
//! The order is **record, then acknowledge**: after a frame is taken, [`Node`](crate::Node) saves the changed memory *before* the acknowledgement is sent. A crash after the
//! acknowledgement therefore finds the message recorded. A crash between the actor getting the message and the record being saved still delivers it twice (the sender
//! got no acknowledgement and sends again): this **narrows** the duplicates to that moment, it cannot remove them (handing over and recording are two steps), so handlers
//! stay idempotent. If the save returns an error, the node counts it and acknowledges anyway; a crash can then lose the receiver's memory even after the ACK.
//!
//! It costs a save per changed frame: a file with a flush each. Use it where messages are few and each matters; the memory is bounded by `dedupe_window` and
//! `max_senders`. Snapshot stores write all of it; stores implementing sender updates write only the state of the changed sender.

/// Somewhere to keep the receiver's memory between runs. Synchronous: a file, a flash page, a key-value entry.
pub trait DedupeStore: Send + Sync {
    /// What was saved last, or `None` when nothing was yet.
    ///
    /// # Errors
    ///
    /// The store could not be read; what it says.
    fn load(&self) -> Result<Option<Vec<u8>>, String>;

    /// Replace what is saved. When this returns `Ok` it must not be lost (flushed).
    ///
    /// # Errors
    ///
    /// The store could not be written; what it says.
    fn save(&self, state: &[u8]) -> Result<(), String>;

    /// Whether this store implements [`Self::save_sender`]. Defaults to full replacement.
    fn supports_sender_updates(&self) -> bool {
        false
    }

    /// Durably replace one sender's record with this single-sender snapshot, retaining other records.
    /// A store that opts in must include all sender records in its next `load`, or override `visit_snapshots` to stream them.
    ///
    /// # Errors
    /// This store does not implement sender updates, or the write could not be confirmed.
    fn save_sender(&self, _sender: &crate::NodeId, _snapshot: &[u8]) -> Result<(), String> {
        Err("sender updates not supported".into())
    }

    /// Visit stored snapshots on startup, using one full snapshot by default. An incremental store can stream single-sender snapshots instead.
    ///
    /// # Errors
    /// The store could not finish loading. Snapshots already visited may be retained by the receiver.
    fn visit_snapshots(&self, visit: &mut dyn FnMut(&[u8])) -> Result<(), String> {
        if let Some(snapshot) = self.load()? {
            visit(&snapshot);
        }
        Ok(())
    }
}

/// A durable, bounded per-sender dedupe log. Use one open store per file and one receiving node per store.
/// The limit should match the node's `max_senders`. Existing sender records are replaced independently;
/// obsolete records are compacted by the backing durable map. Start with a new file, not a `FileDedupeStore` snapshot.
/// Use through a node's `dedupe_store`: full replacement via [`DedupeStore::save`] is not supported.
#[derive(Debug)]
pub struct IncrementalDedupeStore {
    map: crate::DurableMap<String, Vec<u8>>,
    max_senders: usize,
    writes: std::sync::Mutex<()>,
}

impl IncrementalDedupeStore {
    /// Open a synced store. A torn final record is repaired; other damage is refused.
    /// # Errors
    /// The file cannot be opened, is damaged, or contains more records than the configured limit.
    pub fn open(path: impl AsRef<std::path::Path>, max_senders: usize) -> std::io::Result<Self> {
        let map = crate::DurableMap::open_strict(path, true)?;
        if map.len() > max_senders {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "dedupe store exceeds sender limit",
            ));
        }
        Ok(Self {
            map,
            max_senders,
            writes: std::sync::Mutex::new(()),
        })
    }
}

impl DedupeStore for IncrementalDedupeStore {
    fn load(&self) -> Result<Option<Vec<u8>>, String> {
        let entries = self.map.entries();
        if entries.is_empty() {
            return Ok(None);
        }
        let mut out = b"CDD1".to_vec();
        let count = u32::try_from(entries.len()).map_err(|e| e.to_string())?;
        out.extend_from_slice(&count.to_le_bytes());
        for (sender, snapshot) in entries {
            out.extend_from_slice(sender_record(&sender, &snapshot)?);
        }
        let sum = crate::delivery::checksum(&out);
        out.extend_from_slice(&sum.to_le_bytes());
        Ok(Some(out))
    }

    fn visit_snapshots(&self, visit: &mut dyn FnMut(&[u8])) -> Result<(), String> {
        for (sender, snapshot) in self.map.entries() {
            sender_record(&sender, &snapshot)?;
            visit(&snapshot);
        }
        Ok(())
    }

    fn save(&self, _: &[u8]) -> Result<(), String> {
        Err("incremental dedupe store only supports sender updates".into())
    }

    fn supports_sender_updates(&self) -> bool {
        true
    }

    fn save_sender(&self, sender: &crate::NodeId, snapshot: &[u8]) -> Result<(), String> {
        let name = sender.as_str();
        sender_record(name, snapshot)?;
        let key = name.to_owned();
        let _writer = self
            .writes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.map.len() >= self.max_senders && self.map.get(&key).is_none() {
            return Err("dedupe store sender limit reached".into());
        }
        self.map
            .insert(key, snapshot.to_vec())
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

fn sender_record<'a>(name: &str, snapshot: &'a [u8]) -> Result<&'a [u8], String> {
    let invalid = || "invalid single-sender dedupe snapshot".to_owned();
    let (body, sum) = snapshot.split_last_chunk::<4>().ok_or_else(invalid)?;
    if !body.starts_with(b"CDD1\x01\x00\x00\x00")
        || u32::from_le_bytes(*sum) != crate::delivery::checksum(body)
    {
        return Err(invalid());
    }
    let record = &body[8..];
    let (len, rest) = record.split_first_chunk::<2>().ok_or_else(invalid)?;
    let (sender, fields) = rest
        .split_at_checked(usize::from(u16::from_le_bytes(*len)))
        .ok_or_else(invalid)?;
    let count = fields
        .get(16..20)
        .and_then(|n| <[u8; 4]>::try_from(n).ok())
        .ok_or_else(invalid)?;
    if sender != name.as_bytes()
        || (fields.len() - 20) as u64 != 8 * u64::from(u32::from_le_bytes(count))
    {
        return Err(invalid());
    }
    Ok(record)
}

/// A [`DedupeStore`] in a file: a save writes a new file beside it, flushes it, and renames it over the old, so a crash leaves the old memory or the new, never half.
#[derive(Debug, Clone)]
pub struct FileDedupeStore {
    path: std::path::PathBuf,
}

impl FileDedupeStore {
    /// A store in the file at `path` (made on the first save).
    pub fn new(path: impl Into<std::path::PathBuf>) -> Self {
        Self { path: path.into() }
    }
}

impl DedupeStore for FileDedupeStore {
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
        std::fs::rename(&tmp, &self.path)
            .and_then(|()| crate::durable::sync_parent(&self.path))
            .map_err(|e| e.to_string())
    }
}
