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
