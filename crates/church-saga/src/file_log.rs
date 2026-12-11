//! Logs for [`DurableSaga`](crate::DurableSaga) in memory and in a file (with the `std` feature).

use crate::durable::{LogEvent, SagaLog};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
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

/// FNV-1a: tells a whole record from a torn one (not a defence against someone who can write the file).
fn checksum(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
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
    body.push(kind);
    text(&mut body, run)?;
    text(&mut body, step)?;
    body.extend_from_slice(rest);
    let len =
        u32::try_from(body.len()).map_err(|_| "an event too large for the log".to_string())?;
    let mut out = len.to_le_bytes().to_vec();
    out.extend_from_slice(&body);
    out.extend_from_slice(&checksum(&body).to_le_bytes());
    Ok(out)
}

fn field(bytes: &[u8]) -> Option<(&str, &[u8])> {
    let (len, rest) = bytes.split_first_chunk::<2>()?;
    let (s, rest) = rest.split_at_checked(usize::from(u16::from_le_bytes(*len)))?;
    Some((std::str::from_utf8(s).ok()?, rest))
}

/// What the whole records of `bytes` say, as (run, event). Reading stops at the first record that is not whole (a crash's torn end, or damage).
fn replay(mut bytes: &[u8]) -> Vec<(String, LogEvent)> {
    let mut events = Vec::new();
    while let Some((len, rest)) = bytes.split_first_chunk::<4>() {
        let Some((body, rest)) = rest.split_at_checked(u32::from_le_bytes(*len) as usize) else {
            break;
        };
        let Some((sum, rest)) = rest.split_first_chunk::<4>() else {
            break;
        };
        if u32::from_le_bytes(*sum) != checksum(body) {
            break;
        }
        bytes = rest;
        let parsed = (|| {
            let (kind, rest) = body.split_first()?;
            let (run, rest) = field(rest)?;
            let (step, rest) = field(rest)?;
            let step = step.to_string();
            let event = match *kind {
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
        if let Some(entry) = parsed {
            events.push(entry);
        }
    }
    events
}

/// A [`SagaLog`] in one file, for any number of runs: events are appended, each with a checksum, and a record cut short by a crash is ignored.
/// With `sync` every event is flushed to the disk before the saga goes on (it survives a power cut, and costs a flush per step); without, it survives the
/// process dying but possibly not the machine. The file only grows: start a new file for a new period of runs.
#[derive(Debug)]
pub struct FileSagaLog {
    path: PathBuf,
    file: Mutex<File>,
    sync: bool,
}

impl FileSagaLog {
    /// Open the log at `path`, creating it when it is not there.
    ///
    /// # Errors
    ///
    /// The file could not be opened.
    pub fn open(path: impl AsRef<Path>, sync: bool) -> std::io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self {
            path,
            file: Mutex::new(file),
            sync,
        })
    }
}

impl SagaLog for FileSagaLog {
    fn append(&self, run: &str, event: &LogEvent) -> Result<(), String> {
        let bytes = encode(run, event)?;
        let mut file = self.file.lock().unwrap_or_else(PoisonError::into_inner);
        file.write_all(&bytes).map_err(|e| e.to_string())?;
        if self.sync {
            file.sync_data().map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    fn read(&self, run: &str) -> Result<Vec<LogEvent>, String> {
        // with the file held: not while a record is half written
        let _held = self.file.lock().unwrap_or_else(PoisonError::into_inner);
        let mut bytes = Vec::new();
        File::open(&self.path)
            .and_then(|mut f| f.read_to_end(&mut bytes))
            .map_err(|e| e.to_string())?;
        Ok(replay(&bytes)
            .into_iter()
            .filter(|(r, _)| r == run)
            .map(|(_, e)| e)
            .collect())
    }
}
