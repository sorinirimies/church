#![no_main]
//! The files a restart reads, with whatever is in them (torn, truncated, flipped, random): a durable map, a saga log and a journal open without a panic or a hang, never invent a
//! record, and keep working: something written afterwards is read back by a later open.

use church_actor::{DurableMap, FileJournal, Journal};
use church_saga::{FileSagaLog, LogEvent, SagaLog};
use libfuzzer_sys::fuzz_target;
use std::path::PathBuf;
use std::sync::OnceLock;

/// One directory for the whole process, in RAM when the machine has it (`/dev/shm`): an input costs a few small writes, not disk syncs, and what a recovery keeps beside a
/// file (the `.damaged-` copies) lands in it too, so emptying it is the whole clean-up.
///
/// A fuzzer is stopped, not asked to leave, so its directory stays behind: the next process removes those of processes that are gone.
fn dir() -> &'static PathBuf {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let base = if std::path::Path::new("/dev/shm").is_dir() {
            PathBuf::from("/dev/shm")
        } else {
            std::env::temp_dir()
        };
        sweep(&base);
        let d = base.join(format!("{PREFIX}{}", std::process::id()));
        std::fs::create_dir_all(&d).expect("a temporary directory");
        d
    })
}

const PREFIX: &str = "church-fuzz-";

/// Remove the directories left by fuzz processes that no longer run. Only where `/proc` says which processes do (Linux); a directory of a process that
/// is alive (another fuzz job beside this one) is not touched.
fn sweep(base: &std::path::Path) {
    let proc = std::path::Path::new("/proc");
    if !proc.join("self").exists() {
        return;
    }
    let Ok(entries) = std::fs::read_dir(base) else {
        return;
    };
    for e in entries.flatten() {
        let name = e.file_name();
        let pid = name
            .to_str()
            .and_then(|n| n.strip_prefix(PREFIX))
            .and_then(|p| p.parse::<u32>().ok());
        if let Some(pid) = pid
            && !proc.join(pid.to_string()).exists()
        {
            let _ = std::fs::remove_dir_all(e.path());
        }
    }
}

fn path(name: &str) -> PathBuf {
    dir().join(name)
}

fn empty() {
    if let Ok(entries) = std::fs::read_dir(dir()) {
        entries.flatten().for_each(|e| {
            let _ = std::fs::remove_file(e.path());
        });
    }
}

fuzz_target!(|data: &[u8]| {
    empty();
    let p = path("map");
    std::fs::write(&p, data).expect("a temporary file");
    if let Ok(map) = DurableMap::<String, String>::open(&p, false) {
        let before = map.len();
        let _ = map.entries();
        map.insert("probe".into(), "value".into()).expect("a write");
        assert_eq!(map.get(&"probe".to_string()), Some("value".to_string()));
        drop(map);
        let again =
            DurableMap::<String, String>::open(&p, false).expect("a file this crate wrote opens");
        assert_eq!(
            again.get(&"probe".to_string()),
            Some("value".to_string()),
            "a write was lost across a reopen"
        );
        assert!(again.len() >= before.min(1));
    }
    let _ = DurableMap::<String, String>::open_strict(&p, false);
    empty();

    let p = path("saga");
    std::fs::write(&p, data).expect("a temporary file");
    if let Ok(log) = FileSagaLog::open(&p, false) {
        let _ = log.read("run");
        log.append(
            "run",
            &LogEvent::Done {
                step: "probe".into(),
                output: vec![1, 2, 3],
            },
        )
        .expect("a write");
        let seen = log.read("run").expect("readable");
        assert!(
            seen.contains(&LogEvent::Done {
                step: "probe".into(),
                output: vec![1, 2, 3]
            }),
            "an appended event was not read back"
        );
        log.append(
            "compressible",
            &LogEvent::Done {
                step: "repeat".into(),
                output: vec![data.first().copied().unwrap_or(0); 1024],
            },
        )
        .expect("seed compressible record");
        let runs = log.recorded_runs().expect("indexed runs");
        let expected: Vec<_> = runs
            .iter()
            .map(|run| log.read(run).expect("run history"))
            .collect();
        assert!(log.compact().expect("compact") > 0);
        assert_eq!(log.recorded_runs().expect("compacted runs"), runs);
        drop(log);
        let log = FileSagaLog::open(&p, false).expect("reopen compacted log");
        assert_eq!(log.recorded_runs().expect("reopened runs"), runs);
        for (run, events) in runs.iter().zip(expected) {
            assert_eq!(log.read(run).expect("reopened history"), events);
        }
    }
    empty();

    let p = path("journal");
    // A checksum-valid unknown kind is always the first record. Recovery must report it even if the suffix is torn.
    let body = [0x7F; 9]; // no CRC flag on the kind: the earlier format, checked with FNV-1a
    let sum = body.iter().fold(0x811c_9dc5u32, |hash, b| {
        (hash ^ u32::from(*b)).wrapping_mul(0x0100_0193)
    });
    let mut bytes = 9u32.to_le_bytes().to_vec();
    bytes.extend_from_slice(&body);
    bytes.extend_from_slice(&sum.to_le_bytes());
    bytes.extend_from_slice(data);
    std::fs::write(&p, bytes).expect("a temporary file");
    if let Ok(j) = FileJournal::open(&p, false) {
        assert!(j.skipped_on_open() > 0);
        let _ = j.pending();
    }
    empty();
});
