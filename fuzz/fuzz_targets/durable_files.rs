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
fn dir() -> &'static PathBuf {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let base = if std::path::Path::new("/dev/shm").is_dir() {
            PathBuf::from("/dev/shm")
        } else {
            std::env::temp_dir()
        };
        let d = base.join(format!("church-fuzz-{}", std::process::id()));
        std::fs::create_dir_all(&d).expect("a temporary directory");
        d
    })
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
    }
    empty();

    let p = path("journal");
    std::fs::write(&p, data).expect("a temporary file");
    if let Ok(j) = FileJournal::open(&p, false) {
        let _ = j.pending();
    }
    empty();
});
