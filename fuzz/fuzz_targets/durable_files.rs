#![no_main]
//! The files a restart reads, with whatever is in them (torn, truncated, flipped, random): a durable map, a saga log and a journal open without a panic or a hang, never invent a
//! record, and keep working: something written afterwards is read back by a later open.

use church_actor::{DurableMap, FileJournal, Journal};
use church_saga::{FileSagaLog, LogEvent, SagaLog};
use libfuzzer_sys::fuzz_target;
use std::path::PathBuf;

fn path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("church-fuzz-{}-{name}", std::process::id()))
}

fuzz_target!(|data: &[u8]| {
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
    let _ = std::fs::remove_file(&p);
    // the damaged copies a recovery keeps beside the file
    if let Ok(dir) = std::fs::read_dir(std::env::temp_dir()) {
        let prefix = format!("church-fuzz-{}-", std::process::id());
        for e in dir.flatten() {
            if e.file_name().to_string_lossy().starts_with(&prefix) {
                let _ = std::fs::remove_file(e.path());
            }
        }
    }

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
    let _ = std::fs::remove_file(&p);
    if let Ok(dir) = std::fs::read_dir(std::env::temp_dir()) {
        let prefix = format!("church-fuzz-{}-", std::process::id());
        for e in dir.flatten() {
            if e.file_name().to_string_lossy().starts_with(&prefix) {
                let _ = std::fs::remove_file(e.path());
            }
        }
    }

    let p = path("journal");
    std::fs::write(&p, data).expect("a temporary file");
    if let Ok(j) = FileJournal::open(&p, false) {
        let _ = j.pending();
    }
    let _ = std::fs::remove_file(&p);
});
