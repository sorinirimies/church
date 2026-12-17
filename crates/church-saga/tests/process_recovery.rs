//! Kill a real runner at each persisted event, tear its log, and resume it in a new process.
#![cfg(feature = "std")]

use church_saga::{DurableSaga, FileSagaLog, LogEvent, SagaLog};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

struct PausingLog {
    inner: FileSagaLog,
    marker: PathBuf,
    stop_at: usize,
    count: AtomicUsize,
}

impl SagaLog for PausingLog {
    fn append(&self, run: &str, event: &LogEvent) -> Result<(), String> {
        self.inner.append(run, event)?;
        if self.count.fetch_add(1, Ordering::SeqCst) + 1 == self.stop_at {
            std::fs::write(&self.marker, b"persisted").expect("signal parent");
            loop {
                std::thread::park();
            }
        }
        Ok(())
    }

    fn read(&self, run: &str) -> Result<Vec<LogEvent>, String> {
        self.inner.read(run)
    }
}

fn note(path: &Path, event: &str) {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .expect("open effects");
    writeln!(file, "{event}").expect("write effect");
    file.sync_all().expect("sync effect");
}

async fn run(dir: &Path, stop_at: usize) {
    let log: Arc<dyn SagaLog> = Arc::new(PausingLog {
        inner: FileSagaLog::open(dir.join("saga.log"), true).expect("open log"),
        marker: dir.join("paused"),
        stop_at,
        count: AtomicUsize::new(0),
    });
    let effects = dir.join("effects");
    let (a, au, b, bu, c) = (
        effects.clone(),
        effects.clone(),
        effects.clone(),
        effects.clone(),
        effects,
    );
    let saga = DurableSaga::start(
        "order",
        log,
        "reserve",
        move |n: u32| async move {
            note(&a, "reserve");
            Ok::<_, String>(n + 1)
        },
        move |_: u32| async move {
            note(&au, "undo reserve");
            Ok(())
        },
    )
    .expect("start")
    .then(
        "charge",
        move |n| async move {
            note(&b, "charge");
            Ok(n + 1)
        },
        move |_: u32| async move {
            note(&bu, "undo charge");
            Ok(())
        },
    )
    .then(
        "ship",
        move |_: u32| async move {
            note(&c, "ship");
            Err::<u32, _>("unavailable".to_string())
        },
        |_: u32| async move { Ok(()) },
    );
    let result = saga.run(0).await.expect("run");
    assert!(result.result.is_err());
}

#[test]
fn subprocess_runner() {
    let Ok(dir) = std::env::var("CHURCH_SAGA_PROCESS_DIR") else {
        return;
    };
    let stop = std::env::var("CHURCH_SAGA_PROCESS_STOP")
        .expect("stop")
        .parse()
        .expect("number");
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime")
        .block_on(run(Path::new(&dir), stop));
}

#[test]
fn killed_at_each_synced_event_then_torn_log_resumes_once_in_reverse_order() {
    let root = std::env::temp_dir().join(format!("church-saga-process-{}", std::process::id()));
    std::fs::create_dir_all(&root).expect("temp dir");
    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(root.clone());
    for stop in 1..=5 {
        let dir = root.join(stop.to_string());
        std::fs::create_dir(&dir).expect("case dir");
        let mut child = Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", "subprocess_runner", "--nocapture"])
            .env("CHURCH_SAGA_PROCESS_DIR", &dir)
            .env("CHURCH_SAGA_PROCESS_STOP", stop.to_string())
            .stdout(Stdio::null())
            .spawn()
            .expect("spawn child");
        let deadline = Instant::now() + Duration::from_secs(20);
        while !dir.join("paused").exists() {
            if child.try_wait().expect("child status").is_some() || Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("child failed to reach event {stop}");
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        child.kill().expect("kill at event");
        child.wait().expect("reap child");
        let mut log = std::fs::OpenOptions::new()
            .append(true)
            .open(dir.join("saga.log"))
            .expect("log");
        log.write_all(&[40, 0, 0, 0, 1, 2]).expect("torn record");
        log.sync_all().expect("sync torn tail");
        drop(log);
        let mut resumed = Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", "subprocess_runner", "--nocapture"])
            .env("CHURCH_SAGA_PROCESS_DIR", &dir)
            .env("CHURCH_SAGA_PROCESS_STOP", "0")
            .stdout(Stdio::null())
            .spawn()
            .expect("resume child");
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = resumed.try_wait().expect("resumed status") {
                assert!(status.success(), "resume after event {stop}");
                break;
            }
            if Instant::now() >= deadline {
                let _ = resumed.kill();
                let _ = resumed.wait();
                panic!("resuming event {stop} timed out");
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        let effects = std::fs::read_to_string(dir.join("effects")).expect("effects");
        assert_eq!(
            effects.lines().collect::<Vec<_>>(),
            ["reserve", "charge", "ship", "undo charge", "undo reserve"],
            "event {stop}"
        );
    }
}
