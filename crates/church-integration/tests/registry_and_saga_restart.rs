//! A coordinator's two files after a power cut: the registry of peers (`DurableMap`) and the log of the enrolments in progress (`FileSagaLog`). The cut comes at each
//! event of an enrolment, and both files are torn at the end as a cut in the middle of a write leaves them. Both are reopened, the enrolment is resumed, and they agree:
//! a peer is in the registry exactly when its enrolment completed, and one that failed leaves nothing behind.

use church_actor::DurableMap;
use church_saga::{DurableSaga, FileSagaLog, LogEvent, SagaLog};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp(name: &str) -> Dir {
    let dir = std::env::temp_dir().join(format!("church-restart-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a directory");
    Dir(dir)
}

type Registry = DurableMap<String, String>;

/// The two files of the coordinator.
struct Disk {
    dir: Dir,
}

impl Disk {
    fn registry(&self) -> PathBuf {
        self.dir.0.join("peers.log")
    }
    fn sagas(&self) -> PathBuf {
        self.dir.0.join("sagas.log")
    }
    /// What a power cut in the middle of a write leaves at the end of a file.
    fn tear(&self) {
        for path in [self.registry(), self.sagas()] {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(path)
                .expect("a file");
            f.write_all(&[200, 0, 0, 0, 1, 2, 3]).expect("written");
        }
    }
}

/// What the coordinator does in a life: the registry, the announcements it made (a side effect that cannot be undone and cannot be repeated for free), and
/// whether the process is dead.
#[derive(Clone)]
struct Life {
    registry: Arc<Registry>,
    announced: Arc<AtomicU32>,
    dead: Arc<AtomicBool>,
    activation_fails: bool,
}

impl Life {
    async fn alive(&self) {
        if self.dead.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
    }

    /// The enrolment of `peer`: allocate an address in the registry, announce it, activate. `n` is the address number.
    fn enrol(&self, log: Arc<dyn SagaLog>) -> DurableSaga<'static, u32, u32, String> {
        let (l1, l1u, l2, l2u, l3, l3u) = (
            self.clone(),
            self.clone(),
            self.clone(),
            self.clone(),
            self.clone(),
            self.clone(),
        );
        DurableSaga::start(
            "enrol-peer-9",
            log,
            "allocate",
            move |n: u32| async move {
                l1.alive().await;
                l1.registry
                    .insert("peer-9".into(), format!("10.0.0.{n}"))
                    .map_err(|e| e.to_string())?;
                Ok(n)
            },
            move |_: u32| async move {
                l1u.alive().await;
                l1u.registry
                    .remove(&"peer-9".to_string())
                    .map_err(|e| e.to_string())?;
                Ok(())
            },
        )
        .expect("a readable log")
        .then(
            "announce",
            move |n: u32| async move {
                l2.alive().await;
                l2.announced.fetch_add(1, Ordering::SeqCst);
                Ok(n)
            },
            move |_: u32| async move {
                l2u.alive().await;
                // an announcement is not taken back: the compensation is another one
                l2u.announced.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        )
        .then(
            "activate",
            move |n: u32| async move {
                l3.alive().await;
                if l3.activation_fails {
                    return Err("the peer did not answer".to_string());
                }
                l3.registry
                    .insert("peer-9/state".into(), "active".into())
                    .map_err(|e| e.to_string())?;
                Ok(n)
            },
            move |_: u32| async move {
                l3u.alive().await;
                l3u.registry
                    .remove(&"peer-9/state".to_string())
                    .map_err(|e| e.to_string())?;
                Ok(())
            },
        )
    }
}

struct CrashingLog {
    inner: Arc<FileSagaLog>,
    appends: AtomicU32,
    crash_at: u32,
    before_write: bool,
    dead: Arc<AtomicBool>,
}

impl SagaLog for CrashingLog {
    fn append(&self, run: &str, event: &LogEvent) -> Result<(), String> {
        if self.dead.load(Ordering::SeqCst) {
            return Err("the process is dead".into());
        }
        if self.appends.fetch_add(1, Ordering::SeqCst) == self.crash_at {
            self.dead.store(true, Ordering::SeqCst);
            if self.before_write {
                return Err("the process died before the write".into());
            }
        }
        self.inner.append(run, event)
    }
    fn read(&self, run: &str) -> Result<Vec<LogEvent>, String> {
        self.inner.read(run)
    }
}

fn state(registry: &Registry) -> Vec<(String, String)> {
    let mut e = registry.entries();
    e.sort();
    e
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_power_cut_at_every_event_of_an_enrolment_leaves_the_registry_and_the_saga_log_in_agreement()
 {
    for activation_fails in [false, true] {
        for before_write in [false, true] {
            for crash_at in 0..6u32 {
                let what = format!(
                    "fails {activation_fails}, before_write {before_write}, cut at {crash_at}"
                );
                let disk = Disk {
                    dir: temp(&format!("{activation_fails}-{before_write}-{crash_at}")),
                };
                let announced = Arc::new(AtomicU32::new(0));

                // life one, on files that are cut off
                {
                    let registry = Arc::new(Registry::open(disk.registry(), true).expect("opened"));
                    let dead = Arc::new(AtomicBool::new(false));
                    let log: Arc<dyn SagaLog> = Arc::new(CrashingLog {
                        inner: Arc::new(FileSagaLog::open(disk.sagas(), true).expect("opened")),
                        appends: AtomicU32::new(0),
                        crash_at,
                        before_write,
                        dead: Arc::clone(&dead),
                    });
                    let life = Life {
                        registry,
                        announced: Arc::clone(&announced),
                        dead,
                        activation_fails,
                    };
                    let run = tokio::spawn(life.enrol(log).run(9));
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    run.abort();
                    let _ = run.await;
                }
                disk.tear();

                // life two: both files reopened, the enrolment resumed
                let registry =
                    Arc::new(Registry::open(disk.registry(), true).expect("a torn end is opened"));
                assert!(
                    registry.recovery().torn_tail_only,
                    "the cut is a crash's, not damage ({what})"
                );
                let log: Arc<dyn SagaLog> =
                    Arc::new(FileSagaLog::open(disk.sagas(), true).expect("opened"));
                let life = Life {
                    registry: Arc::clone(&registry),
                    announced: Arc::clone(&announced),
                    dead: Arc::default(),
                    activation_fails,
                };
                let outcome = life.enrol(Arc::clone(&log)).run(9).await.expect("resumes");

                if activation_fails {
                    assert_eq!(outcome.failure().expect("fails").step, "activate", "{what}");
                    assert!(
                        state(&registry).is_empty(),
                        "a failed enrolment leaves nothing in the registry ({what}): {:?}",
                        state(&registry)
                    );
                } else {
                    assert!(outcome.is_success(), "{what}: {outcome:?}");
                    assert_eq!(
                        state(&registry),
                        [
                            ("peer-9".to_string(), "10.0.0.9".to_string()),
                            ("peer-9/state".to_string(), "active".to_string())
                        ],
                        "{what}"
                    );
                }
                let done = announced.load(Ordering::SeqCst);

                // a third life, from the files alone: the same registry, and a finished enrolment does nothing
                drop(life);
                drop(registry);
                let registry = Arc::new(Registry::open(disk.registry(), true).expect("opened"));
                let before = state(&registry);
                let third = Life {
                    registry: Arc::clone(&registry),
                    announced: Arc::clone(&announced),
                    dead: Arc::default(),
                    activation_fails,
                };
                let log: Arc<dyn SagaLog> =
                    Arc::new(FileSagaLog::open(disk.sagas(), true).expect("opened"));
                let again = third.enrol(log).run(9).await.expect("resumes");
                assert_eq!(again.is_success(), outcome.is_success(), "{what}");
                assert_eq!(
                    state(&registry),
                    before,
                    "a finished enrolment changes nothing ({what})"
                );
                assert_eq!(
                    announced.load(Ordering::SeqCst),
                    done,
                    "and announces nothing ({what})"
                );
                assert_eq!(
                    registry.recovery().dropped_bytes,
                    0,
                    "the second life cut the torn end for good ({what})"
                );
            }
        }
    }
}
