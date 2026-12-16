//! Saving what a channel must remember: the replay counters and the roots, each saved only when it changed, and kept dirty when a save fails.

use super::*;
use std::sync::Mutex;

/// A store in memory that counts its saves and can be told to fail them.
#[derive(Default)]
struct Memory {
    saved: Mutex<Vec<Vec<u8>>>,
    failing: core::sync::atomic::AtomicBool,
}

impl Memory {
    fn fail(&self, on: bool) {
        self.failing.store(on, core::sync::atomic::Ordering::SeqCst);
    }
    fn saves(&self) -> usize {
        self.saved.lock().expect("saves").len()
    }
    fn last(&self) -> Option<Vec<u8>> {
        self.saved.lock().expect("saves").last().cloned()
    }
}

impl StateStore for Memory {
    fn load(&self) -> Result<Option<Vec<u8>>, String> {
        Ok(self.last())
    }
    fn save(&self, state: &[u8]) -> Result<(), String> {
        if self.failing.load(core::sync::atomic::Ordering::SeqCst) {
            return Err("disk full".into());
        }
        self.saved.lock().expect("saves").push(state.to_vec());
        Ok(())
    }
}

#[test]
fn persist_state_saves_the_counters_once_per_change_and_a_failed_save_stays_dirty() {
    let (mut a, b) = pair();
    let store = Memory::default();
    a.persist_state(&store).expect("first save");
    assert_eq!(store.saves(), 1, "a new channel has state to save");
    assert_eq!(
        store.last(),
        Some(a.export_state()),
        "what it saved is the state"
    );
    a.persist_state(&store).expect("nothing changed");
    assert_eq!(store.saves(), 1, "unchanged state is not saved again");

    assert!(a.remember_hellos_from("b", 42));
    store.fail(true);
    assert_eq!(a.persist_state(&store), Err("disk full".into()));
    assert_eq!(store.saves(), 1);
    store.fail(false);
    a.persist_state(&store).expect("saved now");
    assert_eq!(store.saves(), 2, "the failed save was tried again");
    let mut restarted = channel("a");
    assert!(restarted.trust("b", &b.public()));
    restarted
        .import_state(&store.last().expect("saved"))
        .expect("valid state");
    assert_eq!(restarted.hellos_seen_from("b"), Some(42));
    a.persist_state(&store).expect("clean");
    assert_eq!(store.saves(), 2);
}

#[test]
fn persist_sessions_saves_the_roots_once_per_change_and_a_failed_save_stays_dirty() {
    let mut d = resumed_duo(resume_settings());
    let store = Memory::default();
    store.fail(true);
    assert_eq!(d.a.persist_sessions(&store), Err("disk full".into()));
    assert_eq!(store.saves(), 0);
    store.fail(false);
    d.a.persist_sessions(&store).expect("saved");
    assert_eq!(
        store.saves(),
        1,
        "the roots after a failed save are still to save"
    );
    assert_eq!(store.last(), Some(d.a.export_sessions()));
    d.a.persist_sessions(&store).expect("unchanged");
    assert_eq!(store.saves(), 1, "unchanged roots are not saved again");
    let (restarted, _) = restarted(&d, resume_settings(), store.last().as_deref(), None);
    assert!(restarted.can_resume("b"), "the saved roots resume");
}

#[test]
fn persist_checkpoint_saves_once_per_change_and_a_failed_save_stays_dirty() {
    let mut d = resumed_duo(resume_settings());
    let store = Memory::default();
    store.fail(true);
    assert!(d.a.persist_checkpoint(&store).is_err());
    store.fail(false);
    d.a.persist_checkpoint(&store).expect("saved");
    d.a.persist_checkpoint(&store).expect("unchanged");
    assert_eq!(store.saves(), 1);
    assert!(d.a.remember_hellos_from("b", u64::MAX));
    d.a.persist_checkpoint(&store).expect("changed");
    assert_eq!(store.saves(), 2);
}

#[test]
fn a_file_store_writes_the_file_whole_and_private_and_leaves_nothing_behind_when_it_cannot() {
    let dir = std::env::temp_dir().join(format!("church-state-private-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a directory");
    let path = dir.join("channel.state");
    FileStateStore::new(&path).save(b"state").expect("saved");
    assert_eq!(std::fs::read(&path).expect("the file"), b"state");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path)
            .expect("metadata")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "only the owner reads it");
    }
    // the rename cannot replace a directory: the save fails and the temporary file goes
    let blocked = dir.join("blocked");
    std::fs::create_dir_all(blocked.join("inside")).expect("a directory in the way");
    assert!(FileStateStore::new(&blocked).save(b"x").is_err());
    let left: Vec<_> = std::fs::read_dir(&dir)
        .expect("listing")
        .map(|e| e.expect("entry").file_name())
        .collect();
    assert_eq!(left.len(), 2, "no temporary file left: {left:?}");
    let _ = std::fs::remove_dir_all(&dir);
}
