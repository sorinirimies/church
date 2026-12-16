//! A [`FileStateStore`] given a bare file name: the file is in the working directory, and that directory is what is synced after the rename.
//!
//! Its own test binary, with one test: it changes the working directory of the process.
#![cfg(feature = "std")]

use church_seal::{FileStateStore, StateStore};

#[test]
fn a_bare_file_name_saves_in_the_working_directory() {
    let dir = std::env::temp_dir().join(format!("church-state-cwd-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a directory");
    std::env::set_current_dir(&dir).expect("into it");
    let store = FileStateStore::new("channel.state");
    store
        .save(b"here")
        .expect("a bare name has the working directory as its parent");
    assert_eq!(store.load(), Ok(Some(b"here".to_vec())));
    assert_eq!(
        std::fs::read(dir.join("channel.state")).expect("the file"),
        b"here"
    );
    std::env::set_current_dir(std::env::temp_dir()).expect("out again");
    let _ = std::fs::remove_dir_all(&dir);
}
