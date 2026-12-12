#![no_main]
//! The persisted state of a channel (hello numbers, session roots) read from bytes that anyone could have written: no panic, and whatever is accepted exports to bytes that
//! are accepted again and give the same export (a restart that saves what it loaded does not drift).

use church_seal::{Channel, Identity, Settings};
use libfuzzer_sys::fuzz_target;

fn channel() -> Channel {
    let settings = Settings {
        resume: true,
        ..Settings::default()
    };
    Channel::with_settings("a", Identity::from_secret_bytes(&[1; 96]), settings)
}

fuzz_target!(|data: &[u8]| {
    let mut c = channel();
    if c.import_state(data).is_ok() {
        let out = c.export_state();
        let mut again = channel();
        again
            .import_state(&out)
            .expect("what a channel exports it accepts");
        assert_eq!(
            again.export_state(),
            out,
            "the state drifts through a save and a load"
        );
    }
    let mut c = channel();
    if c.import_sessions(data).is_ok() {
        let out = c.export_sessions();
        let mut again = channel();
        again
            .import_sessions(&out)
            .expect("what a channel exports it accepts");
        assert_eq!(
            again.export_sessions(),
            out,
            "the sessions drift through a save and a load"
        );
    }
});
