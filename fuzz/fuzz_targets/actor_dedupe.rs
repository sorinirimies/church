#![no_main]
//! A receiver's memory of what it has handled, read back from a file that may be damaged or hostile: no panic, and what is accepted is saved and loaded again unchanged.

use church_actor::NodeId;
use church_actor::delivery::{Core, CoreConfig};
use libfuzzer_sys::fuzz_target;

fn core() -> Core {
    Core::new(NodeId::new("me"), 1, CoreConfig::default())
}

fuzz_target!(|data: &[u8]| {
    let mut a = core();
    if a.import_dedupe(data).is_ok() {
        let out = a.export_dedupe();
        let mut b = core();
        b.import_dedupe(&out)
            .expect("what a core exports it accepts");
        assert_eq!(
            b.export_dedupe(),
            out,
            "the memory drifts through a save and a load"
        );
    }
});
