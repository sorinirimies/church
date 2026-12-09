#![no_main]
//! `church_actor::Frame::decode` fed bytes from a stranger: no panic, and a frame that decodes encodes back to the same bytes.

use church_actor::Frame;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(frame) = Frame::decode(data) {
        assert_eq!(frame.encode(), data, "decode and encode disagree");
    }
});
