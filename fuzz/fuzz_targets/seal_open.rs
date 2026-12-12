#![no_main]
//! `church_seal::Channel` fed bytes from a stranger: a peer that has done a handshake (so every code path is live: hellos, data, confirmations,
//! identify) is given arbitrary frames, and genuine frames with arbitrary changes. Whatever the bytes: no panic, nothing forged is opened, and the
//! genuine channel still works afterwards.

use church_seal::{Channel, Identity};
use libfuzzer_sys::fuzz_target;
use std::sync::OnceLock;

/// Two fixed identities (making one is slow): the same peers every run.
fn seeds() -> &'static ([u8; 96], [u8; 96]) {
    static SEEDS: OnceLock<([u8; 96], [u8; 96])> = OnceLock::new();
    SEEDS.get_or_init(|| ([1; 96], [2; 96]))
}

/// Carry the hellos until both sides are quiet.
fn handshake(a: &mut Channel, b: &mut Channel) {
    let mut frames = a.seal("b", b"").frames;
    let mut to_b = true;
    while !frames.is_empty() {
        let mut next = Vec::new();
        for f in frames {
            let opened = if to_b {
                b.open("a", &f, 0)
            } else {
                a.open("b", &f, 0)
            };
            next.extend(opened.reply);
        }
        frames = next;
        to_b = !to_b;
    }
}

fuzz_target!(|data: &[u8]| {
    let (sa, sb) = seeds();
    let (ia, ib) = (
        Identity::from_secret_bytes(sa),
        Identity::from_secret_bytes(sb),
    );
    let (pa, pb) = (ia.public(), ib.public());
    let (mut a, mut b) = (Channel::new("a", ia), Channel::new("b", ib));
    a.trust("b", &pb);
    b.trust("a", &pa);
    handshake(&mut a, &mut b);
    let genuine = a.seal("b", b"genuine").frames;

    // the bytes as a frame of their own, under each name, and as a change to a genuine frame
    let _ = b.identify(data);
    for name in ["a", "b", "nobody"] {
        let opened = b.open(name, data, 0);
        assert!(
            opened.message.is_none() || name == "a",
            "opened a frame from a peer not trusted"
        );
    }
    if let Some(frame) = genuine.first() {
        let mut changed = frame.clone();
        for (i, byte) in data.iter().enumerate() {
            let at = i % changed.len();
            changed[at] ^= byte;
        }
        let opened = b.open("a", &changed, 0);
        if changed != *frame {
            assert!(opened.message.is_none(), "a changed frame was opened");
        }
    }
    // the channel still works: a new message from a is read by b
    let sealing = a.seal("b", b"after");
    let got: Vec<_> = sealing
        .frames
        .iter()
        .filter_map(|f| b.open("a", f, 0).message)
        .collect();
    assert_eq!(got, [b"after".to_vec()], "the channel broke");
});
