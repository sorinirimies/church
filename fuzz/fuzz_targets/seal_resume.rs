#![no_main]
//! Resumption under attack: two peers that knew each other, restarted from their saved sessions, start with REQ / ACK / CONFIRM frames instead of a handshake. Those frames are fed
//! arbitrary bytes and genuine frames with changes: no panic, nothing changed is opened, and the genuine peers still reach each other (by resuming or, failing that, by a full handshake).

use church_seal::{Channel, Identity, Settings};
use libfuzzer_sys::fuzz_target;
use std::sync::OnceLock;

fn settings() -> Settings {
    Settings {
        resume: true,
        ..Settings::default()
    }
}

fn pair() -> (Channel, Channel) {
    let (ia, ib) = (
        Identity::from_secret_bytes(&[1; 96]),
        Identity::from_secret_bytes(&[2; 96]),
    );
    let (pa, pb) = (ia.public(), ib.public());
    let (mut a, mut b) = (
        Channel::with_settings("a", ia, settings()),
        Channel::with_settings("b", ib, settings()),
    );
    a.trust("b", &pb);
    b.trust("a", &pa);
    (a, b)
}

/// Carry frames between the two until both are quiet; the messages that arrived.
fn talk(
    a: &mut Channel,
    b: &mut Channel,
    mut frames: Vec<Vec<u8>>,
    mut to_b: bool,
    now_ms: u64,
) -> Vec<Vec<u8>> {
    let mut got = Vec::new();
    for _ in 0..16 {
        if frames.is_empty() {
            break;
        }
        let mut next = Vec::new();
        for f in frames {
            let opened = if to_b {
                b.open("a", &f, now_ms)
            } else {
                a.open("b", &f, now_ms)
            };
            got.extend(opened.message);
            next.extend(opened.reply);
        }
        frames = next;
        to_b = !to_b;
    }
    got
}

/// The saved sessions of a pair that has talked both ways: made once (a handshake is slow), the same for every input.
fn saved() -> &'static (Vec<u8>, Vec<u8>) {
    static SAVED: OnceLock<(Vec<u8>, Vec<u8>)> = OnceLock::new();
    SAVED.get_or_init(|| {
        let (mut a, mut b) = pair();
        let first = a.seal("b", b"one").frames;
        assert!(talk(&mut a, &mut b, first, true, 0).is_empty());
        let forward = a.seal("b", b"one");
        assert!(forward.sealed);
        assert_eq!(
            talk(&mut a, &mut b, forward.frames, true, 0),
            [b"one".to_vec()]
        );
        let back = b.seal("a", b"two");
        assert!(back.sealed);
        assert_eq!(
            talk(&mut a, &mut b, back.frames, false, 0),
            [b"two".to_vec()]
        );
        (a.export_sessions(), b.export_sessions())
    })
}

fuzz_target!(|data: &[u8]| {
    let (sa, sb) = saved();
    // a restart: fresh channels with the saved sessions
    let (mut a, mut b) = pair();
    a.import_sessions(sa).expect("own sessions");
    b.import_sessions(sb).expect("own sessions");
    let first = a.seal("b", b"after");

    // the bytes as a frame of their own, to each side, under each name
    for name in ["a", "b", "nobody"] {
        let _ = b.open(name, data, 0);
        let _ = a.open(name, data, 0);
    }
    // the genuine first frames (the REQ) with changes: never opened
    for frame in &first.frames {
        let mut changed = frame.clone();
        for (i, byte) in data.iter().enumerate() {
            let at = i % changed.len();
            changed[at] ^= byte;
        }
        if changed != *frame {
            assert!(
                b.open("a", &changed, 0).message.is_none(),
                "a changed frame was opened"
            );
        }
    }
    // after all that, the genuine peers still reach each other
    let mut got = talk(&mut a, &mut b, first.frames, true, 0);
    // Retry after the protocol's reply cooldown and budget window, not in the same instant.
    let settings = settings();
    let tick = settings.hello_again_ms.max(settings.hello_window_ms).max(1);
    for attempt in 1..=u64::from(settings.resume_attempts) + 3 {
        if got.iter().any(|m| m == b"after") {
            break;
        }
        let now_ms = attempt * tick;
        let sealing = a.seal_at("b", b"after", now_ms);
        got.extend(talk(&mut a, &mut b, sealing.frames, true, now_ms));
    }
    assert!(
        got.iter().any(|m| m == b"after"),
        "the peers could not reach each other after a restart: {got:?}"
    );
});
