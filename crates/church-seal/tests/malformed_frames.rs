//! Truncated and altered network frames must not panic, authenticate, or consume the real frame.
#![cfg(feature = "std")]

use church_seal::{Channel, Identity};

#[test]
fn malformed_hellos_and_data_are_rejected_without_consuming_the_original() {
    let (a_id, b_id) = (Identity::generate(), Identity::generate());
    let (a_public, b_public) = (a_id.public(), b_id.public());
    let (mut a, mut b) = (Channel::new("a", a_id), Channel::new("b", b_id));
    assert!(a.trust("b", &b_public));
    assert!(b.trust("a", &a_public));

    let hello = a.seal("b", b"start").frames.remove(0);
    for len in 0..hello.len() {
        let opened = b.open("a", &hello[..len], 0);
        assert!(
            opened.rejected && opened.message.is_none() && opened.reply.is_empty(),
            "hello prefix {len}"
        );
    }
    let mut forged = hello.clone();
    *forged.last_mut().expect("tag") ^= 1;
    assert!(b.open("a", &forged, 0).rejected);

    let first = b.open("a", &hello, 0);
    assert!(!first.rejected, "the authentic hello still works");
    let mut frames = first.reply;
    let mut to_a = true;
    for _ in 0..20 {
        if frames.is_empty() {
            break;
        }
        let mut next = Vec::new();
        for frame in frames {
            let opened = if to_a {
                a.open("b", &frame, 0)
            } else {
                b.open("a", &frame, 0)
            };
            assert!(!opened.rejected);
            next.extend(opened.reply);
        }
        frames = next;
        to_a = !to_a;
    }
    assert!(frames.is_empty(), "handshake ended");
    let data = a.seal("b", b"intact message").frames.remove(0);
    for len in 0..data.len() {
        let opened = b.open("a", &data[..len], 0);
        assert!(
            opened.rejected && opened.message.is_none(),
            "data prefix {len}"
        );
    }
    for i in 0..data.len() {
        let mut changed = data.clone();
        changed[i] ^= 0x80;
        assert!(b.open("a", &changed, 0).rejected, "changed byte {i}");
    }
    for len in 1..=96 {
        let garbage = vec![0xff; len];
        assert!(b.open("a", &garbage, 0).rejected, "garbage length {len}");
    }
    assert_eq!(
        b.open("a", &data, 0).message.as_deref(),
        Some(&b"intact message"[..])
    );
}
