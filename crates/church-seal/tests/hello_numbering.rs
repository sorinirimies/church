//! Hello numbers must not go backwards if the builder is reused after use or recovery.
#![cfg(feature = "std")]

use church_seal::{Channel, Identity};

fn next_number(channel: &mut Channel) -> u64 {
    let frames = channel.seal("bob", b"message").frames;
    let frame = frames.first().expect("a hello");
    assert_eq!(frame[0], 1, "hello frame");
    u64::from_le_bytes(frame[1..9].try_into().expect("hello number"))
}

#[test]
fn custom_start_cannot_undo_issued_or_imported_numbers() {
    let bob = Identity::generate().public();
    let mut alice = Channel::new("alice", Identity::generate()).numbering_hellos_from(10);
    assert!(alice.trust("bob", &bob));
    assert_eq!(next_number(&mut alice), 11);
    alice = alice.numbering_hellos_from(0);
    assert_eq!(
        next_number(&mut alice),
        12,
        "issued number must not be reused"
    );

    let state = alice.export_state();
    let mut restored = Channel::new("alice", Identity::generate()).numbering_hellos_from(0);
    restored.import_state(&state).expect("valid saved state");
    let restored_state = restored.export_state();
    restored = restored.numbering_hellos_from(0);
    assert_eq!(
        restored.export_state(),
        restored_state,
        "imported counter must not be lowered"
    );
    assert!(restored.trust("bob", &bob));
    assert!(next_number(&mut restored) > 12);

    // Import also locks an already higher initial counter, even when import's max leaves it unchanged.
    let mut ahead = Channel::new("alice", Identity::generate()).numbering_hellos_from(10_000_000);
    ahead.import_state(&state).expect("valid saved state");
    let ahead_state = ahead.export_state();
    ahead = ahead.numbering_hellos_from(0);
    assert_eq!(
        ahead.export_state(),
        ahead_state,
        "import locks even an unchanged counter"
    );
}
