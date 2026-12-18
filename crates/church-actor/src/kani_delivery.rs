//! The receiver's window arithmetic only: no sets, sessions, frames, or delivery protocol.

/// Floors, sequence numbers and window counts from 0 through 7; floor cannot overflow.
#[kani::proof]
#[kani::unwind(2)]
fn full_window_accepts_only_next() {
    let floor: u8 = kani::any();
    let seq: u8 = kani::any();
    let window: u8 = kani::any();
    kani::assume(floor <= 7 && seq <= 7 && window <= 7);
    assert_eq!(
        super::window_has_room(floor.into(), seq.into(), window.into(), window.into()),
        u16::from(seq) == u16::from(floor) + 1
    );
    assert!(super::window_has_room(
        floor.into(),
        (u64::from(floor)) + 1,
        window.into(),
        window.into()
    ));
}

/// A window with capacity one must not admit an arbitrary out-of-order number when full.
#[kani::proof]
#[kani::should_panic]
#[kani::unwind(2)]
fn full_window_bug_is_caught() {
    let floor = 0;
    let seq = 2;
    assert!(super::window_has_room(floor, seq, 1, 1));
}
