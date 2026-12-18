//! Journal replay: partial one-to-three-byte length headers and one fixed 17-byte delete record.

/// A nonempty partial length header is a torn tail, not a record.
#[kani::proof]
#[kani::unwind(2)]
fn partial_header_is_torn() {
    let bytes: [u8; 3] = kani::any();
    let len: usize = kani::any();
    kani::assume((1..=3).contains(&len));
    let (live, skipped, damaged) = super::replay(&bytes[..len]);
    assert!(live.is_empty());
    assert_eq!(skipped, 0);
    assert!(damaged);
}

/// Each of eight bits in the first checksum byte of a fixed 17-byte CRC delete is rejected.
/// Other bytes, bodies, lengths, and the legacy checksum are not covered.
#[kani::proof]
#[kani::unwind(10)]
fn journal_flipped_delete_is_damaged() {
    let bit: u8 = kani::any();
    kani::assume(bit < 8);
    let mut body = [0u8; 9];
    body[0] = super::DEL | super::CRC;
    let mut frame = [0u8; 17];
    frame[..4].copy_from_slice(&9u32.to_le_bytes());
    frame[4..13].copy_from_slice(&body);
    frame[13..].copy_from_slice(&super::checksum(&body).to_le_bytes());
    frame[13] ^= 1u8 << bit;
    let (_, _, damaged) = super::replay(&frame);
    assert!(damaged);
}

/// Deliberately wrong: a three-byte header can contain a complete four-byte length.
#[kani::proof]
#[kani::should_panic]
#[kani::unwind(2)]
fn short_header_is_not_a_length() {
    let bytes: [u8; 3] = kani::any();
    assert!(bytes.split_first_chunk::<4>().is_some());
}
