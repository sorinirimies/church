//! Bounded checks of the file log, without filesystem operations.

/// Every cut of a five-byte body and four-byte checksum (0..=8 bytes after the prefix).
/// This checks framing, not the replay loop, event parser, checksum or filesystem.
#[kani::proof]
#[kani::unwind(2)]
fn torn_record_is_not_read() {
    let bytes: [u8; 9] = kani::any();
    let len: usize = kani::any();
    kani::assume(len < 9);
    assert!(super::split_record(&bytes[..len], 5).is_none());
}

/// All eight bit positions in the first checksum byte of one fixed 13-byte CRC record.
#[kani::proof]
#[kani::unwind(6)]
fn flipped_checksum_is_not_read() {
    let body = [super::COMPENSATED | super::CRC32C, 0, 0, 0, 0];
    let mut frame = [0u8; 13];
    frame[..4].copy_from_slice(&5u32.to_le_bytes());
    frame[4..9].copy_from_slice(&body);
    frame[9..].copy_from_slice(&super::crc32c(&body).to_le_bytes());
    let bit: u8 = kani::any();
    kani::assume(bit < 8);
    frame[9] ^= 1 << bit;
    let result = super::replay(&frame);
    assert!(result.events.is_empty());
    assert_eq!(result.whole, 0);
}

/// For any one-byte input and each of its eight bits, CRC32C changes.
#[kani::proof]
#[kani::unwind(2)]
fn crc_detects_one_bit() {
    let byte: u8 = kani::any();
    let bit: u8 = kani::any();
    kani::assume(bit < 8);
    assert_ne!(super::crc32c(&[byte]), super::crc32c(&[byte ^ (1 << bit)]));
}

/// Deliberately wrong for one-byte inputs: ignoring bit zero cannot detect its flip.
#[kani::proof]
#[kani::should_panic]
#[kani::unwind(2)]
fn ignored_bit_is_caught() {
    let byte: u8 = kani::any();
    assert_ne!(byte & !1, (byte ^ 1) & !1);
}
