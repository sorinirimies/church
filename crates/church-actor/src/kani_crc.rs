//! Bounded checks of CRC32C over arbitrary inputs of up to eight bytes.

fn reference(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 == 1 { 0x82f6_3b78 } else { 0 };
        }
    }
    !crc
}

/// The table-based implementation agrees with a bit-at-a-time reference for up to eight bytes.
#[kani::proof]
#[kani::unwind(9)]
fn crc_matches_reference() {
    let bytes: [u8; 8] = kani::any();
    let len: usize = kani::any();
    kani::assume(len <= bytes.len());
    assert_eq!(super::crc32c(&bytes[..len]), reference(&bytes[..len]));
}

/// One bit of an input of one or two bytes is changed.
#[kani::proof]
#[kani::unwind(3)]
fn crc_single_bit_changes_checksum() {
    let mut bytes: [u8; 2] = kani::any();
    let len: usize = kani::any();
    let bit: usize = kani::any();
    kani::assume((1..=2).contains(&len));
    kani::assume(bit < len * 8);
    let original = super::crc32c(&bytes[..len]);
    bytes[bit / 8] ^= 1u8 << (bit % 8);
    assert_ne!(original, super::crc32c(&bytes[..len]));
}

/// Deliberately ignore the last bit: a flipped bit must be detected.
#[kani::proof]
#[kani::should_panic]
#[kani::unwind(2)]
fn ignored_bit_is_caught() {
    let x: u8 = kani::any();
    assert_ne!(x & !1, (x ^ 1) & !1);
}
