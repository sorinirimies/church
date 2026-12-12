#![no_main]
//! `NodeId::from_fingerprint` against a plain bit-string reference of RFC 4648 base 32 (lower case, no padding) of the first 16 bytes.

use church_actor::NodeId;
use libfuzzer_sys::fuzz_target;

fn reference(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut bits: Vec<bool> = bytes
        .iter()
        .flat_map(|b| (0..8).rev().map(move |i| b >> i & 1 == 1))
        .collect();
    while bits.len() % 5 != 0 {
        bits.push(false);
    }
    bits.chunks(5)
        .map(|c| char::from(ALPHABET[c.iter().fold(0usize, |a, b| a << 1 | usize::from(*b))]))
        .collect()
}

fuzz_target!(|data: &[u8]| {
    let id = NodeId::from_fingerprint(data);
    let used = &data[..data.len().min(16)];
    assert_eq!(id.as_str(), reference(used));
    assert!(id.as_str().len() <= 26);
    // the bytes beyond the 16th are not part of the name
    if data.len() > 16 {
        let mut other = data.to_vec();
        other[16] ^= 0xFF;
        assert_eq!(NodeId::from_fingerprint(&other), id);
    }
});
