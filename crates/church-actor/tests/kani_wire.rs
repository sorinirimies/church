//! Kani proofs (bounded model checking) for the wire decoder. Run: `cargo kani -p church-actor --tests`.
//!
//! The bound is part of the claim: `Frame::decode` is checked for **every** input of up to 32 bytes (the 29-byte header plus
//! a name of at most 3 bytes). That is a bounded proof, not "formally verified".
#![cfg(kani)]
use church_actor::Frame;

/// No panic, whatever the bytes (up to the bound).
#[kani::proof]
#[kani::unwind(5)]
fn decode_never_panics() {
    let len: usize = kani::any();
    kani::assume(len <= 32);
    let bytes: [u8; 32] = kani::any();
    let _ = Frame::decode(&bytes[..len]);
}

/// Tool sanity check: a decoder that indexes without a length check IS caught (the proof above would fail the same way
/// if `Frame::decode` lost its `get(..HEADER)` check). `should_panic` makes this harness pass only when Kani finds the bug.
#[kani::proof]
#[kani::should_panic]
#[kani::unwind(5)]
fn a_decoder_without_a_length_check_is_caught() {
    let len: usize = kani::any();
    kani::assume(len <= 32);
    let bytes: [u8; 32] = kani::any();
    let slice = &bytes[..len];
    let _ = slice[28];
}
