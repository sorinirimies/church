//! The upgraded AEAD must retain its old key-erasure-on-drop guarantee.
use chacha20poly1305::ChaCha20Poly1305;
use zeroize::ZeroizeOnDrop;

#[test]
fn aead_erases_its_key_on_drop() {
    fn requires_zeroize_on_drop<T: ZeroizeOnDrop>() {}
    requires_zeroize_on_drop::<ChaCha20Poly1305>();
}

#[test]
fn sha256_erases_its_state_on_drop() {
    fn requires_zeroize_on_drop<T: ZeroizeOnDrop>() {}
    requires_zeroize_on_drop::<sha2::Sha256>();
}
