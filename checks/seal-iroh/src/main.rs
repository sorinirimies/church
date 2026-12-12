//! Downstream smoke test for Seal and Iroh's hybrid TLS dependency graph.

use church_seal::Identity;

fn main() {
    let _ = Identity::generate().public();
    let provider = iroh::tls::default_provider();
    assert!(
        provider
            .kx_groups
            .iter()
            .any(|group| group.name() == rustls::NamedGroup::X25519MLKEM768)
    );
}
