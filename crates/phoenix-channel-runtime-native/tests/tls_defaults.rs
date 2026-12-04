#![cfg(not(target_arch = "wasm32"))]

use rustls::{ClientConfig, NamedGroup, RootCertStore};

/// The transport's default TLS configuration is built with
/// `ClientConfig::builder()`, so the crate features must make it offer the
/// hybrid post-quantum group first.
#[test]
fn default_tls_prefers_hybrid_post_quantum_key_exchange() {
    let config = ClientConfig::builder()
        .with_root_certificates(RootCertStore::empty())
        .with_no_client_auth();

    let groups: Vec<NamedGroup> = config
        .crypto_provider()
        .kx_groups
        .iter()
        .map(|group| group.name())
        .collect();

    assert_eq!(groups.first(), Some(&NamedGroup::X25519MLKEM768));
}
