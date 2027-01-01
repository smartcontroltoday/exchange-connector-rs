//! TLS for HTTP and WebSocket: rustls with the aws-lc-rs provider and Mozilla's root certificates.

use std::sync::Arc;

use rustls::{ClientConfig, RootCertStore, crypto::aws_lc_rs};

#[expect(
    clippy::expect_used,
    reason = "fails only if the provider supported neither TLS 1.2 nor 1.3"
)]
pub(crate) fn config() -> ClientConfig {
    let roots = RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };
    ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .expect("the provider supports the default protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth()
}
