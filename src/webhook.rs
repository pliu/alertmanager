//! HTTP transport policy shared by configuration checks and live delivery.
use reqwest::{Certificate, Client, redirect, retry};
use rustls::pki_types::CertificateDer;
use std::time::Duration;

pub(crate) fn build_client(
    timeout: Duration,
    roots: Option<&[CertificateDer<'_>]>,
    identity: Option<&reqwest::Identity>,
    insecure_skip_verify: bool,
) -> Result<Client, reqwest::Error> {
    // reqwest discovers proxies from the environment by default.
    let mut builder = Client::builder()
        .use_rustls_tls()
        // A configured CA bundle is the complete trust store for this endpoint.
        .tls_built_in_root_certs(roots.is_none())
        .redirect(redirect::Policy::none())
        .retry(retry::never())
        .timeout(timeout)
        .user_agent(concat!("alertmanager-rs/", env!("CARGO_PKG_VERSION")))
        .danger_accept_invalid_certs(insecure_skip_verify);
    for certificate in roots.unwrap_or_default() {
        builder = builder.add_root_certificate(Certificate::from_der(certificate.as_ref())?);
    }
    if let Some(identity) = identity {
        builder = builder.identity(identity.clone());
    }
    builder.build()
}
