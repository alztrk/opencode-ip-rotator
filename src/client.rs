//! Upstream HTTP/1.1 client factory.
//!
//! Mirrors the Python transport: HTTP/1.1 only, TLS 1.2 pinned with the
//! OpenSSL cipher list expected by Cloudflare-fronted OpenCode endpoints.

use std::sync::Arc;
use std::time::Duration;

use reqwest::Client;
use rustls::{CipherSuite, ClientConfig, RootCertStore};
use webpki_roots::TLS_SERVER_ROOTS;

/// The TLS 1.2 cipher suites from the Python project's compatibility list
/// (the ECDHE suites that rustls supports; static-RSA suites are unusable
/// with rustls and not offered by modern upstreams anyway).
const ALLOWED_SUITES: &[CipherSuite] = &[
    CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
    CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
    CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
    CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
    CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
    CipherSuite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
    CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA,
    CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA,
    CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA,
    CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA,
];

/// Build the pinned TLS 1.2 rustls configuration.
pub fn build_tls_config() -> anyhow::Result<ClientConfig> {
    // `ring` remains the selected backend (no aws-lc-rs dependency); rustls
    // only marks this helper deprecated to advertise post-quantum support.
    #[allow(deprecated)]
    let mut provider = rustls::crypto::ring::default_provider();
    provider
        .cipher_suites
        .retain(|suite| ALLOWED_SUITES.contains(&suite.suite()));

    let mut roots = RootCertStore::empty();
    roots.extend(TLS_SERVER_ROOTS.iter().cloned());

    let mut config = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS12])?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

/// Shared factory producing per-request clients (proxy-aware, TLS-pinned).
#[derive(Clone)]
pub struct ClientFactory {
    tls: Arc<ClientConfig>,
}

impl ClientFactory {
    pub fn new() -> anyhow::Result<Self> {
        Ok(Self {
            tls: Arc::new(build_tls_config()?),
        })
    }

    /// Build a client. `proxy` is a full URL (`http://...` or `socks5://...`).
    pub fn build(&self, proxy: Option<&str>) -> reqwest::Result<Client> {
        let mut builder = Client::builder()
            .use_preconfigured_tls((*self.tls).clone())
            .http1_only()
            .connect_timeout(Duration::from_secs(30))
            // No automatic decompression: pass SSE bytes through untouched.
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd();
        if let Some(proxy_url) = proxy {
            builder = builder.proxy(reqwest::Proxy::all(proxy_url)?);
        } else {
            builder = builder.no_proxy();
        }
        builder.build()
    }

    /// Build a client with an idle-read timeout (safe for streaming bodies).
    pub fn build_streaming(
        &self,
        proxy: Option<&str>,
        read_timeout: Duration,
    ) -> reqwest::Result<Client> {
        let mut builder = Client::builder()
            .use_preconfigured_tls((*self.tls).clone())
            .http1_only()
            .connect_timeout(Duration::from_secs(30))
            .read_timeout(read_timeout)
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd();
        if let Some(proxy_url) = proxy {
            builder = builder.proxy(reqwest::Proxy::all(proxy_url)?);
        } else {
            builder = builder.no_proxy();
        }
        builder.build()
    }
}

/// Expose the supported suite list for diagnostics/tests.
pub fn allowed_suites() -> &'static [CipherSuite] {
    ALLOWED_SUITES
}
