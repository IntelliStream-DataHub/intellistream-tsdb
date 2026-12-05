// SPDX-License-Identifier: Apache-2.0
//! TLS 1.2/1.3, mTLS, SNI, RFC 5929 channel binding (`tls-server-end-point`), and automatic reconnect backoff.

use std::fmt;
use std::io::{self, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, ClientConnection, DigitallySignedStruct, RootCertStore, SignatureScheme, StreamOwned};
use sha2::{Digest, Sha256, Sha384, Sha512};

use crate::client::Secret;
use crate::error::{Error, Result};

/// TLS, mTLS, and SNI configuration for [`ConnectOptions::tls`](crate::ConnectOptions::tls).
///
/// By default, TLS verifies the server's certificate chain against the operating system's root CAs
/// (falling back to Mozilla's `webpki-roots` when the system store is empty) and checks the server's
/// hostname against the certificate SANs.
#[derive(Clone)]
pub struct TlsOptions {
    ca_file: Option<PathBuf>,
    ca_pem: Option<Vec<u8>>,
    client_cert_file: Option<PathBuf>,
    client_key_file: Option<PathBuf>,
    client_cert_pem: Option<Vec<u8>>,
    client_key_pem: Option<Secret>,
    sni_host: Option<String>,
    verify_hostname: bool,
    insecure_skip_verify: bool,
    cached: Arc<OnceLock<Arc<ClientConfig>>>,
}

impl fmt::Debug for TlsOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsOptions")
            .field("ca_file", &self.ca_file)
            .field("ca_pem", &self.ca_pem.as_ref().map(|b| format!("({} bytes)", b.len())))
            .field("client_cert_file", &self.client_cert_file)
            .field("client_key_file", &self.client_key_file)
            .field("client_cert_pem", &self.client_cert_pem.as_ref().map(|b| format!("({} bytes)", b.len())))
            .field("client_key_pem", &self.client_key_pem.as_ref().map(|_| "(hidden)"))
            .field("sni_host", &self.sni_host)
            .field("verify_hostname", &self.verify_hostname)
            .field("insecure_skip_verify", &self.insecure_skip_verify)
            .finish()
    }
}

impl Default for TlsOptions {
    fn default() -> Self {
        TlsOptions::new()
    }
}

impl TlsOptions {
    /// Enables TLS with strict certificate chain and hostname verification.
    pub fn new() -> TlsOptions {
        TlsOptions {
            ca_file: None,
            ca_pem: None,
            client_cert_file: None,
            client_key_file: None,
            client_cert_pem: None,
            client_key_pem: None,
            sni_host: None,
            verify_hostname: true,
            insecure_skip_verify: false,
            cached: Arc::new(OnceLock::new()),
        }
    }

    fn invalidate(&mut self) {
        self.cached = Arc::new(OnceLock::new());
    }

    /// Trusts the CA certificate bundle in `path` (PEM) instead of the system root store.
    pub fn ca_file(mut self, path: impl Into<PathBuf>) -> TlsOptions {
        self.ca_file = Some(path.into());
        self.ca_pem = None;
        self.invalidate();
        self
    }

    /// Trusts the CA certificate bundle in `pem` (PEM bytes) instead of the system root store.
    pub fn ca_pem(mut self, pem: impl Into<Vec<u8>>) -> TlsOptions {
        self.ca_pem = Some(pem.into());
        self.ca_file = None;
        self.invalidate();
        self
    }

    /// Presents a client certificate chain and private key from PEM files (mTLS).
    pub fn client_cert_file(mut self, cert_path: impl Into<PathBuf>, key_path: impl Into<PathBuf>) -> TlsOptions {
        self.client_cert_file = Some(cert_path.into());
        self.client_key_file = Some(key_path.into());
        self.client_cert_pem = None;
        self.client_key_pem = None;
        self.invalidate();
        self
    }

    /// Presents a client certificate chain and private key from PEM bytes (mTLS).
    /// Private key bytes are wiped on drop.
    pub fn client_cert_pem(mut self, cert_pem: impl Into<Vec<u8>>, key_pem: impl Into<Vec<u8>>) -> TlsOptions {
        self.client_cert_pem = Some(cert_pem.into());
        self.client_key_pem = Some(Secret(key_pem.into()));
        self.client_cert_file = None;
        self.client_key_file = None;
        self.invalidate();
        self
    }

    /// Overrides the TLS Server Name Indication (SNI) hostname and expected certificate SAN hostname.
    pub fn sni_host(mut self, host: impl Into<String>) -> TlsOptions {
        self.sni_host = Some(host.into());
        self
    }

    /// Controls whether the server's certificate hostname is verified (default `true`).
    /// When `false` (and `insecure_skip_verify` is `false`), the certificate chain is still verified against the CA.
    pub fn verify_hostname(mut self, verify: bool) -> TlsOptions {
        self.verify_hostname = verify;
        self.invalidate();
        self
    }

    /// Disables all server certificate and hostname verification (insecure; for testing only). Default `false`.
    pub fn insecure_skip_verify(mut self, skip: bool) -> TlsOptions {
        self.insecure_skip_verify = skip;
        self.invalidate();
        self
    }

    /// Returns the explicit SNI override, if configured.
    pub fn sni_host_override(&self) -> Option<&str> {
        self.sni_host.as_deref()
    }

    /// Builds (and caches) the `rustls::ClientConfig`.
    pub(crate) fn client_config(&self) -> Result<Arc<ClientConfig>> {
        if let Some(cfg) = self.cached.get() {
            return Ok(Arc::clone(cfg));
        }
        let cfg = Arc::new(self.build_config()?);
        let _ = self.cached.set(Arc::clone(&cfg));
        Ok(cfg)
    }

    fn build_config(&self) -> Result<ClientConfig> {
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let roots = self.load_roots()?;

        let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::InvalidArgument(format!("TLS protocol setup: {e}")))?;

        let mut cfg = if self.insecure_skip_verify {
            let verifier = Arc::new(InsecureVerifier { provider: Arc::clone(&provider) });
            self.finish_auth(builder.dangerous().with_custom_certificate_verifier(verifier))?
        } else if !self.verify_hostname {
            let inner = rustls::client::WebPkiServerVerifier::builder_with_provider(
                Arc::new(roots),
                Arc::clone(&provider),
            )
            .build()
            .map_err(|e| Error::InvalidArgument(format!("TLS verifier: {e}")))?;
            let verifier = Arc::new(NoHostnameVerifier { inner });
            self.finish_auth(builder.dangerous().with_custom_certificate_verifier(verifier))?
        } else {
            self.finish_auth(builder.with_root_certificates(roots))?
        };
        // Explicit SNI works cleanly for DNS names; rustls ignores SNI for IP literals per RFC 6066.
        cfg.enable_sni = true;
        Ok(cfg)
    }

    fn finish_auth(
        &self,
        wants_auth: rustls::ConfigBuilder<ClientConfig, rustls::client::WantsClientCert>,
    ) -> Result<ClientConfig> {
        let cert_key = if let (Some(cf), Some(kf)) = (&self.client_cert_file, &self.client_key_file) {
            let cb = std::fs::read(cf)
                .map_err(|e| Error::InvalidArgument(format!("TLS client cert {}: {e}", cf.display())))?;
            let kb = Secret(
                std::fs::read(kf)
                    .map_err(|e| Error::InvalidArgument(format!("TLS client key {}: {e}", kf.display())))?,
            );
            Some((cb, kb))
        } else if let (Some(cb), Some(kb)) = (&self.client_cert_pem, &self.client_key_pem) {
            Some((cb.clone(), kb.clone()))
        } else {
            None
        };

        match cert_key {
            Some((cert_pem, key_pem)) => {
                let certs = parse_certs(&cert_pem, "client certificate")?;
                let key = parse_key(&key_pem.0)?;
                wants_auth
                    .with_client_auth_cert(certs, key)
                    .map_err(|e| Error::InvalidArgument(format!("TLS client certificate/key: {e}")))
            }
            None => Ok(wants_auth.with_no_client_auth()),
        }
    }

    fn load_roots(&self) -> Result<RootCertStore> {
        let mut store = RootCertStore::empty();
        if let Some(path) = &self.ca_file {
            let pem = std::fs::read(path)
                .map_err(|e| Error::InvalidArgument(format!("TLS CA file {}: {e}", path.display())))?;
            let certs = parse_certs(&pem, "CA certificate")?;
            let (added, _) = store.add_parsable_certificates(certs);
            if added == 0 {
                return Err(Error::InvalidArgument(format!("TLS CA file {} holds no valid certificates", path.display())));
            }
            return Ok(store);
        }
        if let Some(pem) = &self.ca_pem {
            let certs = parse_certs(pem, "CA certificate")?;
            let (added, _) = store.add_parsable_certificates(certs);
            if added == 0 {
                return Err(Error::InvalidArgument("TLS CA PEM holds no valid certificates".into()));
            }
            return Ok(store);
        }
        let native = rustls_native_certs::load_native_certs();
        let (added, _) = store.add_parsable_certificates(native.certs);
        if added == 0 {
            store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
        Ok(store)
    }
}

fn parse_certs(pem: &[u8], what: &str) -> Result<Vec<CertificateDer<'static>>> {
    let mut rd = BufReader::new(pem);
    let certs: std::result::Result<Vec<_>, _> = rustls_pemfile::certs(&mut rd).collect();
    let certs = certs.map_err(|e| Error::InvalidArgument(format!("TLS {what} PEM: {e}")))?;
    if certs.is_empty() {
        return Err(Error::InvalidArgument(format!("TLS {what} PEM is empty")));
    }
    Ok(certs)
}

fn parse_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>> {
    let mut rd = BufReader::new(pem);
    rustls_pemfile::private_key(&mut rd)
        .map_err(|e| Error::InvalidArgument(format!("TLS private key PEM: {e}")))?
        .ok_or_else(|| Error::InvalidArgument("TLS private key PEM contains no private key".into()))
}

#[derive(Debug)]
struct NoHostnameVerifier {
    inner: Arc<rustls::client::WebPkiServerVerifier>,
}

impl ServerCertVerifier for NoHostnameVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        match self.inner.verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now) {
            Ok(v) => Ok(v),
            Err(rustls::Error::InvalidCertificate(rustls::CertificateError::NotValidForName | rustls::CertificateError::NotValidForNameContext { .. })) => {
                Ok(ServerCertVerified::assertion())
            }
            Err(e) => Err(e),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

#[derive(Debug)]
struct InsecureVerifier {
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl ServerCertVerifier for InsecureVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

// ------------------------------------------------------------ Transport

/// Underlying stream of a [`Client`](crate::Client): plaintext TCP or TLS over TCP.
pub(crate) enum Transport {
    Tcp(TcpStream),
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
}

impl Transport {
    pub(crate) fn as_tcp(&self) -> &TcpStream {
        match self {
            Transport::Tcp(s) => s,
            Transport::Tls(s) => s.get_ref(),
        }
    }

    pub(crate) fn is_tls(&self) -> bool {
        matches!(self, Transport::Tls(_))
    }

    /// Computes RFC 5929 §4.1 `tls-server-end-point` channel binding data from the peer leaf certificate.
    pub(crate) fn channel_binding(&self) -> Option<Vec<u8>> {
        let Transport::Tls(s) = self else {
            return None;
        };
        let leaf = s.conn.peer_certificates()?.first()?;
        Some(tls_server_end_point(leaf.as_ref()))
    }
}

impl Read for Transport {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Transport::Tcp(s) => s.read(buf),
            Transport::Tls(s) => s.read(buf),
        }
    }
}

impl Write for Transport {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Transport::Tcp(s) => s.write(buf),
            Transport::Tls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Transport::Tcp(s) => s.flush(),
            Transport::Tls(s) => s.flush(),
        }
    }
}

/// Wraps a connected `TcpStream` in TLS and completes the TLS handshake immediately.
pub(crate) fn wrap_tls(stream: TcpStream, host_hint: Option<&str>, tls: &TlsOptions) -> Result<Transport> {
    let cfg = tls.client_config()?;
    let server_name = resolve_server_name(tls.sni_host_override().or(host_hint), &stream)?;
    let mut conn = ClientConnection::new(cfg, server_name)
        .map_err(|e| Error::Io(io::Error::new(io::ErrorKind::InvalidInput, format!("TLS init: {e}"))))?;
    let mut stream = stream;
    while conn.is_handshaking() {
        conn.complete_io(&mut stream)?;
    }
    Ok(Transport::Tls(Box::new(StreamOwned::new(conn, stream))))
}

fn resolve_server_name(host: Option<&str>, stream: &TcpStream) -> Result<ServerName<'static>> {
    if let Some(h) = host {
        let trimmed = h.trim().trim_start_matches('[').trim_end_matches(']');
        if !trimmed.is_empty() {
            return ServerName::try_from(trimmed.to_string())
                .map_err(|_| Error::InvalidArgument(format!("invalid TLS server name {h:?}")));
        }
    }
    let ip = stream.peer_addr()?.ip();
    Ok(ServerName::IpAddress(ip.into()))
}

/// Extracts the host portion (without brackets or port) from `"host:port"`, `"[::1]:port"`, or `"host"`.
pub(crate) fn extract_host(addr: &str) -> Option<&str> {
    let s = addr.trim();
    if s.is_empty() {
        return None;
    }
    if let Some(rest) = s.strip_prefix('[') {
        let end = rest.find(']')?;
        let h = &rest[..end];
        (!h.is_empty()).then_some(h)
    } else if let Some((h, _p)) = s.rsplit_once(':') {
        (!h.is_empty() && !h.contains(':')).then_some(h)
    } else {
        Some(s)
    }
}

// ------------------------------------------------------------ RFC 5929 tls-server-end-point

/// Computes the RFC 5929 §4.1 `tls-server-end-point` digest of a DER-encoded X.509 certificate.
pub(crate) fn tls_server_end_point(cert_der: &[u8]) -> Vec<u8> {
    match x509_sig_alg_oid(cert_der) {
        // sha384WithRSAEncryption (1.2.840.113549.1.1.12) or ecdsa-with-SHA384 (1.2.840.10045.4.3.3)
        Some([0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0c])
        | Some([0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x03]) => Sha384::digest(cert_der).to_vec(),
        // sha512WithRSAEncryption (1.2.840.113549.1.1.13) or ecdsa-with-SHA512 (1.2.840.10045.4.3.4)
        Some([0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0d])
        | Some([0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x04]) => Sha512::digest(cert_der).to_vec(),
        // MD5, SHA-1, SHA-256, Ed25519, or other -> SHA-256 per RFC 5929 §4.1
        _ => Sha256::digest(cert_der).to_vec(),
    }
}

/// Reads an ASN.1 DER TLV header: returns `(tag, value_slice, remaining_slice)`.
fn der_tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = input.split_first()?;
    let (&first_len, rest) = rest.split_first()?;
    let (len, rest) = if first_len & 0x80 == 0 {
        (first_len as usize, rest)
    } else {
        let nbytes = (first_len & 0x7f) as usize;
        if nbytes == 0 || nbytes > 4 || rest.len() < nbytes {
            return None;
        }
        let mut len = 0usize;
        for &b in &rest[..nbytes] {
            len = (len << 8) | (b as usize);
        }
        (len, &rest[nbytes..])
    };
    if rest.len() < len {
        return None;
    }
    Some((tag, &rest[..len], &rest[len..]))
}

/// Extracts the OID value bytes of `Certificate.signatureAlgorithm` from an X.509 DER certificate.
fn x509_sig_alg_oid(cert_der: &[u8]) -> Option<&[u8]> {
    let (tag, cert_seq, _) = der_tlv(cert_der)?;
    if tag != 0x30 {
        return None;
    }
    // Skip tbsCertificate (SEQUENCE)
    let (tbs_tag, _, after_tbs) = der_tlv(cert_seq)?;
    if tbs_tag != 0x30 {
        return None;
    }
    // Read signatureAlgorithm (AlgorithmIdentifier ::= SEQUENCE { algorithm OID, ... })
    let (alg_tag, alg_seq, _) = der_tlv(after_tbs)?;
    if alg_tag != 0x30 {
        return None;
    }
    let (oid_tag, oid_bytes, _) = der_tlv(alg_seq)?;
    if oid_tag != 0x06 {
        return None;
    }
    Some(oid_bytes)
}

// ------------------------------------------------------------ ReconnectOptions

/// Automatic reconnect and exponential backoff policy with jitter.
///
/// On a single [`Client`](crate::Client), automatic reconnect is off by default so existing callers
/// observing [`Client::is_broken`](crate::Client::is_broken) keep exact legacy behavior; enable it
/// with [`ConnectOptions::reconnect`](crate::ConnectOptions::reconnect). On [`ClusterClient`](crate::ClusterClient),
/// automatic reconnect is enabled by default.
///
/// Safety rule: read / idempotent operations automatically reconnect and retry on I/O disconnection
/// before any streamed chunk has been delivered. Write operations transparently reconnect if the
/// connection was already broken *before* sending, but never silently duplicate an in-flight write
/// whose server-side outcome is uncertain.
#[derive(Debug, Clone, PartialEq)]
pub struct ReconnectOptions {
    enabled: bool,
    initial_backoff: Duration,
    max_backoff: Duration,
    max_attempts: usize,
    jitter: f64,
}

impl Default for ReconnectOptions {
    fn default() -> Self {
        ReconnectOptions::disabled()
    }
}

impl ReconnectOptions {
    /// Automatic reconnect enabled with sensible defaults (50 ms initial backoff, 5 s max, 5 attempts, 20% jitter).
    pub fn enabled() -> ReconnectOptions {
        ReconnectOptions {
            enabled: true,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(5),
            max_attempts: 5,
            jitter: 0.2,
        }
    }

    /// Automatic reconnect disabled (default for standalone [`Client`](crate::Client)).
    pub fn disabled() -> ReconnectOptions {
        ReconnectOptions {
            enabled: false,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(5),
            max_attempts: 5,
            jitter: 0.2,
        }
    }

    /// Enables or disables automatic reconnect.
    pub fn set_enabled(mut self, enabled: bool) -> ReconnectOptions {
        self.enabled = enabled;
        self
    }

    /// Whether automatic reconnect is enabled.
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Initial backoff delay before the first retry attempt (default 50 ms).
    pub fn initial_backoff(mut self, d: Duration) -> ReconnectOptions {
        self.initial_backoff = d;
        self
    }

    /// Maximum backoff delay cap (default 5 s).
    pub fn max_backoff(mut self, d: Duration) -> ReconnectOptions {
        self.max_backoff = d;
        self
    }

    /// Maximum reconnect attempts per failure (default 5; at least 1 when enabled).
    pub fn max_attempts(mut self, n: usize) -> ReconnectOptions {
        self.max_attempts = n.max(1);
        self
    }

    /// Fractional symmetric jitter in `[0.0, 1.0]` applied to backoff delays (default `0.2`, i.e., ±20%).
    pub fn jitter(mut self, j: f64) -> ReconnectOptions {
        self.jitter = j.clamp(0.0, 1.0);
        self
    }

    /// Maximum attempts configured.
    pub(crate) fn attempts(&self) -> usize {
        self.max_attempts.max(1)
    }

    /// Computes exponential backoff with jitter for 0-based `attempt`.
    pub(crate) fn delay_for(&self, attempt: usize) -> Duration {
        let base_ms = self.initial_backoff.as_secs_f64() * 1000.0;
        let max_ms = self.max_backoff.as_secs_f64() * 1000.0;
        let exp = base_ms * 2.0f64.powi(attempt.min(20) as i32);
        let capped = exp.min(max_ms).max(0.0);
        if self.jitter <= 0.0 || capped <= 0.0 {
            return Duration::from_secs_f64(capped / 1000.0);
        }
        // Fast thread-safe non-crypto jitter in [-jitter, +jitter]
        let r = {
            use std::hash::{BuildHasher, Hasher};
            let mut h = std::collections::hash_map::RandomState::new().build_hasher();
            h.write_usize(attempt);
            (h.finish() as f64) / (u64::MAX as f64) // [0.0, 1.0]
        };
        let factor = 1.0 + (r * 2.0 - 1.0) * self.jitter;
        Duration::from_secs_f64((capped * factor).max(0.0) / 1000.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_host_variants() {
        assert_eq!(extract_host("db1.example.com:7070"), Some("db1.example.com"));
        assert_eq!(extract_host("db1.example.com"), Some("db1.example.com"));
        assert_eq!(extract_host("[::1]:7070"), Some("::1"));
        assert_eq!(extract_host("127.0.0.1:7070"), Some("127.0.0.1"));
        assert_eq!(extract_host(""), None);
    }

    #[test]
    fn backoff_increases_and_caps() {
        let r = ReconnectOptions::enabled()
            .initial_backoff(Duration::from_millis(10))
            .max_backoff(Duration::from_millis(50))
            .jitter(0.0);
        assert_eq!(r.delay_for(0), Duration::from_millis(10));
        assert_eq!(r.delay_for(1), Duration::from_millis(20));
        assert_eq!(r.delay_for(2), Duration::from_millis(40));
        assert_eq!(r.delay_for(3), Duration::from_millis(50));
        assert_eq!(r.delay_for(10), Duration::from_millis(50));
    }
}
