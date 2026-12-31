//! Native TLS termination using rustls with the aws-lc-rs provider (ARCH 7.7, 27.2). The
//! server can terminate TLS itself or run behind a terminating proxy on a trusted interface.
//!
//! ## Hot reload (ARCH 27.2)
//! The served configuration lives behind a [`tokio::sync::watch`] channel so the certificate and
//! key can be rotated without dropping the listener. The accept loop reads the *current*
//! [`ServerConfig`] from its watch receiver per connection; a `SIGHUP` handler reloads the
//! cert/key from the same paths and publishes the new config with [`reload_into`]. A bad new
//! cert is logged and the previous config is retained (the channel is not updated), so a rotation
//! mistake never takes the listener down.

use rustls::ServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::fs::File;
use std::io::{self, BufReader};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::watch;

const HTTP1_ALPN: &[u8] = b"http/1.1";
const HTTP2_ALPN: &[u8] = b"h2";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HttpProtocol {
    Auto,
    Http1,
    Http2,
}

impl HttpProtocol {
    /// An explicit ALPN result binds the HTTP parser for the connection's entire lifetime.
    pub(crate) fn from_alpn(alpn: Option<&[u8]>) -> io::Result<Self> {
        match alpn {
            None => Ok(Self::Auto),
            Some(HTTP1_ALPN) => Ok(Self::Http1),
            Some(HTTP2_ALPN) => Ok(Self::Http2),
            Some(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported negotiated HTTP protocol",
            )),
        }
    }
}

/// Load a rustls server configuration from PEM certificate and key files.
///
/// # Errors
/// Returns a message if the files cannot be read or contain no usable key/cert.
pub fn load_server_config(cert_path: &Path, key_path: &Path) -> Result<Arc<ServerConfig>, String> {
    // Install the aws-lc-rs provider as the process default (idempotent; ignore if already set).
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let certs = load_certs(cert_path)?;
    let key = load_key(key_path)?;
    let mut config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|_| {
            "invalid certificate/key: check that the TLS certificate chain and private key match"
                .to_owned()
        })?;
    // Prefer h2 when offered. Clients that omit ALPN keep the legacy HTTP auto-detection path.
    config.alpn_protocols = vec![HTTP2_ALPN.to_vec(), HTTP1_ALPN.to_vec()];
    // kTLS offload (feature `fast-io`): the kernel can only perform the record crypto if rustls is
    // allowed to hand out the negotiated traffic secrets after the handshake, so opt in to secret
    // extraction here. This is the *only* TLS-config difference the feature introduces; with the
    // feature off the config is byte-for-byte the original (the field defaults to false), so the
    // userspace TLS path and its tests are unchanged. Extraction only exposes the secrets to our
    // own process for the `setsockopt(TLS_TX/TLS_RX)` calls; it is not transmitted anywhere.
    #[cfg(feature = "fast-io")]
    {
        config.enable_secret_extraction = true;
    }
    Ok(Arc::new(config))
}

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    let file = File::open(path).map_err(|error| {
        format!(
            "could not open the configured TLS certificate ({})",
            error.kind()
        )
    })?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "could not read the configured PEM TLS certificate chain".to_owned())
}

fn load_key(path: &Path) -> Result<PrivateKeyDer<'static>, String> {
    let file = File::open(path).map_err(|error| {
        format!(
            "could not open the configured TLS private key ({})",
            error.kind()
        )
    })?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|_| "could not read the configured PEM TLS private key".to_owned())?
        .ok_or_else(|| "no private key found in the configured TLS key file".to_owned())
}

/// Reload the certificate and key from `cert_path`/`key_path` and atomically publish the new
/// [`ServerConfig`] into the watch channel. On success the served config is swapped so subsequent
/// accepts use the rotated certificate; on failure the channel is left untouched so the listener
/// keeps serving the previous config.
///
/// Returns the loaded config on success (the same `Arc` now published) so callers/tests can
/// confirm what was installed.
///
/// # Errors
/// Returns the load/parse error message if the new cert/key cannot be read or assembled. The
/// channel is not updated in that case.
pub fn reload_into(
    tx: &watch::Sender<Arc<ServerConfig>>,
    cert_path: &Path,
    key_path: &Path,
) -> Result<Arc<ServerConfig>, String> {
    let cfg = load_server_config(cert_path, key_path)?;
    // `send` only fails when every receiver has dropped; the accept loop holds one for the
    // server's lifetime, so treat a send failure as benign (shutting down).
    let _ = tx.send(cfg.clone());
    Ok(cfg)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::crypto::{CryptoProvider, WebPkiSupportedAlgorithms};
    use rustls::pki_types::{ServerName, UnixTime};
    use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme, SupportedProtocolVersion};

    // Two distinct self-signed cert/key pairs (generated offline with openssl) so the reload
    // test can rotate from one identity to another and observe the served config change. Using
    // embedded PEM keeps the tests dependency-free (no cert-generation crate).
    const CERT_A: &str = include_str!("../testdata/tls_a.crt");
    const KEY_A: &str = include_str!("../testdata/tls_a.key");
    const CERT_B: &str = include_str!("../testdata/tls_b.crt");
    const KEY_B: &str = include_str!("../testdata/tls_b.key");

    // The existing fixture lacks a DNS SAN. Pin its leaf and verify TLS signatures so these
    // tests can exercise protocol negotiation without a generated certificate or a trust bypass.
    #[derive(Debug)]
    struct PinFixture {
        cert: CertificateDer<'static>,
        algorithms: WebPkiSupportedAlgorithms,
    }

    impl ServerCertVerifier for PinFixture {
        fn verify_server_cert(
            &self,
            end_entity: &CertificateDer<'_>,
            _: &[CertificateDer<'_>],
            _: &ServerName<'_>,
            _: &[u8],
            _: UnixTime,
        ) -> Result<ServerCertVerified, rustls::Error> {
            if self.cert == *end_entity {
                Ok(ServerCertVerified::assertion())
            } else {
                Err(rustls::Error::InvalidCertificate(
                    rustls::CertificateError::ApplicationVerificationFailure,
                ))
            }
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algorithms)
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algorithms)
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.algorithms.supported_schemes()
        }
    }

    pub(crate) fn fixture_client(
        provider: Arc<CryptoProvider>,
        versions: &[&'static SupportedProtocolVersion],
    ) -> ClientConfig {
        let verifier = PinFixture {
            cert: rustls_pemfile::certs(&mut CERT_A.as_bytes())
                .next()
                .expect("fixture certificate")
                .expect("valid fixture PEM"),
            algorithms: provider.signature_verification_algorithms,
        };
        ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .expect("fixture TLS versions")
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
            .with_no_client_auth()
    }

    /// Write a cert/key pair into `dir` under `stem`, returning their paths.
    fn write_pair(
        dir: &Path,
        stem: &str,
        cert: &str,
        key: &str,
    ) -> (std::path::PathBuf, std::path::PathBuf) {
        let cert_path = dir.join(format!("{stem}.crt"));
        let key_path = dir.join(format!("{stem}.key"));
        std::fs::write(&cert_path, cert).unwrap();
        std::fs::write(&key_path, key).unwrap();
        (cert_path, key_path)
    }

    #[test]
    fn load_server_config_reads_pem_pair() {
        let dir = tempfile::tempdir().unwrap();
        let (cert, key) = write_pair(dir.path(), "a", CERT_A, KEY_A);
        assert!(load_server_config(&cert, &key).is_ok());
    }

    /// The `fast-io` feature must, and must *only*, flip on rustls secret extraction — kTLS cannot
    /// install the negotiated keys on the socket otherwise. With the feature off the field stays at
    /// its `false` default, so the userspace TLS path is byte-for-byte unchanged.
    #[test]
    fn fast_io_enables_secret_extraction_exactly_when_featured() {
        let dir = tempfile::tempdir().unwrap();
        let (cert, key) = write_pair(dir.path(), "a", CERT_A, KEY_A);
        let cfg = load_server_config(&cert, &key).unwrap();
        if cfg!(feature = "fast-io") {
            assert!(
                cfg.enable_secret_extraction,
                "fast-io must enable secret extraction for kTLS"
            );
        } else {
            assert!(
                !cfg.enable_secret_extraction,
                "without fast-io the TLS config must be unchanged"
            );
        }
    }

    #[test]
    fn reload_loads_swaps_and_serves_new_config() {
        let dir = tempfile::tempdir().unwrap();

        // The server reads cert/key from fixed paths; start by serving identity A.
        let (cert, key) = write_pair(dir.path(), "live", CERT_A, KEY_A);
        let initial = load_server_config(&cert, &key).unwrap();
        let (tx, rx) = watch::channel(initial.clone());
        // The receiver starts holding the initial config.
        assert!(Arc::ptr_eq(&rx.borrow(), &initial));

        // Rotate the on-disk cert/key to identity B (same paths) and reload.
        std::fs::write(&cert, CERT_B).unwrap();
        std::fs::write(&key, KEY_B).unwrap();
        let reloaded = reload_into(&tx, &cert, &key).expect("reload succeeds");

        // The channel now serves the new config (a distinct allocation), so the next accept
        // picks it up without the listener being touched.
        assert!(!Arc::ptr_eq(&reloaded, &initial));
        assert!(Arc::ptr_eq(&rx.borrow(), &reloaded));
        assert_eq!(reloaded.alpn_protocols, initial.alpn_protocols);
    }

    #[test]
    fn tls_file_diagnostics_do_not_disclose_paths() {
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("private-certificate-path");
        let key = dir.path().join("private-key-path");
        let missing_cert = load_server_config(&cert, &key).unwrap_err();
        assert!(missing_cert.contains("TLS certificate"));
        assert!(!missing_cert.contains("private-certificate-path"));

        std::fs::write(&cert, CERT_A).unwrap();
        let missing_key = load_server_config(&cert, &key).unwrap_err();
        assert!(missing_key.contains("TLS private key"));
        assert!(!missing_key.contains("private-key-path"));
    }

    #[test]
    fn reload_keeps_old_config_on_bad_cert() {
        let dir = tempfile::tempdir().unwrap();

        let (cert, key) = write_pair(dir.path(), "live", CERT_A, KEY_A);
        let initial = load_server_config(&cert, &key).unwrap();
        let (tx, rx) = watch::channel(initial.clone());

        // Replace the cert on disk with garbage: the reload must fail and leave the channel
        // untouched so the listener keeps serving the previous, valid config.
        std::fs::write(&cert, b"not a certificate").unwrap();
        let err = reload_into(&tx, &cert, &key).unwrap_err();
        assert!(!err.is_empty());

        // The previously-served config is retained.
        assert!(Arc::ptr_eq(&rx.borrow(), &initial));
    }
}
