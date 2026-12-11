//! rustls client configuration for PostgreSQL connections.
//!
//! `verify-full` verifies the certificate chain and host name against the
//! platform roots, as provider TLS does (`transport.rs`). `require` encrypts
//! without verifying the server, like libpq's `sslmode=require`: handshake
//! signatures are still checked, but any certificate is accepted. With
//! `disable` the connector is never used, since the session's SSL mode is
//! `disable`.

use std::sync::Arc;

use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, ServerName, UnixTime},
};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::{config::PostgresTls, storage::StorageError};

/// The connector for `mode`.
///
/// # Errors
/// [`StorageError::Tls`] if no platform root loads for `verify-full`.
pub(super) fn connector(mode: PostgresTls) -> Result<MakeRustlsConnect, StorageError> {
    // ADR-004 selects `ring`, as for provider TLS.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|_| StorageError::Tls("no supported TLS protocol versions"))?;
    let config = match mode {
        PostgresTls::VerifyFull => {
            let mut roots = RootCertStore::empty();
            let (added, _) =
                roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            if added == 0 {
                return Err(StorageError::Tls(
                    "no platform TLS root certificates loaded",
                ));
            }
            builder.with_root_certificates(roots).with_no_client_auth()
        }
        PostgresTls::Require | PostgresTls::Disable => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Unverified { provider }))
            .with_no_client_auth(),
    };
    Ok(MakeRustlsConnect::new(config))
}

/// Accepts any server certificate; checks handshake signatures.
#[derive(Debug)]
struct Unverified {
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for Unverified {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_mode_builds_a_connector() {
        for mode in [
            PostgresTls::Disable,
            PostgresTls::Require,
            PostgresTls::VerifyFull,
        ] {
            assert!(connector(mode).is_ok(), "{mode:?}");
        }
    }
}
