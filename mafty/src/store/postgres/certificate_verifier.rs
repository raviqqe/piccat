use alloc::{sync::Arc, vec::Vec};
use rustls::{
    DigitallySignedStruct, Error, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, ServerName, UnixTime},
};

/// A server certificate verifier that accepts any certificates but still verifies handshake
/// signatures.
#[derive(Debug)]
pub struct PermissiveCertificateVerifier {
    provider: Arc<CryptoProvider>,
}

impl PermissiveCertificateVerifier {
    /// Creates a verifier.
    pub const fn new(provider: Arc<CryptoProvider>) -> Self {
        Self { provider }
    }
}

impl ServerCertVerifier for PermissiveCertificateVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(
            message,
            certificate,
            signature,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(
            message,
            certificate,
            signature,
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
    use rustls::crypto::aws_lc_rs;

    fn create_verifier() -> PermissiveCertificateVerifier {
        PermissiveCertificateVerifier::new(Arc::new(aws_lc_rs::default_provider()))
    }

    #[test]
    fn accept_invalid_certificate() {
        assert!(
            create_verifier()
                .verify_server_cert(
                    &CertificateDer::from(vec![0]),
                    &[],
                    &ServerName::try_from("localhost").unwrap(),
                    &[],
                    UnixTime::now(),
                )
                .is_ok()
        );
    }

    #[test]
    fn support_provider_schemes() {
        assert_eq!(
            create_verifier().supported_verify_schemes(),
            aws_lc_rs::default_provider()
                .signature_verification_algorithms
                .supported_schemes()
        );
    }
}
