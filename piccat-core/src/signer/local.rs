//! A local signer.

use super::{Signer, SignerError};
use crate::PublicKey;
use async_trait::async_trait;
use aws_lc_rs::{
    encoding::AsDer,
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, Ed25519KeyPair, KeyPair},
};
use rustls_pki_types::{PrivatePkcs8KeyDer, pem::PemObject};
use std::path::Path;
use tokio::fs::read;

// This type omits debug formatting to keep private keys out of logs.
enum PrivateKey {
    EcdsaP256(EcdsaKeyPair),
    Ed25519(Ed25519KeyPair),
}

/// A local signer.
pub struct LocalSigner {
    private_key: PrivateKey,
    public_key: PublicKey,
}

impl LocalSigner {
    /// Reads a signer from a file of a private key in the PKCS#8 PEM format.
    pub async fn read(path: &Path) -> Result<Self, SignerError> {
        Self::from_pem(&read(path).await.map_err(SignerError::read)?)
    }

    /// Creates a signer from a private key in the PKCS#8 PEM format.
    pub fn from_pem(pem: &[u8]) -> Result<Self, SignerError> {
        let der =
            PrivatePkcs8KeyDer::from_pem_slice(pem).map_err(|_| SignerError::InvalidPrivateKey)?;
        let der = der.secret_pkcs8_der();

        let (private_key, public_key) = if let Ok(key) = Ed25519KeyPair::from_pkcs8(der) {
            let public_key = key.public_key().as_der();

            (PrivateKey::Ed25519(key), public_key)
        } else {
            let key = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, der)
                .map_err(|_| SignerError::InvalidPrivateKey)?;
            let public_key = key.public_key().as_der();

            (PrivateKey::EcdsaP256(key), public_key)
        };

        Ok(Self {
            private_key,
            public_key: PublicKey::from_der(
                public_key
                    .map_err(|_| SignerError::InvalidPrivateKey)?
                    .as_ref()
                    .into(),
            )?,
        })
    }
}

#[async_trait]
impl Signer for LocalSigner {
    fn public_key(&self) -> &PublicKey {
        &self.public_key
    }

    async fn sign(&self, message: &[u8]) -> Result<Vec<u8>, SignerError> {
        match &self.private_key {
            PrivateKey::EcdsaP256(key) => Ok(key
                .sign(&SystemRandom::new(), message)
                .map_err(|_| SignerError::Sign)?
                .as_ref()
                .into()),
            PrivateKey::Ed25519(key) => Ok(key.sign(message).as_ref().into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::{ECDSA_P256_KEY, ED25519_KEY, encode_pem, encode_private_key};
    use aws_lc_rs::signature::{
        ECDSA_P256_SHA256_FIXED, ECDSA_P384_SHA384_FIXED_SIGNING, ED25519, ML_DSA_65_SIGNING,
        PqdsaKeyPair, UnparsedPublicKey, VerificationAlgorithm,
    };
    use tempfile::tempdir;
    use tokio::fs::write;

    #[tokio::test]
    async fn sign_message() {
        for (pem, algorithm) in [
            (
                &ECDSA_P256_KEY,
                &ECDSA_P256_SHA256_FIXED as &dyn VerificationAlgorithm,
            ),
            (&ED25519_KEY, &ED25519),
        ] {
            let signer = LocalSigner::from_pem(pem).unwrap();

            assert!(
                UnparsedPublicKey::new(algorithm, signer.public_key().der())
                    .verify(b"foo", &signer.sign(b"foo").await.unwrap())
                    .is_ok()
            );
        }
    }

    #[tokio::test]
    async fn read_file() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("key.pem");

        write(&path, &*ED25519_KEY).await.unwrap();

        assert_eq!(
            LocalSigner::read(&path).await.unwrap().public_key(),
            LocalSigner::from_pem(&ED25519_KEY).unwrap().public_key(),
        );
    }

    #[test]
    fn reject_unsupported_key_type() {
        for key in [
            PqdsaKeyPair::generate(&ML_DSA_65_SIGNING)
                .unwrap()
                .to_pkcs8v1(),
            EcdsaKeyPair::generate(&ECDSA_P384_SHA384_FIXED_SIGNING)
                .unwrap()
                .to_pkcs8v1(),
        ] {
            assert_eq!(
                LocalSigner::from_pem(&encode_private_key(key.unwrap().as_ref())).err(),
                Some(SignerError::InvalidPrivateKey),
            );
        }
    }

    #[test]
    fn reject_malformed_key() {
        for pem in [
            vec![],
            b"foo".into(),
            encode_pem("PRIVATE KEY", "foo").into(),
            encode_pem("PRIVATE KEY", "Zm9v").into(),
            encode_pem("PUBLIC KEY", "Zm9v").into(),
        ] {
            assert_eq!(
                LocalSigner::from_pem(&pem).err(),
                Some(SignerError::InvalidPrivateKey),
            );
        }
    }

    #[tokio::test]
    async fn fail_to_read_missing_file() {
        assert!(matches!(
            LocalSigner::read(&tempdir().unwrap().path().join("key.pem")).await,
            Err(SignerError::Read(_)),
        ));
    }
}
