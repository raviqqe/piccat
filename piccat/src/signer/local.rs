//! A signer with a local key.

use super::{Signer, SignerError};
use crate::PublicKey;
use async_trait::async_trait;
use aws_lc_rs::{
    encoding::AsDer,
    signature::{Ed25519KeyPair, KeyPair, ML_DSA_65_SIGNING, PqdsaKeyPair},
};
use rustls::pki_types::{PrivatePkcs8KeyDer, pem::PemObject};
use std::path::Path;
use tokio::fs::read;

// This type must not implement `Debug` to keep private keys out of logs.
enum PrivateKey {
    Ed25519(Ed25519KeyPair),
    MlDsa65(PqdsaKeyPair),
}

/// A signer with a local key.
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
            let key = PqdsaKeyPair::from_pkcs8(&ML_DSA_65_SIGNING, der)
                .map_err(|_| SignerError::InvalidPrivateKey)?;
            let public_key = key.public_key().as_der();

            (PrivateKey::MlDsa65(key), public_key)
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
            PrivateKey::Ed25519(key) => Ok(key.sign(message).as_ref().into()),
            PrivateKey::MlDsa65(key) => {
                let mut signature = vec![0; ML_DSA_65_SIGNING.signature_len()];

                key.sign(message, &mut signature)
                    .map_err(|_| SignerError::Sign)?;

                Ok(signature)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::{ED25519_KEY, ML_DSA_65_KEY};
    use tempfile::tempdir;
    use tokio::fs::write;

    const SEED_ML_DSA_65_KEY: &[u8] = include_bytes!("../test/ml_dsa_65_seed.pem");
    const EXPANDED_ML_DSA_65_KEY: &[u8] = include_bytes!("../test/ml_dsa_65_expanded.pem");
    const ML_DSA_44_KEY: &[u8] = include_bytes!("../test/ml_dsa_44.pem");
    const P256_KEY: &[u8] = include_bytes!("../test/p256.pem");

    #[tokio::test]
    async fn sign_message() {
        for pem in [ED25519_KEY, ML_DSA_65_KEY] {
            let signer = LocalSigner::from_pem(pem).unwrap();

            assert_eq!(
                signer
                    .public_key()
                    .verify(b"foo", &signer.sign(b"foo").await.unwrap()),
                Ok(()),
            );
        }
    }

    #[test]
    fn parse_all_ml_dsa_65_formats_of_openssl() {
        let key = LocalSigner::from_pem(ML_DSA_65_KEY).unwrap();

        for pem in [SEED_ML_DSA_65_KEY, EXPANDED_ML_DSA_65_KEY] {
            assert_eq!(
                LocalSigner::from_pem(pem).unwrap().public_key(),
                key.public_key(),
            );
        }
    }

    #[test]
    fn reject_unsupported_key_type() {
        for pem in [ML_DSA_44_KEY, P256_KEY] {
            assert_eq!(
                LocalSigner::from_pem(pem).err(),
                Some(SignerError::InvalidPrivateKey),
            );
        }
    }

    #[test]
    fn reject_malformed_key() {
        for pem in [
            "",
            "foo",
            "-----BEGIN PRIVATE KEY-----\nfoo\n-----END PRIVATE KEY-----\n",
            "-----BEGIN PRIVATE KEY-----\nZm9v\n-----END PRIVATE KEY-----\n",
            "-----BEGIN PUBLIC KEY-----\nZm9v\n-----END PUBLIC KEY-----\n",
        ] {
            assert_eq!(
                LocalSigner::from_pem(pem.as_bytes()).err(),
                Some(SignerError::InvalidPrivateKey),
            );
        }
    }

    #[tokio::test]
    async fn read_file() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("key.pem");

        write(&path, ED25519_KEY).await.unwrap();

        assert_eq!(
            LocalSigner::read(&path).await.unwrap().public_key(),
            LocalSigner::from_pem(ED25519_KEY).unwrap().public_key(),
        );
    }

    #[tokio::test]
    async fn fail_to_read_missing_file() {
        assert!(matches!(
            LocalSigner::read(&tempdir().unwrap().path().join("key.pem")).await,
            Err(SignerError::Read(_)),
        ));
    }
}
