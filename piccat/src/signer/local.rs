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
    use crate::test::{ED25519_KEY, ML_DSA_65_KEY, encode_pem, encode_private_key};
    use aws_lc_rs::{
        encoding::AsRawBytes,
        signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, ML_DSA_44_SIGNING},
    };
    use tempfile::tempdir;
    use tokio::fs::write;

    // This supports only lengths in one byte or two bytes after a prefix.
    fn encode_der(tag: u8, content: &[u8]) -> Vec<u8> {
        let length = u16::try_from(content.len()).unwrap().to_be_bytes();

        if content.len() < 0x80 {
            [&[tag, length[1]], content].concat()
        } else {
            [&[tag, 0x82, length[0], length[1]], content].concat()
        }
    }

    fn encode_ml_dsa_65_key(key: &[u8]) -> Vec<u8> {
        encode_private_key(&encode_der(
            0x30,
            &[
                // The version 0 and the object identifier of ML-DSA-65
                b"\x02\x01\x00\x30\x0b\x06\x09\x60\x86\x48\x01\x65\x03\x04\x03\x12".as_slice(),
                &encode_der(0x04, key),
            ]
            .concat(),
        ))
    }

    #[tokio::test]
    async fn sign_message() {
        for pem in [&ED25519_KEY, &ML_DSA_65_KEY] {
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
    fn parse_all_ml_dsa_65_formats() {
        let key = PqdsaKeyPair::generate(&ML_DSA_65_SIGNING).unwrap();
        let seed = key.seed().unwrap();
        let expanded_key = key.private_key().as_raw_bytes().unwrap();

        for encoded_key in [
            encode_der(0x80, seed.as_ref()),
            encode_der(0x04, expanded_key.as_ref()),
            encode_der(
                0x30,
                &[
                    encode_der(0x04, seed.as_ref()),
                    encode_der(0x04, expanded_key.as_ref()),
                ]
                .concat(),
            ),
        ] {
            assert_eq!(
                LocalSigner::from_pem(&encode_ml_dsa_65_key(&encoded_key))
                    .unwrap()
                    .public_key()
                    .der(),
                key.public_key().as_der().unwrap().as_ref(),
            );
        }
    }

    #[test]
    fn reject_unsupported_key_type() {
        for key in [
            PqdsaKeyPair::generate(&ML_DSA_44_SIGNING)
                .unwrap()
                .to_pkcs8v1(),
            EcdsaKeyPair::generate(&ECDSA_P256_SHA256_ASN1_SIGNING)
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
            encode_pem("PRIVATE KEY", "foo"),
            encode_pem("PRIVATE KEY", "Zm9v"),
            encode_pem("PUBLIC KEY", "Zm9v"),
        ] {
            assert_eq!(
                LocalSigner::from_pem(&pem).err(),
                Some(SignerError::InvalidPrivateKey),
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

    #[tokio::test]
    async fn fail_to_read_missing_file() {
        assert!(matches!(
            LocalSigner::read(&tempdir().unwrap().path().join("key.pem")).await,
            Err(SignerError::Read(_)),
        ));
    }
}
