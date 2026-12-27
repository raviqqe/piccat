//! A public key.

mod algorithm;
mod error;

pub use self::{algorithm::KeyAlgorithm, error::PublicKeyError};
use crate::ClientId;
use aws_lc_rs::{
    digest::{SHA256, SHA256_OUTPUT_LEN, digest},
    signature::UnparsedPublicKey,
};

/// A public key of a client.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicKey {
    algorithm: KeyAlgorithm,
    der: Vec<u8>,
}

impl PublicKey {
    /// Decodes a public key in the DER encoding of its subject public key info.
    pub fn from_der(der: Vec<u8>) -> Result<Self, PublicKeyError> {
        Ok(Self {
            algorithm: KeyAlgorithm::ALL
                .into_iter()
                .find(|algorithm| {
                    der.strip_prefix(algorithm.der_prefix())
                        .is_some_and(|key| key.len() == algorithm.public_key_length())
                })
                .ok_or(PublicKeyError::UnsupportedKey)?,
            der,
        })
    }

    /// Returns a key algorithm.
    pub const fn algorithm(&self) -> KeyAlgorithm {
        self.algorithm
    }

    /// Returns the DER encoding.
    pub const fn der(&self) -> &[u8] {
        self.der.as_slice()
    }

    /// Returns a client ID.
    pub fn client_id(&self) -> ClientId {
        let mut bytes = [0; SHA256_OUTPUT_LEN];
        bytes.copy_from_slice(digest(&SHA256, &self.der).as_ref());

        ClientId::new(bytes)
    }

    /// Verifies a signature of a message.
    pub fn verify(&self, message: &[u8], signature: &[u8]) -> Result<(), PublicKeyError> {
        UnparsedPublicKey::new(self.algorithm.verification_algorithm(), &self.der)
            .verify(message, signature)
            .map_err(|_| PublicKeyError::InvalidSignature)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        LocalSigner, Signer,
        test::{ED25519_CLIENT_ID, ED25519_KEY, ML_DSA_65_KEY},
    };
    use base64::{Engine, engine::general_purpose::STANDARD};

    fn public_key(pem: &[u8]) -> PublicKey {
        LocalSigner::from_pem(pem).unwrap().public_key().clone()
    }

    #[test]
    fn decode_supported_key() {
        for (pem, algorithm, length) in [
            (&ED25519_KEY, KeyAlgorithm::Ed25519, 44),
            (&ML_DSA_65_KEY, KeyAlgorithm::MlDsa65, 1974),
        ] {
            let key = PublicKey::from_der(public_key(pem).der().into()).unwrap();

            assert_eq!(key.algorithm(), algorithm);
            assert_eq!(key.der().len(), length);
        }
    }

    #[test]
    fn return_client_id_equal_to_digest_of_openssl() {
        assert_eq!(
            PublicKey::from_der(
                STANDARD
                    .decode("MCowBQYDK2VwAyEATuGZEKNJq3JwuB09C9pmFoUrpl4f6DsdngAICBbvV/4=")
                    .unwrap()
            )
            .unwrap()
            .client_id()
            .to_string(),
            ED25519_CLIENT_ID,
        );
    }

    #[test]
    fn reject_trailing_byte() {
        for pem in [&ED25519_KEY, &ML_DSA_65_KEY] {
            assert_eq!(
                PublicKey::from_der([public_key(pem).der(), &[0]].concat()),
                Err(PublicKeyError::UnsupportedKey),
            );
        }
    }

    #[test]
    fn reject_truncated_key() {
        for pem in [&ED25519_KEY, &ML_DSA_65_KEY] {
            let key = public_key(pem);

            assert_eq!(
                PublicKey::from_der(key.der()[..key.der().len() - 1].into()),
                Err(PublicKeyError::UnsupportedKey),
            );
        }
    }

    #[test]
    fn reject_modified_header() {
        for pem in [&ED25519_KEY, &ML_DSA_65_KEY] {
            let key = public_key(pem);

            for index in 0..key.algorithm().der_prefix().len() {
                let mut der = key.der().to_vec();
                der[index] ^= 1;

                assert_eq!(
                    PublicKey::from_der(der),
                    Err(PublicKeyError::UnsupportedKey),
                );
            }
        }
    }

    #[test]
    fn reject_raw_key() {
        for pem in [&ED25519_KEY, &ML_DSA_65_KEY] {
            let key = public_key(pem);

            assert_eq!(
                PublicKey::from_der(key.der()[key.algorithm().der_prefix().len()..].into()),
                Err(PublicKeyError::UnsupportedKey),
            );
        }
    }

    #[test]
    fn reject_empty_key() {
        assert_eq!(
            PublicKey::from_der(vec![]),
            Err(PublicKeyError::UnsupportedKey),
        );
    }

    mod verify {
        use super::*;

        #[tokio::test]
        async fn accept_valid_signature() {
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

        #[tokio::test]
        async fn reject_other_message() {
            for pem in [&ED25519_KEY, &ML_DSA_65_KEY] {
                let signer = LocalSigner::from_pem(pem).unwrap();

                assert_eq!(
                    signer
                        .public_key()
                        .verify(b"bar", &signer.sign(b"foo").await.unwrap()),
                    Err(PublicKeyError::InvalidSignature),
                );
            }
        }

        #[tokio::test]
        async fn reject_signature_of_other_algorithm() {
            for (pem, other_pem) in [
                (&ED25519_KEY, &ML_DSA_65_KEY),
                (&ML_DSA_65_KEY, &ED25519_KEY),
            ] {
                assert_eq!(
                    public_key(pem).verify(
                        b"foo",
                        &LocalSigner::from_pem(other_pem)
                            .unwrap()
                            .sign(b"foo")
                            .await
                            .unwrap(),
                    ),
                    Err(PublicKeyError::InvalidSignature),
                );
            }
        }

        #[tokio::test]
        async fn reject_signature_of_invalid_length() {
            for pem in [&ED25519_KEY, &ML_DSA_65_KEY] {
                let signer = LocalSigner::from_pem(pem).unwrap();
                let signature = signer.sign(b"foo").await.unwrap();

                for signature in [
                    vec![],
                    signature[..signature.len() - 1].into(),
                    [signature.as_slice(), &[0]].concat(),
                ] {
                    assert_eq!(
                        signer.public_key().verify(b"foo", &signature),
                        Err(PublicKeyError::InvalidSignature),
                    );
                }
            }
        }
    }
}
