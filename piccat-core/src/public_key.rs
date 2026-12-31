//! A public key.

mod algorithm;
mod error;

pub use self::{algorithm::KeyAlgorithm, error::PublicKeyError};
use aws_lc_rs::signature::UnparsedPublicKey;

/// A public key.
#[derive(Debug, Eq, PartialEq)]
pub struct PublicKey {
    algorithm: KeyAlgorithm,
    der: Vec<u8>,
}

impl PublicKey {
    /// Creates a public key.
    pub fn new(algorithm: KeyAlgorithm, bytes: &[u8]) -> Result<Self, PublicKeyError> {
        if bytes.len() == algorithm.public_key_length() {
            Ok(Self {
                algorithm,
                der: [algorithm.der_prefix(), bytes].concat(),
            })
        } else {
            Err(PublicKeyError::UnsupportedKey)
        }
    }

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

    /// Returns the raw bytes.
    pub fn bytes(&self) -> &[u8] {
        &self.der[self.algorithm.der_prefix().len()..]
    }

    /// Returns the DER encoding.
    pub const fn der(&self) -> &[u8] {
        self.der.as_slice()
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
        test::{ECDSA_P256_KEY, ED25519_KEY},
    };
    use aws_lc_rs::{
        encoding::{AsBigEndian, AsDer, EcPublicKeyCompressedBin},
        rand::SystemRandom,
        signature::{
            ECDSA_P256_SHA256_ASN1_SIGNING, ECDSA_P256_SHA256_FIXED_SIGNING,
            ECDSA_P384_SHA384_FIXED_SIGNING, EcdsaKeyPair, KeyPair, ML_DSA_65_SIGNING,
            PqdsaKeyPair,
        },
    };

    fn public_key(pem: &[u8]) -> PublicKey {
        PublicKey::from_der(
            LocalSigner::from_pem(pem)
                .unwrap()
                .public_key()
                .der()
                .into(),
        )
        .unwrap()
    }

    #[test]
    fn create() {
        for (pem, length) in [(&ED25519_KEY, 32), (&ECDSA_P256_KEY, 64)] {
            let key = public_key(pem);

            assert_eq!(key.bytes().len(), length);
            assert_eq!(PublicKey::new(key.algorithm(), key.bytes()), Ok(key));
        }
    }

    #[test]
    fn reject_invalid_length() {
        for pem in [&ED25519_KEY, &ECDSA_P256_KEY] {
            let key = public_key(pem);

            for bytes in [
                &[],
                &key.bytes()[1..],
                &[key.bytes(), &[0]].concat(),
                key.der(),
            ] {
                assert_eq!(
                    PublicKey::new(key.algorithm(), bytes),
                    Err(PublicKeyError::UnsupportedKey),
                );
            }
        }
    }

    #[test]
    fn reject_key_of_other_algorithm() {
        for (pem, algorithm) in [
            (&ED25519_KEY, KeyAlgorithm::EcdsaP256),
            (&ECDSA_P256_KEY, KeyAlgorithm::Ed25519),
        ] {
            assert_eq!(
                PublicKey::new(algorithm, public_key(pem).bytes()),
                Err(PublicKeyError::UnsupportedKey),
            );
        }
    }

    #[test]
    fn decode_supported_key() {
        for (pem, algorithm, length) in [
            (&ED25519_KEY, KeyAlgorithm::Ed25519, 44),
            (&ECDSA_P256_KEY, KeyAlgorithm::EcdsaP256, 91),
        ] {
            let key = public_key(pem);

            assert_eq!(key.algorithm(), algorithm);
            assert_eq!(key.der().len(), length);
        }
    }

    #[test]
    fn reject_trailing_byte() {
        for pem in [&ED25519_KEY, &ECDSA_P256_KEY] {
            assert_eq!(
                PublicKey::from_der([public_key(pem).der(), &[0]].concat()),
                Err(PublicKeyError::UnsupportedKey),
            );
        }
    }

    #[test]
    fn reject_truncated_key() {
        for pem in [&ED25519_KEY, &ECDSA_P256_KEY] {
            let key = public_key(pem);

            assert_eq!(
                PublicKey::from_der(key.der()[..key.der().len() - 1].into()),
                Err(PublicKeyError::UnsupportedKey),
            );
        }
    }

    #[test]
    fn reject_modified_header() {
        for pem in [&ED25519_KEY, &ECDSA_P256_KEY] {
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
        for pem in [&ED25519_KEY, &ECDSA_P256_KEY] {
            let key = public_key(pem);

            assert_eq!(
                PublicKey::from_der(key.der()[key.algorithm().der_prefix().len()..].into()),
                Err(PublicKeyError::UnsupportedKey),
            );
        }
    }

    #[test]
    fn reject_compressed_point() {
        assert_eq!(
            PublicKey::from_der(
                [
                    // The header of a subject public key info of a compressed point
                    b"\x30\x39\x30\x13\x06\x07\x2a\x86\x48\xce\x3d\x02\x01\x06\x08\x2a\x86\x48\xce\x3d\x03\x01\x07\x03\x22\x00"
                        .as_slice(),
                    AsBigEndian::<EcPublicKeyCompressedBin>::as_be_bytes(
                        EcdsaKeyPair::generate(&ECDSA_P256_SHA256_FIXED_SIGNING)
                            .unwrap()
                            .public_key(),
                    )
                    .unwrap()
                    .as_ref(),
                ]
                .concat(),
            ),
            Err(PublicKeyError::UnsupportedKey),
        );
    }

    #[test]
    fn reject_unsupported_key_type() {
        for key in [
            EcdsaKeyPair::generate(&ECDSA_P384_SHA384_FIXED_SIGNING)
                .unwrap()
                .public_key()
                .as_der(),
            PqdsaKeyPair::generate(&ML_DSA_65_SIGNING)
                .unwrap()
                .public_key()
                .as_der(),
        ] {
            assert_eq!(
                PublicKey::from_der(key.unwrap().as_ref().into()),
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
            for pem in [&ED25519_KEY, &ECDSA_P256_KEY] {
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
            for pem in [&ED25519_KEY, &ECDSA_P256_KEY] {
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
                (&ED25519_KEY, &ECDSA_P256_KEY),
                (&ECDSA_P256_KEY, &ED25519_KEY),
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
            for pem in [&ED25519_KEY, &ECDSA_P256_KEY] {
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

        #[test]
        fn reject_ecdsa_signature_in_der() {
            let key = EcdsaKeyPair::generate(&ECDSA_P256_SHA256_ASN1_SIGNING).unwrap();

            assert_eq!(
                PublicKey::from_der(key.public_key().as_der().unwrap().as_ref().into())
                    .unwrap()
                    .verify(
                        b"foo",
                        key.sign(&SystemRandom::new(), b"foo").unwrap().as_ref(),
                    ),
                Err(PublicKeyError::InvalidSignature),
            );
        }
    }
}
