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
                    [
                        0x30, 0x39, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02,
                        0x01, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03,
                        0x22, 0x00,
                    ]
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
    fn reject_hybrid_point() {
        let key = public_key(&ECDSA_P256_KEY);
        let (header, point) = key.der().split_at(26);

        assert_eq!(
            PublicKey::from_der([header, &[0x06 + point[64] % 2], &point[1..]].concat()),
            Err(PublicKeyError::UnsupportedKey),
        );
    }

    #[test]
    fn reject_unsupported_key_type() {
        for key in [
            PqdsaKeyPair::generate(&ML_DSA_65_SIGNING)
                .unwrap()
                .public_key()
                .as_der(),
            EcdsaKeyPair::generate(&ECDSA_P384_SHA384_FIXED_SIGNING)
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
