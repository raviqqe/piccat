//! A public key.

mod algorithm;
mod error;

pub use self::{algorithm::KeyAlgorithm, error::PublicKeyError};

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
        signature::{
            ECDSA_P256_SHA256_FIXED_SIGNING, ECDSA_P384_SHA384_FIXED_SIGNING, EcdsaKeyPair,
            KeyPair, ML_DSA_65_SIGNING, PqdsaKeyPair,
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
            (&ECDSA_P256_KEY, KeyAlgorithm::EcdsaP256, 91),
            (&ED25519_KEY, KeyAlgorithm::Ed25519, 44),
        ] {
            let key = public_key(pem);

            assert_eq!(key.algorithm(), algorithm);
            assert_eq!(key.der().len(), length);
        }
    }

    #[test]
    fn reject_trailing_byte() {
        for pem in [&ECDSA_P256_KEY, &ED25519_KEY] {
            assert_eq!(
                PublicKey::from_der([public_key(pem).der(), &[0]].concat()),
                Err(PublicKeyError::UnsupportedKey),
            );
        }
    }

    #[test]
    fn reject_truncated_key() {
        for pem in [&ECDSA_P256_KEY, &ED25519_KEY] {
            let key = public_key(pem);

            assert_eq!(
                PublicKey::from_der(key.der()[..key.der().len() - 1].into()),
                Err(PublicKeyError::UnsupportedKey),
            );
        }
    }

    #[test]
    fn reject_modified_header() {
        for pem in [&ECDSA_P256_KEY, &ED25519_KEY] {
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
        for pem in [&ECDSA_P256_KEY, &ED25519_KEY] {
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
}
