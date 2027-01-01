//! A public key.

mod algorithm;
mod error;

pub use self::{algorithm::KeyAlgorithm, error::PublicKeyError};
use rustls_pki_types::pem::{PemObject, SectionKind};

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

    /// Decodes a public key in the PEM encoding of its subject public key info.
    pub fn from_pem(pem: &[u8]) -> Result<Self, PublicKeyError> {
        let mut sections = <(SectionKind, Vec<u8>)>::pem_slice_iter(pem);

        match (sections.next().transpose()?, sections.next().transpose()?) {
            (Some((SectionKind::PublicKey, der)), None) => Self::from_der(der),
            _ => Err(PublicKeyError::UnsupportedKey),
        }
    }

    /// Returns a key algorithm.
    pub const fn algorithm(&self) -> KeyAlgorithm {
        self.algorithm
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
        test::{ECDSA_P256_KEY, ED25519_KEY, encode_pem, encode_public_key},
    };
    use aws_lc_rs::{
        encoding::{AsBigEndian, AsDer, EcPublicKeyCompressedBin},
        signature::{
            ECDSA_P256_SHA256_FIXED_SIGNING, ECDSA_P384_SHA384_FIXED_SIGNING, EcdsaKeyPair,
            KeyPair, ML_DSA_65_SIGNING, PqdsaKeyPair,
        },
    };
    use base64::{Engine, engine::general_purpose::STANDARD};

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

    mod pem {
        use super::*;

        #[test]
        fn decode_supported_key() {
            for pem in [&ECDSA_P256_KEY, &ED25519_KEY] {
                assert_eq!(
                    PublicKey::from_pem(encode_public_key(pem).as_bytes()),
                    Ok(public_key(pem)),
                );
            }
        }

        #[test]
        fn decode_key_equally_to_openssl() {
            for (pem, der) in [
                (
                    "-----BEGIN PUBLIC KEY-----\n\
                     MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEFbOT2ZJhSOGHUte/tuWrAdqYkKDN\n\
                     keFF11rZxjs3DukWd5FxpDjCwu/WOnKYNUuCGYzdHRyfdsAtRzEU2yCZpg==\n\
                     -----END PUBLIC KEY-----\n",
                    "MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEFbOT2ZJhSOGHUte/tuWrAdqYkKDN\
                     keFF11rZxjs3DukWd5FxpDjCwu/WOnKYNUuCGYzdHRyfdsAtRzEU2yCZpg==",
                ),
                (
                    "-----BEGIN PUBLIC KEY-----\n\
                     MCowBQYDK2VwAyEAYYuxJohFrq5X5ayUcisaAexoslYFuL8bRZU3qoEj6SE=\n\
                     -----END PUBLIC KEY-----\n",
                    "MCowBQYDK2VwAyEAYYuxJohFrq5X5ayUcisaAexoslYFuL8bRZU3qoEj6SE=",
                ),
            ] {
                assert_eq!(
                    PublicKey::from_pem(pem.as_bytes()).unwrap().der(),
                    STANDARD.decode(der).unwrap(),
                );
            }
        }

        #[test]
        fn reject_private_key() {
            for pem in [&ECDSA_P256_KEY, &ED25519_KEY] {
                assert_eq!(
                    PublicKey::from_pem(pem),
                    Err(PublicKeyError::UnsupportedKey),
                );
            }
        }

        #[test]
        fn reject_multiple_sections() {
            for private_key in [&ECDSA_P256_KEY, &ED25519_KEY] {
                let key = encode_public_key(private_key);

                for sections in [
                    [key.as_bytes(), key.as_bytes()],
                    [key.as_bytes(), private_key],
                    [private_key, key.as_bytes()],
                    [key.as_bytes(), encode_pem("CERTIFICATE", "Zm9v").as_bytes()],
                ] {
                    assert_eq!(
                        PublicKey::from_pem(&sections.concat()),
                        Err(PublicKeyError::UnsupportedKey),
                    );
                }
            }
        }

        #[test]
        fn reject_unsupported_key_type() {
            assert_eq!(
                PublicKey::from_pem(
                    encode_pem(
                        "PUBLIC KEY",
                        &STANDARD.encode(
                            EcdsaKeyPair::generate(&ECDSA_P384_SHA384_FIXED_SIGNING)
                                .unwrap()
                                .public_key()
                                .as_der()
                                .unwrap()
                                .as_ref(),
                        ),
                    )
                    .as_bytes(),
                ),
                Err(PublicKeyError::UnsupportedKey),
            );
        }

        #[test]
        fn reject_invalid_label() {
            for pem in [&ECDSA_P256_KEY, &ED25519_KEY] {
                let key = encode_public_key(pem);

                for label in ["CERTIFICATE", "PRIVATE KEY", "RSA PUBLIC KEY", "public key"] {
                    assert_eq!(
                        PublicKey::from_pem(key.replace("PUBLIC KEY", label).as_bytes()),
                        Err(PublicKeyError::UnsupportedKey),
                    );
                }
            }
        }

        #[test]
        fn reject_malformed_key() {
            let key = encode_public_key(&ED25519_KEY);

            for pem in [
                "",
                "foo",
                key.strip_prefix("-----BEGIN PUBLIC KEY-----\n").unwrap(),
                &encode_pem("PUBLIC KEY", "foo"),
                &encode_pem("PUBLIC KEY", "Zm9v"),
            ] {
                assert_eq!(
                    PublicKey::from_pem(pem.as_bytes()),
                    Err(PublicKeyError::UnsupportedKey),
                );
            }
        }

        #[test]
        fn reject_malformed_section() {
            let key = encode_public_key(&ED25519_KEY);

            for pem in [
                key.strip_suffix("-----END PUBLIC KEY-----\n").unwrap(),
                &format!("{key}-----BEGIN PUBLIC KEY-----\n"),
                &key.replace("BEGIN PUBLIC KEY-----", "BEGIN PUBLIC KEY----"),
                &encode_pem("PUBLIC KEY", "<public key>"),
            ] {
                assert!(matches!(
                    PublicKey::from_pem(pem.as_bytes()),
                    Err(PublicKeyError::Pem(_)),
                ));
            }
        }

        #[test]
        fn describe_malformed_section() {
            assert!(matches!(
                PublicKey::from_pem(encode_pem("PUBLIC KEY", "<public key>").as_bytes()),
                Err(PublicKeyError::Pem(message)) if message.contains("base64"),
            ));
        }
    }
}
