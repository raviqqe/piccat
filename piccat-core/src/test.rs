//! Utilities for tests.

use crate::{KeyAlgorithm, LocalSigner, Signer};
use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, Ed25519KeyPair};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::sync::LazyLock;

/// An ECDSA P-256 private key in the PKCS#8 PEM format.
pub static ECDSA_P256_KEY: LazyLock<Vec<u8>> =
    LazyLock::new(|| generate_key(KeyAlgorithm::EcdsaP256));

/// An Ed25519 private key in the PKCS#8 PEM format.
pub static ED25519_KEY: LazyLock<Vec<u8>> = LazyLock::new(|| generate_key(KeyAlgorithm::Ed25519));

/// Generates a private key in the PKCS#8 PEM format.
///
/// # Panics
///
/// Panics if key generation fails.
pub fn generate_key(algorithm: KeyAlgorithm) -> Vec<u8> {
    encode_private_key(
        match algorithm {
            KeyAlgorithm::EcdsaP256 => EcdsaKeyPair::generate(&ECDSA_P256_SHA256_FIXED_SIGNING)
                .unwrap()
                .to_pkcs8v1(),
            KeyAlgorithm::Ed25519 => Ed25519KeyPair::generate().unwrap().to_pkcs8v1(),
        }
        .unwrap()
        .as_ref(),
    )
}

/// Encodes a public key of a private key in the PEM format.
///
/// # Panics
///
/// Panics if a private key is invalid.
pub fn encode_public_key(private_key: &[u8]) -> String {
    encode_pem(
        "PUBLIC KEY",
        &STANDARD.encode(
            LocalSigner::from_pem(private_key)
                .unwrap()
                .public_key()
                .der(),
        ),
    )
}

pub(crate) fn encode_pem(label: &str, body: &str) -> String {
    format!("-----BEGIN {label}-----\n{body}\n-----END {label}-----\n")
}

pub(crate) fn encode_private_key(der: &[u8]) -> Vec<u8> {
    encode_pem("PRIVATE KEY", &STANDARD.encode(der)).into()
}
