//! Utilities for tests.

use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, Ed25519KeyPair};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::sync::LazyLock;

/// An Ed25519 private key in the PKCS#8 PEM format.
pub static ED25519_KEY: LazyLock<Vec<u8>> = LazyLock::new(|| {
    encode_private_key(
        Ed25519KeyPair::generate()
            .unwrap()
            .to_pkcs8v1()
            .unwrap()
            .as_ref(),
    )
});

/// An ECDSA P-256 private key in the PKCS#8 PEM format.
pub static ECDSA_P256_KEY: LazyLock<Vec<u8>> = LazyLock::new(|| {
    encode_private_key(
        EcdsaKeyPair::generate(&ECDSA_P256_SHA256_FIXED_SIGNING)
            .unwrap()
            .to_pkcs8v1()
            .unwrap()
            .as_ref(),
    )
});

pub(crate) fn encode_pem(label: &str, body: &str) -> Vec<u8> {
    format!("-----BEGIN {label}-----\n{body}\n-----END {label}-----\n").into()
}

pub(crate) fn encode_private_key(der: &[u8]) -> Vec<u8> {
    encode_pem("PRIVATE KEY", &STANDARD.encode(der))
}
