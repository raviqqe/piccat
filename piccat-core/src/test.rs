//! Utilities for tests.

use aws_lc_rs::signature::{Ed25519KeyPair, ML_DSA_65_SIGNING, PqdsaKeyPair};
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

/// An ML-DSA-65 private key in the PKCS#8 PEM format.
pub static ML_DSA_65_KEY: LazyLock<Vec<u8>> = LazyLock::new(|| {
    encode_private_key(
        PqdsaKeyPair::generate(&ML_DSA_65_SIGNING)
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
