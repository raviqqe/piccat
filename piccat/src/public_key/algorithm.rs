//! A key algorithm.

use aws_lc_rs::signature::{ED25519, ML_DSA_65, VerificationAlgorithm};

/// A key algorithm.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyAlgorithm {
    /// Ed25519.
    Ed25519,
    /// ML-DSA-65.
    MlDsa65,
}

impl KeyAlgorithm {
    /// All key algorithms.
    pub const ALL: [Self; 2] = [Self::Ed25519, Self::MlDsa65];

    // The DER encodings of subject public key info up to the raw public keys, whose lengths are
    // fixed. See RFC 8410 and RFC 9881.
    pub(super) const fn der_prefix(self) -> &'static [u8] {
        match self {
            Self::Ed25519 => &[
                0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
            ],
            Self::MlDsa65 => &[
                0x30, 0x82, 0x07, 0xb2, 0x30, 0x0b, 0x06, 0x09, 0x60, 0x86, 0x48, 0x01, 0x65, 0x03,
                0x04, 0x03, 0x12, 0x03, 0x82, 0x07, 0xa1, 0x00,
            ],
        }
    }

    pub(super) const fn public_key_length(self) -> usize {
        match self {
            Self::Ed25519 => 32,
            Self::MlDsa65 => 1952,
        }
    }

    pub(super) fn verification_algorithm(self) -> &'static dyn VerificationAlgorithm {
        match self {
            Self::Ed25519 => &ED25519,
            Self::MlDsa65 => &ML_DSA_65,
        }
    }
}
