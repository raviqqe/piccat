//! A client ID.

mod error;

pub use self::error::ClientIdError;
use aws_lc_rs::digest::{SHA256, SHA256_OUTPUT_LEN, digest};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use core::{
    fmt::{self, Display, Formatter},
    str::FromStr,
};
use piccat_core::PublicKey;

const PREFIX: &str = "ni:///sha-256;";

/// A client ID.
///
/// It is the SHA-256 digest of a public key in the DER encoding as an `ni` URI of RFC 6920.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ClientId([u8; 32]);

impl ClientId {
    /// Creates a client ID.
    pub const fn new(digest: [u8; 32]) -> Self {
        Self(digest)
    }
}

impl Display for ClientId {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{PREFIX}{}", URL_SAFE_NO_PAD.encode(self.0))
    }
}

impl From<&PublicKey> for ClientId {
    fn from(key: &PublicKey) -> Self {
        let mut bytes = [0; SHA256_OUTPUT_LEN];
        bytes.copy_from_slice(digest(&SHA256, key.der()).as_ref());

        Self(bytes)
    }
}

impl FromStr for ClientId {
    type Err = ClientIdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value
            .strip_prefix(PREFIX)
            .and_then(|digest| URL_SAFE_NO_PAD.decode(digest).ok())
            .and_then(|digest| digest.try_into().ok())
            .map(Self)
            .ok_or_else(|| ClientIdError::Parse(value.into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::ED25519_CLIENT_ID;
    use base64::engine::general_purpose::STANDARD;

    #[test]
    fn display() {
        assert_eq!(
            ClientId::new([0; 32]).to_string(),
            "ni:///sha-256;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        );
    }

    #[test]
    fn convert_public_key_equally_to_openssl() {
        assert_eq!(
            ClientId::from(
                &PublicKey::from_der(
                    STANDARD
                        .decode("MCowBQYDK2VwAyEATuGZEKNJq3JwuB09C9pmFoUrpl4f6DsdngAICBbvV/4=")
                        .unwrap()
                )
                .unwrap()
            )
            .to_string(),
            ED25519_CLIENT_ID,
        );
    }

    #[test]
    fn round_trip() {
        assert_eq!(
            ED25519_CLIENT_ID.parse::<ClientId>().unwrap().to_string(),
            ED25519_CLIENT_ID,
        );
    }

    #[test]
    fn reject_invalid_value() {
        for value in [
            "",
            "ni:///sha-256;",
            "ni:///sha-256;<digest>",
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            // Hosts, parameters, and other algorithms
            "ni://foo/sha-256;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "ni:///sha-256;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA?ct=foo",
            "ni:///sha-256-128;AAAAAAAAAAAAAAAAAAAAAA",
            "ni:///sha-512;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            // Letter cases
            "NI:///sha-256;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "ni:///SHA-256;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            // Digest lengths
            "ni:///sha-256;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "ni:///sha-256;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            // spell-checker: ignoreRegExp /A+B/
            // Padding, a standard alphabet, and non-zero trailing bits
            "ni:///sha-256;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
            "ni:///sha-256;+/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "ni:///sha-256;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB",
            // Spaces
            " ni:///sha-256;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "ni:///sha-256;AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n",
        ] {
            assert_eq!(
                value.parse::<ClientId>(),
                Err(ClientIdError::Parse(value.into())),
            );
        }
    }
}
