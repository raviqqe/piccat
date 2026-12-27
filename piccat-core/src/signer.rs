//! A signer.

#[cfg(feature = "aws")]
mod aws_kms;
mod error;
mod local;
#[cfg(any(test, feature = "test"))]
mod stub;

#[cfg(feature = "aws")]
pub use self::aws_kms::AwsKmsSigner;
#[cfg(any(test, feature = "test"))]
pub use self::stub::StubSigner;
pub use self::{error::SignerError, local::LocalSigner};
use crate::PublicKey;
use async_trait::async_trait;

/// A signer.
#[async_trait]
pub trait Signer {
    /// Returns a public key.
    fn public_key(&self) -> &PublicKey;

    /// Signs a message.
    async fn sign(&self, message: &[u8]) -> Result<Vec<u8>, SignerError>;
}
