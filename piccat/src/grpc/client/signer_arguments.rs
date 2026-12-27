//! Command line arguments of a signer.

use crate::{ClientError, ClientId};
use alloc::sync::Arc;
use piccat_core::{LocalSigner, Signer};
use std::path::PathBuf;

/// Command line arguments of a signer.
#[derive(clap::Args)]
#[group(required = true, multiple = false)]
pub struct SignerArguments {
    /// A path to a private key for Piccat in the PKCS#8 PEM format.
    #[arg(long, env)]
    piccat_key_path: Option<PathBuf>,
    /// An AWS KMS key ID for Piccat.
    #[cfg(feature = "aws")]
    #[arg(long, env)]
    piccat_kms_key_id: Option<String>,
}

impl SignerArguments {
    /// Creates a signer.
    pub async fn signer(&self) -> Result<Arc<dyn Signer + Send + Sync>, ClientError> {
        #[cfg(feature = "aws")]
        if let Some(id) = &self.piccat_kms_key_id {
            return Ok(Arc::new(piccat_core::AwsKmsSigner::try_new(id).await?));
        }

        Ok(Arc::new(
            LocalSigner::read(
                self.piccat_key_path
                    .as_deref()
                    .ok_or(ClientError::MissingKey)?,
            )
            .await?,
        ))
    }

    /// Returns a client ID.
    pub async fn client_id(&self) -> Result<ClientId, ClientError> {
        Ok(self.signer().await?.public_key().into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{CommandFactory, error::ErrorKind};

    #[derive(clap::Parser)]
    struct Arguments {
        #[command(flatten)]
        _signer: SignerArguments,
    }

    // Ignore environment variables so that ambient ones do not affect the tests.
    fn parse(arguments: &[&str]) -> Result<(), ErrorKind> {
        Arguments::command()
            .mut_args(|argument| argument.env(None))
            .try_get_matches_from(["piccat"].iter().chain(arguments))
            .map(|_| ())
            .map_err(|error| error.kind())
    }

    #[test]
    fn accept_key_path() {
        assert_eq!(parse(&["--piccat-key-path=key.pem"]), Ok(()));
    }

    #[cfg(feature = "aws")]
    #[test]
    fn accept_kms_key_id() {
        assert_eq!(parse(&["--piccat-kms-key-id=foo"]), Ok(()));
    }

    #[test]
    fn reject_missing_key() {
        assert_eq!(parse(&[]), Err(ErrorKind::MissingRequiredArgument));
    }

    #[cfg(feature = "aws")]
    #[test]
    fn reject_both_keys() {
        assert_eq!(
            parse(&["--piccat-key-path=key.pem", "--piccat-kms-key-id=foo"]),
            Err(ErrorKind::ArgumentConflict),
        );
    }
}
