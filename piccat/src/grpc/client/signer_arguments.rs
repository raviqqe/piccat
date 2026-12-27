//! Command line arguments of a signer.

use crate::{ClientId, LocalSigner, Signer, SignerError};
use alloc::sync::Arc;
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
    pub async fn signer(&self) -> Result<Arc<dyn Signer + Send + Sync>, SignerError> {
        #[cfg(feature = "aws")]
        if let Some(id) = &self.piccat_kms_key_id {
            return Ok(Arc::new(crate::KmsSigner::try_new(id).await?));
        }

        Ok(Arc::new(
            LocalSigner::read(
                self.piccat_key_path
                    .as_deref()
                    .ok_or(SignerError::MissingKey)?,
            )
            .await?,
        ))
    }

    /// Returns a client ID.
    pub async fn client_id(&self) -> Result<ClientId, SignerError> {
        Ok(self.signer().await?.public_key().client_id())
    }
}
