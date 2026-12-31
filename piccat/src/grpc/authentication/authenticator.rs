//! An authenticator.

use super::error::AuthenticationError;
use crate::{
    Client, ClientList,
    grpc::client_token::{TOKEN_PREFIX, decode_client_id, verify_token},
};
use alloc::sync::Arc;
use http::{HeaderMap, header::AUTHORIZATION};
use piccat_core::Timer;

const MAX_TOKEN_LENGTH: usize = 1024;

/// A client authenticator.
pub struct Authenticator {
    client_list: Arc<ClientList>,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl Authenticator {
    /// Creates an authenticator.
    pub const fn new(client_list: Arc<ClientList>, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { client_list, timer }
    }

    pub(super) async fn authenticate(
        &self,
        headers: &HeaderMap,
    ) -> Result<Arc<Client>, AuthenticationError> {
        let token = headers
            .get(AUTHORIZATION)
            .ok_or(AuthenticationError::MissingToken)?
            .to_str()
            .ok()
            .and_then(|value| value.strip_prefix(TOKEN_PREFIX))
            .ok_or(AuthenticationError::MalformedMetadata)?;

        if token.len() > MAX_TOKEN_LENGTH {
            return Err(AuthenticationError::TokenTooLong);
        }

        let id = decode_client_id(token)?;
        let (client, key) = self
            .client_list
            .client(&id)
            .zip(self.client_list.public_key(&id))
            .ok_or(AuthenticationError::UnknownClient(id))?;

        verify_token(token, key, self.timer.now().await)?;

        Ok(client.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        grpc::client_token::{ClientTokenError, sign_token},
        test::{
            LIVE_ACCOUNT, create_authenticator, create_client_list, create_headers, create_token,
            issue_time,
        },
    };
    use async_trait::async_trait;
    use core::time::Duration;
    use http::HeaderValue;
    use jiff::Timestamp;
    use jsonwebtoken::errors::ErrorKind;
    use piccat_core::{
        ClockTimer, LocalSigner, PublicKey, Signer, SignerError, StubTimer,
        test::{ECDSA_P256_KEY, ED25519_KEY},
    };

    struct Impersonator {
        client: LocalSigner,
        signer: LocalSigner,
    }

    #[async_trait]
    impl Signer for Impersonator {
        fn public_key(&self) -> &PublicKey {
            self.client.public_key()
        }

        async fn sign(&self, message: &[u8]) -> Result<Vec<u8>, SignerError> {
            self.signer.sign(message).await
        }
    }

    fn clients() -> [(&'static str, &'static [u8]); 2] {
        [("bar", &ECDSA_P256_KEY), ("foo", &ED25519_KEY)]
    }

    fn create_authenticator_with_clients() -> Authenticator {
        Authenticator::new(
            create_client_list(&clients()).into(),
            Arc::new(ClockTimer::new()),
        )
    }

    async fn authenticate(headers: &HeaderMap) -> Result<Arc<Client>, AuthenticationError> {
        create_authenticator().authenticate(headers).await
    }

    #[tokio::test]
    async fn authenticate_registered_client() {
        for (label, key) in clients() {
            let client = create_authenticator_with_clients()
                .authenticate(&create_headers(&format!(
                    "Bearer {}",
                    create_token(key, Timestamp::now()).await
                )))
                .await
                .unwrap();

            assert_eq!(client.label(), label);
            assert_eq!(client.account(), LIVE_ACCOUNT);
        }
    }

    #[tokio::test]
    async fn read_time_from_timer() {
        for (time, result) in [
            (issue_time(), Ok(())),
            (
                issue_time() + Duration::from_hours(1),
                Err(ClientTokenError::Expired.into()),
            ),
        ] {
            assert_eq!(
                Authenticator::new(
                    create_client_list(&[("foo", &ED25519_KEY)]).into(),
                    Arc::new(StubTimer::new(vec![time])),
                )
                .authenticate(&create_headers(&format!(
                    "Bearer {}",
                    create_token(&ED25519_KEY, issue_time()).await
                )))
                .await
                .map(|_| ()),
                result,
            );
        }
    }

    #[tokio::test]
    async fn reject_unknown_client() {
        assert_eq!(
            authenticate(&create_headers(&format!(
                "Bearer {}",
                create_token(&ECDSA_P256_KEY, Timestamp::now()).await
            )))
            .await,
            Err(AuthenticationError::UnknownClient(
                LocalSigner::from_pem(&ECDSA_P256_KEY)
                    .unwrap()
                    .public_key()
                    .into()
            )),
        );
    }

    #[tokio::test]
    async fn reject_unknown_client_with_invalid_signature() {
        let mut token = create_token(&ECDSA_P256_KEY, Timestamp::now()).await;
        token.replace_range(token.len() - 8..token.len() - 4, "AAAA");

        assert_eq!(
            authenticate(&create_headers(&format!("Bearer {token}"))).await,
            Err(AuthenticationError::UnknownClient(
                LocalSigner::from_pem(&ECDSA_P256_KEY)
                    .unwrap()
                    .public_key()
                    .into()
            )),
        );
    }

    #[tokio::test]
    async fn reject_signature_of_other_client() {
        let [client, signer] = clients().map(|(_, key)| LocalSigner::from_pem(key).unwrap());

        assert_eq!(
            create_authenticator_with_clients()
                .authenticate(&create_headers(&format!(
                    "Bearer {}",
                    sign_token(&Impersonator { client, signer }, Timestamp::now())
                        .await
                        .unwrap()
                )))
                .await,
            Err(ClientTokenError::Jwt(ErrorKind::InvalidSignature.into()).into()),
        );
    }

    #[tokio::test]
    async fn reject_missing_token() {
        assert_eq!(
            authenticate(&HeaderMap::new()).await,
            Err(AuthenticationError::MissingToken),
        );
    }

    #[tokio::test]
    async fn reject_malformed_metadata() {
        let token = create_token(&ED25519_KEY, Timestamp::now()).await;

        for headers in [
            create_headers(""),
            create_headers(&token),
            create_headers(&format!("bearer {token}")),
            create_headers(&format!("Basic {token}")),
            [(
                AUTHORIZATION,
                HeaderValue::from_bytes(b"Bearer \xff").unwrap(),
            )]
            .into_iter()
            .collect(),
        ] {
            assert_eq!(
                authenticate(&headers).await,
                Err(AuthenticationError::MalformedMetadata),
            );
        }
    }

    #[tokio::test]
    async fn reject_malformed_token() {
        assert_eq!(
            authenticate(&create_headers("Bearer foo")).await,
            Err(ClientTokenError::Jwt(ErrorKind::InvalidToken.into()).into()),
        );
        assert!(matches!(
            authenticate(&create_headers(
                &["Bearer ", " ", &create_token(&ED25519_KEY, Timestamp::now()).await].concat(),
            ))
            .await,
            Err(AuthenticationError::ClientToken(ClientTokenError::Jwt(error)))
                if matches!(error.kind(), ErrorKind::Base64(_)),
        ));
    }

    #[tokio::test]
    async fn reject_too_long_token() {
        for (length, error) in [
            (
                MAX_TOKEN_LENGTH,
                ClientTokenError::Jwt(ErrorKind::InvalidToken.into()).into(),
            ),
            (MAX_TOKEN_LENGTH + 1, AuthenticationError::TokenTooLong),
        ] {
            assert_eq!(
                authenticate(&create_headers(&format!("Bearer {}", "A".repeat(length)))).await,
                Err(error),
            );
        }
    }
}
