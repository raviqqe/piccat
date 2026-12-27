//! A token interceptor.

use crate::{Signer, SignerError, grpc::client_token::sign_token};
use alloc::sync::Arc;
use core::time::Duration;
use http::header::AUTHORIZATION;
use piccat_core::Timer;
use tokio::{select, spawn, sync::watch};
use tonic::{
    Request, Status,
    metadata::{Ascii, MetadataValue},
    service::Interceptor,
};
use tracing::error;

const REFRESH_INTERVAL: Duration = Duration::from_mins(1);

/// An interceptor that attaches a token to every request.
#[derive(Clone, Debug)]
pub struct TokenInterceptor {
    token: watch::Receiver<MetadataValue<Ascii>>,
}

impl TokenInterceptor {
    /// Creates an interceptor and refreshes its token in the background until all its clones drop.
    pub async fn new(
        signer: Arc<dyn Signer + Send + Sync>,
        audience: String,
        timer: Arc<dyn Timer + Send + Sync>,
    ) -> Result<Self, SignerError> {
        let (sender, token) =
            watch::channel(create_metadata(signer.as_ref(), &audience, timer.as_ref()).await?);

        spawn(async move {
            select! {
                () = sender.closed() => {}
                () = refresh_token(&sender, signer.as_ref(), &audience, timer.as_ref()) => {}
            }
        });

        Ok(Self { token })
    }
}

impl Interceptor for TokenInterceptor {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        request
            .metadata_mut()
            .insert(AUTHORIZATION.as_str(), self.token.borrow().clone());

        Ok(request)
    }
}

async fn refresh_token(
    sender: &watch::Sender<MetadataValue<Ascii>>,
    signer: &(dyn Signer + Send + Sync),
    audience: &str,
    timer: &(dyn Timer + Send + Sync),
) {
    loop {
        timer.sleep(REFRESH_INTERVAL).await;

        match create_metadata(signer, audience, timer).await {
            Ok(token) => {
                sender.send_replace(token);
            }
            Err(error) => error!(%error, "refreshing client token failed"),
        }
    }
}

async fn create_metadata(
    signer: &(dyn Signer + Send + Sync),
    audience: &str,
    timer: &(dyn Timer + Send + Sync),
) -> Result<MetadataValue<Ascii>, SignerError> {
    let mut value = MetadataValue::try_from(format!(
        "Bearer {}",
        sign_token(signer, audience, timer.now().await).await?
    ))
    .expect("ASCII token");

    value.set_sensitive(true);

    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        LocalSigner, StubSigner,
        grpc::client_token::verify_token,
        test::{AUDIENCE, ED25519_KEY},
    };
    use jiff::Timestamp;
    use piccat_core::StubTimer;
    use tokio::{task::yield_now, time::timeout};

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    fn issue_time() -> Timestamp {
        "2026-01-01T00:00:00Z".parse().unwrap()
    }

    fn create_signer(
        results: impl IntoIterator<Item = Result<Vec<u8>, SignerError>>,
    ) -> Arc<StubSigner> {
        StubSigner::new(
            LocalSigner::from_pem(&ED25519_KEY)
                .unwrap()
                .public_key()
                .clone(),
            results,
        )
        .into()
    }

    fn token(interceptor: &TokenInterceptor) -> String {
        interceptor
            .clone()
            .call(Request::new(()))
            .unwrap()
            .metadata()
            .get("authorization")
            .unwrap()
            .to_str()
            .unwrap()
            .into()
    }

    async fn expected_token(signature: &[u8], time: Timestamp) -> String {
        format!(
            "Bearer {}",
            sign_token(
                create_signer([Ok(signature.into())]).as_ref(),
                AUDIENCE,
                time
            )
            .await
            .unwrap()
        )
    }

    async fn wait_for_refresh(interceptor: &mut TokenInterceptor) {
        timeout(TEST_TIMEOUT, interceptor.token.changed())
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn attach_token() {
        let signer = Arc::new(LocalSigner::from_pem(&ED25519_KEY).unwrap());

        assert_eq!(
            verify_token(
                token(
                    &TokenInterceptor::new(
                        signer.clone(),
                        AUDIENCE.into(),
                        Arc::new(StubTimer::new(vec![issue_time()])),
                    )
                    .await
                    .unwrap()
                )
                .strip_prefix("Bearer ")
                .unwrap(),
                AUDIENCE,
                issue_time(),
            ),
            Ok(signer.public_key().client_id()),
        );
    }

    #[tokio::test]
    async fn hide_token_from_debug_output() {
        let interceptor = TokenInterceptor::new(
            create_signer([Ok(b"foo".into())]),
            AUDIENCE.into(),
            Arc::new(StubTimer::new(vec![])),
        )
        .await
        .unwrap();

        assert!(!format!("{interceptor:?}").contains("Bearer"));
    }

    #[tokio::test]
    async fn fail_on_first_signing_failure() {
        assert_eq!(
            TokenInterceptor::new(
                create_signer([Err(SignerError::Sign)]),
                AUDIENCE.into(),
                Arc::new(StubTimer::new(vec![])),
            )
            .await
            .err(),
            Some(SignerError::Sign),
        );
    }

    #[tokio::test]
    async fn refresh_token_every_minute() {
        let times = [0, 60].map(|seconds| issue_time() + Duration::from_secs(seconds));
        let timer = Arc::new(StubTimer::new(times.into()));
        let mut interceptor = TokenInterceptor::new(
            create_signer([Ok(b"foo".into()), Ok(b"bar".into())]),
            AUDIENCE.into(),
            timer.clone(),
        )
        .await
        .unwrap();

        assert_eq!(token(&interceptor), expected_token(b"foo", times[0]).await);

        wait_for_refresh(&mut interceptor).await;

        assert_eq!(token(&interceptor), expected_token(b"bar", times[1]).await);
        assert_eq!(timer.sleep_durations().await[0], Duration::from_mins(1));
    }

    #[tokio::test]
    async fn keep_token_and_retry_on_failure() {
        let times = [0, 60, 120, 180].map(|seconds| issue_time() + Duration::from_secs(seconds));
        let mut interceptor = TokenInterceptor::new(
            create_signer([
                Ok(b"foo".into()),
                Err(SignerError::Sign),
                Err(SignerError::Sign),
                Ok(b"bar".into()),
            ]),
            AUDIENCE.into(),
            Arc::new(StubTimer::new(times.into())),
        )
        .await
        .unwrap();

        assert_eq!(token(&interceptor), expected_token(b"foo", times[0]).await);

        // Failures do not publish anything, so the next change is the last signature.
        wait_for_refresh(&mut interceptor).await;

        assert_eq!(token(&interceptor), expected_token(b"bar", times[3]).await);
    }

    #[tokio::test]
    async fn attach_current_token_during_signing() {
        // The signer never finishes its second signature.
        let interceptor = TokenInterceptor::new(
            create_signer([Ok(b"foo".into())]),
            AUDIENCE.into(),
            Arc::new(StubTimer::new(vec![issue_time()])),
        )
        .await
        .unwrap();

        yield_now().await;

        assert_eq!(
            token(&interceptor),
            expected_token(b"foo", issue_time()).await
        );
    }

    #[tokio::test]
    async fn stop_refreshing_after_drop() {
        let signer = create_signer([Ok(b"foo".into())]);

        drop(
            TokenInterceptor::new(
                signer.clone(),
                AUDIENCE.into(),
                Arc::new(StubTimer::new(vec![])),
            )
            .await
            .unwrap(),
        );

        timeout(TEST_TIMEOUT, async {
            while Arc::strong_count(&signer) > 1 {
                yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}
