//! Client authentication.

mod error;

pub use self::error::AuthenticationError;
use super::client_token::{TOKEN_PREFIX, verify_token};
use crate::{Client, ClientList};
use alloc::sync::Arc;
use core::{
    future::Future,
    mem::replace,
    pin::Pin,
    task::{Context, Poll},
};
use http::{HeaderMap, Request, Response, header::AUTHORIZATION};
use piccat_core::Timer;
use tonic::{Status, server::NamedService};
use tower_service::Service;
use tracing::warn;

const MAX_TOKEN_LENGTH: usize = 8192;

/// A client authenticator.
pub struct Authenticator {
    client_list: Arc<ClientList>,
    audience: String,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl Authenticator {
    /// Creates an authenticator.
    pub const fn new(
        client_list: Arc<ClientList>,
        audience: String,
        timer: Arc<dyn Timer + Send + Sync>,
    ) -> Self {
        Self {
            client_list,
            audience,
            timer,
        }
    }

    async fn authenticate(&self, headers: &HeaderMap) -> Result<Arc<Client>, AuthenticationError> {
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

        let id = verify_token(token, &self.audience, self.timer.now().await)?;

        self.client_list
            .client(&id)
            .cloned()
            .ok_or(AuthenticationError::UnknownClient(id))
    }
}

/// A gRPC service that authenticates every call before an inner service.
///
/// The inner service finds a client in extensions of requests.
#[derive(Clone)]
pub struct AuthenticationService<S> {
    inner: S,
    authenticator: Arc<Authenticator>,
}

impl<S> AuthenticationService<S> {
    pub(super) const fn new(inner: S, authenticator: Arc<Authenticator>) -> Self {
        Self {
            inner,
            authenticator,
        }
    }
}

impl<S: NamedService> NamedService for AuthenticationService<S> {
    const NAME: &'static str = S::NAME;
}

impl<
    S: Service<Request<RequestBody>, Response = Response<ResponseBody>> + Clone + Send + 'static,
    RequestBody: Send + 'static,
    ResponseBody: Default,
> Service<Request<RequestBody>> for AuthenticationService<S>
where
    S::Future: Send,
{
    type Response = Response<ResponseBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: Request<RequestBody>) -> Self::Future {
        // Only the current inner service is ready, but not its clone.
        let inner = self.inner.clone();
        let mut inner = replace(&mut self.inner, inner);
        let authenticator = self.authenticator.clone();

        Box::pin(async move {
            let (mut parts, body) = request.into_parts();

            match authenticator.authenticate(&parts.headers).await {
                Ok(client) => {
                    parts.extensions.insert(client);

                    inner.call(Request::from_parts(parts, body)).await
                }
                Err(error) => {
                    warn!(%error, "client authentication failed");

                    Ok(unauthenticated().into_http())
                }
            }
        })
    }
}

/// Returns a client that made a request.
pub fn authenticated_client<T>(request: &tonic::Request<T>) -> Result<&Client, Status> {
    request
        .extensions()
        .get::<Arc<Client>>()
        .map(AsRef::as_ref)
        .ok_or_else(unauthenticated)
}

// Clients must not learn why their authentication failed.
fn unauthenticated() -> Status {
    Status::unauthenticated("authentication failed")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        LocalSigner, PublicKeyError, Signer,
        grpc::client_token::{ClientTokenError, sign_token},
        test::{
            AUDIENCE, ED25519_KEY, ED25519_TOKEN, LIVE_ACCOUNT, ML_DSA_65_KEY,
            create_authenticator, create_default_service, issue_time, sample_client_list,
        },
    };
    use core::time::Duration;
    use http::HeaderValue;
    use jiff::Timestamp;
    use piccat_core::StubTimer;
    use prost::Message;
    use prost_types::FileDescriptorSet;
    use tonic::{Code, body::Body};

    async fn create_token(pem: &[u8]) -> String {
        sign_token(
            &LocalSigner::from_pem(pem).unwrap(),
            AUDIENCE,
            Timestamp::now(),
        )
        .await
        .unwrap()
    }

    fn headers(authorization: &str) -> HeaderMap {
        [(AUTHORIZATION, HeaderValue::from_str(authorization).unwrap())]
            .into_iter()
            .collect()
    }

    async fn authenticate(headers: &HeaderMap) -> Result<Arc<Client>, AuthenticationError> {
        create_authenticator().authenticate(headers).await
    }

    #[tokio::test]
    async fn authenticate_registered_client() {
        let client = authenticate(&headers(&format!(
            "Bearer {}",
            create_token(&ED25519_KEY).await
        )))
        .await
        .unwrap();

        assert_eq!(client.label(), "foo");
        assert_eq!(client.account(), LIVE_ACCOUNT);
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
                    sample_client_list().into(),
                    AUDIENCE.into(),
                    Arc::new(StubTimer::new(vec![time])),
                )
                .authenticate(&headers(&format!("Bearer {ED25519_TOKEN}")))
                .await
                .map(|_| ()),
                result,
            );
        }
    }

    #[tokio::test]
    async fn reject_unknown_client() {
        assert_eq!(
            authenticate(&headers(&format!(
                "Bearer {}",
                create_token(&ML_DSA_65_KEY).await
            )))
            .await,
            Err(AuthenticationError::UnknownClient(
                LocalSigner::from_pem(&ML_DSA_65_KEY)
                    .unwrap()
                    .public_key()
                    .client_id()
            )),
        );
    }

    #[tokio::test]
    async fn reject_unknown_client_with_invalid_signature() {
        let mut token = create_token(&ML_DSA_65_KEY).await;
        token.replace_range(token.len() - 8..token.len() - 4, "AAAA");

        assert_eq!(
            authenticate(&headers(&format!("Bearer {token}"))).await,
            Err(ClientTokenError::from(PublicKeyError::InvalidSignature).into()),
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
        let token = create_token(&ED25519_KEY).await;

        for headers in [
            headers(""),
            headers(&token),
            headers(&format!("bearer {token}")),
            headers(&format!("Basic {token}")),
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
        let token = create_token(&ED25519_KEY).await;

        for token in ["foo", &format!(" {token}")] {
            assert_eq!(
                authenticate(&headers(&format!("Bearer {token}"))).await,
                Err(ClientTokenError::Malformed.into()),
            );
        }
    }

    #[tokio::test]
    async fn reject_too_long_token() {
        for (length, error) in [
            (MAX_TOKEN_LENGTH, ClientTokenError::Malformed.into()),
            (MAX_TOKEN_LENGTH + 1, AuthenticationError::TokenTooLong),
        ] {
            assert_eq!(
                authenticate(&headers(&format!("Bearer {}", "A".repeat(length)))).await,
                Err(error),
            );
        }
    }

    mod service {
        use super::*;

        // Lists all calls in the protocol so that the tests cover new ones too.
        fn paths() -> Vec<String> {
            let paths = FileDescriptorSet::decode(
                include_bytes!(concat!(env!("OUT_DIR"), "/descriptor_set.bin")).as_slice(),
            )
            .unwrap()
            .file
            .iter()
            .flat_map(|file| {
                file.service.iter().flat_map(|service| {
                    service.method.iter().map(|method| {
                        format!("/{}.{}/{}", file.package(), service.name(), method.name())
                    })
                })
            })
            .collect::<Vec<_>>();

            assert!(paths.contains(&"/piccat.v1.BrokerService/StreamBars".into()));

            paths
        }

        async fn call(path: &str, headers: HeaderMap) -> Status {
            // This body is an empty message.
            let mut request = Request::builder()
                .uri(path)
                .body(Body::new("\0".repeat(5)))
                .unwrap();
            *request.headers_mut() = headers;

            Status::from_header_map(
                create_default_service()
                    .await
                    .into_server(create_authenticator())
                    .call(request)
                    .await
                    .unwrap()
                    .headers(),
            )
            .unwrap_or_else(|| Status::ok(""))
        }

        #[tokio::test]
        async fn accept_all_calls_with_token() {
            let headers = headers(&format!("Bearer {}", create_token(&ED25519_KEY).await));

            for path in paths() {
                let code = call(&path, headers.clone()).await.code();

                assert!(
                    ![Code::Unauthenticated, Code::Unimplemented].contains(&code),
                    "{path}: {code:?}",
                );
            }
        }

        #[tokio::test]
        async fn reject_all_calls_without_token() {
            for path in paths() {
                assert_eq!(
                    call(&path, HeaderMap::new()).await.code(),
                    Code::Unauthenticated,
                    "{path}",
                );
            }
        }

        #[tokio::test]
        async fn hide_reason_for_rejection() {
            for headers in [
                HeaderMap::new(),
                headers("Bearer foo"),
                headers(&format!("Bearer {ED25519_TOKEN}")),
                headers(&format!("Bearer {}", create_token(&ML_DSA_65_KEY).await)),
            ] {
                let status = call("/piccat.v1.BrokerService/IsPaper", headers).await;

                assert_eq!(status.code(), Code::Unauthenticated);
                assert_eq!(status.message(), "authentication failed");
            }
        }
    }
}
