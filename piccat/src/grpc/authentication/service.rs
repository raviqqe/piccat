//! An authentication service.

use super::Authenticator;
use crate::Client;
use alloc::sync::Arc;
use core::{
    future::Future,
    mem::replace,
    pin::Pin,
    task::{Context, Poll},
};
use http::{Request, Response};
use tonic::{Status, server::NamedService};
use tower_service::Service;
use tracing::warn;

/// An authentication service.
#[derive(Clone)]
pub struct AuthenticationService<S> {
    inner: S,
    authenticator: Arc<Authenticator>,
}

impl<S> AuthenticationService<S> {
    pub(in crate::grpc) const fn new(inner: S, authenticator: Arc<Authenticator>) -> Self {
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

fn unauthenticated() -> Status {
    Status::unauthenticated("authentication failed")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        grpc::create_server,
        test::{
            create_authenticator, create_default_service, create_headers, create_token, issue_time,
        },
    };
    use http::HeaderMap;
    use jiff::Timestamp;
    use piccat_core::test::{ED25519_KEY, ML_DSA_65_KEY};
    use prost::Message;
    use prost_types::FileDescriptorSet;
    use tonic::{Code, body::Body};

    // Lists all calls in the protocol so that the tests cover new ones too.
    fn paths() -> Vec<String> {
        let paths = FileDescriptorSet::decode(
            include_bytes!(concat!(env!("OUT_DIR"), "/descriptors.bin")).as_slice(),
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
            create_server(create_default_service().await, create_authenticator())
                .call(request)
                .await
                .unwrap()
                .headers(),
        )
        .unwrap_or_else(|| Status::ok(""))
    }

    #[tokio::test]
    async fn accept_all_calls_with_token() {
        let headers = create_headers(&format!(
            "Bearer {}",
            create_token(&ED25519_KEY, Timestamp::now()).await
        ));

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
            create_headers("Bearer foo"),
            create_headers(&format!(
                "Bearer {}",
                create_token(&ED25519_KEY, issue_time()).await
            )),
            create_headers(&format!(
                "Bearer {}",
                create_token(&ML_DSA_65_KEY, Timestamp::now()).await
            )),
        ] {
            let status = call("/piccat.v1.BrokerService/IsPaper", headers).await;

            assert_eq!(status.code(), Code::Unauthenticated);
            assert_eq!(status.message(), "authentication failed");
        }
    }
}
