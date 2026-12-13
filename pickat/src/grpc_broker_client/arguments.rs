//! gRPC broker client arguments.

use crate::{ClientError, GrpcBrokerClient};
use duration_string::DurationString;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};
use uuid::Uuid;

const DEFAULT_PICKAT_ENDPOINT: &str = "http://localhost:50051";
const DEFAULT_PICKAT_CONNECT_TIMEOUT: &str = "10s";
const DEFAULT_PICKAT_REQUEST_TIMEOUT: &str = "30s";
const DEFAULT_PICKAT_KEEP_ALIVE_INTERVAL: &str = "30s";
const DEFAULT_PICKAT_KEEP_ALIVE_TIMEOUT: &str = "10s";

/// Command line arguments of a gRPC broker client.
#[derive(clap::Args)]
pub struct GrpcBrokerClientArguments {
    /// The Pickat endpoint.
    #[arg(long, env, default_value = DEFAULT_PICKAT_ENDPOINT)]
    pickat_endpoint: String,
    /// A CA certificate for Pickat.
    #[arg(long, env)]
    pickat_tls_ca: Option<String>,
    /// A TLS domain of Pickat.
    #[arg(long, env)]
    pickat_tls_domain: Option<String>,
    /// A timeout for connecting to Pickat.
    #[arg(long, env, default_value = DEFAULT_PICKAT_CONNECT_TIMEOUT)]
    pickat_connect_timeout: DurationString,
    /// A timeout for each request to Pickat.
    #[arg(long, env, default_value = DEFAULT_PICKAT_REQUEST_TIMEOUT)]
    pickat_request_timeout: DurationString,
    /// An HTTP/2 keep-alive interval for Pickat.
    #[arg(long, env, default_value = DEFAULT_PICKAT_KEEP_ALIVE_INTERVAL)]
    pickat_keep_alive_interval: DurationString,
    /// An HTTP/2 keep-alive timeout for Pickat.
    #[arg(long, env, default_value = DEFAULT_PICKAT_KEEP_ALIVE_TIMEOUT)]
    pickat_keep_alive_timeout: DurationString,
    /// The Pickat account.
    #[arg(long, env)]
    pickat_account: Uuid,
}

impl GrpcBrokerClientArguments {
    /// Returns an endpoint.
    pub const fn endpoint(&self) -> &str {
        self.pickat_endpoint.as_str()
    }

    /// Connects a client.
    pub async fn connect(&self) -> Result<GrpcBrokerClient, ClientError> {
        GrpcBrokerClient::new(
            self.create_endpoint()?.connect().await?,
            self.pickat_account,
        )
    }

    fn tls_config(&self) -> Option<ClientTlsConfig> {
        let config = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(self.pickat_tls_ca.as_deref()?));

        Some(if let Some(domain) = self.pickat_tls_domain.as_deref() {
            config.domain_name(domain)
        } else {
            config
        })
    }

    fn create_endpoint(&self) -> Result<Endpoint, ClientError> {
        let endpoint = Endpoint::from_shared(self.pickat_endpoint.clone())?
            .connect_timeout(self.pickat_connect_timeout.into())
            .timeout(self.pickat_request_timeout.into())
            .http2_keep_alive_interval(self.pickat_keep_alive_interval.into())
            .keep_alive_timeout(self.pickat_keep_alive_timeout.into())
            .keep_alive_while_idle(true);

        let Some(tls_config) = self.tls_config() else {
            return Ok(endpoint);
        };

        if endpoint.uri().scheme_str() != Some("https") {
            return Err(ClientError::TlsWithoutHttps);
        }

        Ok(endpoint.tls_config(tls_config)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{CommandFactory, Parser};
    use core::iter::once;

    #[derive(clap::Parser)]
    struct Arguments {
        #[command(flatten)]
        pickat: GrpcBrokerClientArguments,
    }

    fn parse_arguments(options: impl IntoIterator<Item = String>) -> GrpcBrokerClientArguments {
        Arguments::parse_from(
            [
                "pickat".to_owned(),
                "--pickat-account=00000000-0000-0000-0000-000000000000".to_owned(),
            ]
            .into_iter()
            .chain(options),
        )
        .pickat
    }

    #[test]
    fn verify_arguments() {
        Arguments::command().debug_assert();
    }

    #[test]
    fn return_endpoint() {
        assert_eq!(
            parse_arguments(["--pickat-endpoint=http://pickat:50051".to_owned()]).endpoint(),
            "http://pickat:50051"
        );
    }

    mod tls {
        use super::*;

        fn arguments(
            pickat_endpoint: &str,
            pickat_tls_ca: Option<&str>,
            pickat_tls_domain: Option<&str>,
        ) -> GrpcBrokerClientArguments {
            parse_arguments(
                once(format!("--pickat-endpoint={pickat_endpoint}"))
                    .chain(
                        pickat_tls_ca.map(|certificate| format!("--pickat-tls-ca={certificate}")),
                    )
                    .chain(pickat_tls_domain.map(|domain| format!("--pickat-tls-domain={domain}"))),
            )
        }

        #[test]
        fn enable_with_ca_certificate() {
            assert!(
                arguments("https://pickat:50051", Some("certificate"), Some("pickat"))
                    .tls_config()
                    .is_some()
            );
        }

        #[test]
        fn enable_without_domain() {
            assert!(
                arguments("https://pickat:50051", Some("certificate"), None)
                    .tls_config()
                    .is_some()
            );
        }

        #[test]
        fn disable_without_ca_certificate() {
            assert!(
                arguments("https://pickat:50051", None, Some("pickat"))
                    .tls_config()
                    .is_none()
            );
        }

        #[test]
        fn build_plain_endpoint() {
            assert!(
                arguments("http://pickat:50051", None, None)
                    .create_endpoint()
                    .is_ok()
            );
        }

        #[test]
        fn build_tls_endpoint() {
            assert!(
                arguments("https://pickat:50051", Some("certificate"), None)
                    .create_endpoint()
                    .is_ok()
            );
        }

        #[test]
        fn reject_tls_endpoint_without_https() {
            assert!(matches!(
                arguments("http://pickat:50051", Some("certificate"), None).create_endpoint(),
                Err(ClientError::TlsWithoutHttps)
            ));
        }
    }

    mod connection {
        use super::*;
        use crate::BrokerClient;
        use core::time::Duration;
        use tokio::{net::TcpListener, time::timeout};
        use tonic::Code;

        const TEST_TIMEOUT: Duration = Duration::from_secs(5);

        // The listener never accepts connections, so the client gets no responses.
        async fn create_client(
            options: impl IntoIterator<Item = String>,
        ) -> (GrpcBrokerClient, TcpListener) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

            (
                parse_arguments(
                    once(format!(
                        "--pickat-endpoint=http://{}",
                        listener.local_addr().unwrap()
                    ))
                    .chain(options),
                )
                .connect()
                .await
                .unwrap(),
                listener,
            )
        }

        #[test]
        fn set_connect_timeout() {
            assert_eq!(
                parse_arguments([
                    "--pickat-endpoint=http://pickat:50051".to_owned(),
                    "--pickat-connect-timeout=42s".to_owned(),
                ])
                .create_endpoint()
                .unwrap()
                .get_connect_timeout(),
                Some(Duration::from_secs(42)),
            );
        }

        #[tokio::test]
        async fn time_out_unanswered_request() {
            let (client, _listener) =
                create_client(["--pickat-request-timeout=10ms".to_owned()]).await;

            assert!(matches!(
                timeout(TEST_TIMEOUT, client.portfolio()).await.unwrap(),
                Err(ClientError::Status(status)) if status.code() == Code::Cancelled,
            ));
        }

        #[tokio::test]
        async fn fail_request_on_unanswered_keep_alive() {
            let (client, _listener) = create_client([
                "--pickat-request-timeout=1h".to_owned(),
                "--pickat-keep-alive-interval=10ms".to_owned(),
                "--pickat-keep-alive-timeout=10ms".to_owned(),
            ])
            .await;

            assert!(matches!(
                timeout(TEST_TIMEOUT, client.portfolio()).await.unwrap(),
                Err(ClientError::Status(status)) if status.code() == Code::Unavailable,
            ));
        }
    }
}
