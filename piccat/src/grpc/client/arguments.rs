//! gRPC broker client arguments.

use super::{BrokerClient, SignerArguments};
use crate::ClientError;
use alloc::sync::Arc;
use clap::builder::NonEmptyStringValueParser;
use core::net::IpAddr;
use duration_string::DurationString;
use http::{Uri, uri::Scheme};
use piccat_core::Timer;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};
use tracing::warn;

const DEFAULT_PICCAT_ENDPOINT: &str = "http://localhost:50051";
const DEFAULT_PICCAT_CONNECT_TIMEOUT: &str = "10s";
const DEFAULT_PICCAT_REQUEST_TIMEOUT: &str = "30s";
const DEFAULT_PICCAT_KEEP_ALIVE_INTERVAL: &str = "30s";
const DEFAULT_PICCAT_KEEP_ALIVE_TIMEOUT: &str = "10s";

/// Command line arguments of a gRPC broker client.
#[derive(clap::Args)]
pub struct BrokerClientArguments {
    /// The Piccat endpoint.
    #[arg(long, env, default_value = DEFAULT_PICCAT_ENDPOINT)]
    piccat_endpoint: String,
    /// A CA certificate for Piccat.
    #[arg(long, env)]
    piccat_tls_ca: Option<String>,
    /// A TLS domain of Piccat, which requires a CA certificate.
    #[arg(long, env, requires = "piccat_tls_ca")]
    piccat_tls_domain: Option<String>,
    /// A timeout for connecting to Piccat.
    #[arg(long, env, default_value = DEFAULT_PICCAT_CONNECT_TIMEOUT)]
    piccat_connect_timeout: DurationString,
    /// A timeout for each request to Piccat.
    #[arg(long, env, default_value = DEFAULT_PICCAT_REQUEST_TIMEOUT)]
    piccat_request_timeout: DurationString,
    /// An HTTP/2 keep-alive interval for Piccat.
    #[arg(long, env, default_value = DEFAULT_PICCAT_KEEP_ALIVE_INTERVAL)]
    piccat_keep_alive_interval: DurationString,
    /// An HTTP/2 keep-alive timeout for Piccat.
    #[arg(long, env, default_value = DEFAULT_PICCAT_KEEP_ALIVE_TIMEOUT)]
    piccat_keep_alive_timeout: DurationString,
    /// An audience of client tokens, which is the same as one of Piccat.
    #[arg(long, env, value_parser = NonEmptyStringValueParser::new())]
    piccat_audience: String,
    #[command(flatten)]
    signer: SignerArguments,
}

impl BrokerClientArguments {
    /// Returns an endpoint.
    pub const fn endpoint(&self) -> &str {
        self.piccat_endpoint.as_str()
    }

    /// Connects a client.
    pub async fn connect(
        &self,
        timer: Arc<dyn Timer + Send + Sync>,
    ) -> Result<BrokerClient, ClientError> {
        let endpoint = self.create_endpoint()?;

        if is_exposed(endpoint.uri()) {
            warn!(
                endpoint = self.piccat_endpoint,
                "client tokens sent in plain text over network",
            );
        }

        Ok(BrokerClient::new(
            endpoint.connect().await?,
            self.signer.signer().await?,
            self.piccat_audience.clone(),
            timer,
        )
        .await?)
    }

    fn tls_config(&self) -> Option<ClientTlsConfig> {
        let config = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(self.piccat_tls_ca.as_deref()?));

        Some(if let Some(domain) = self.piccat_tls_domain.as_deref() {
            config.domain_name(domain)
        } else {
            config
        })
    }

    fn create_endpoint(&self) -> Result<Endpoint, ClientError> {
        let endpoint = Endpoint::from_shared(self.piccat_endpoint.clone())?
            .connect_timeout(self.piccat_connect_timeout.into())
            .timeout(self.piccat_request_timeout.into())
            .http2_keep_alive_interval(self.piccat_keep_alive_interval.into())
            .keep_alive_timeout(self.piccat_keep_alive_timeout.into())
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

fn is_exposed(uri: &Uri) -> bool {
    uri.scheme() != Some(&Scheme::HTTPS)
        && !uri.host().is_some_and(|host| {
            host.eq_ignore_ascii_case("localhost")
                || host
                    .trim_matches(['[', ']'])
                    .parse::<IpAddr>()
                    .is_ok_and(|address| address.is_loopback())
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::AUDIENCE;
    use clap::{CommandFactory, Parser, error::ErrorKind};
    use core::iter::once;

    #[derive(clap::Parser)]
    struct Arguments {
        #[command(flatten)]
        piccat: BrokerClientArguments,
    }

    fn parse_arguments(options: impl IntoIterator<Item = String>) -> BrokerClientArguments {
        parse_arguments_with_key("key.pem", options)
    }

    fn parse_arguments_with_key(
        path: &str,
        options: impl IntoIterator<Item = String>,
    ) -> BrokerClientArguments {
        Arguments::parse_from(
            [
                "piccat".to_owned(),
                format!("--piccat-audience={AUDIENCE}"),
                format!("--piccat-key-path={path}"),
            ]
            .into_iter()
            .chain(options),
        )
        .piccat
    }

    #[test]
    fn verify_arguments() {
        Arguments::command().debug_assert();
    }

    #[test]
    fn return_endpoint() {
        assert_eq!(
            parse_arguments(["--piccat-endpoint=http://piccat:50051".to_owned()]).endpoint(),
            "http://piccat:50051"
        );
    }

    mod tls {
        use super::*;

        fn arguments(
            piccat_endpoint: &str,
            piccat_tls_ca: Option<&str>,
            piccat_tls_domain: Option<&str>,
        ) -> BrokerClientArguments {
            parse_arguments(
                once(format!("--piccat-endpoint={piccat_endpoint}"))
                    .chain(
                        piccat_tls_ca.map(|certificate| format!("--piccat-tls-ca={certificate}")),
                    )
                    .chain(piccat_tls_domain.map(|domain| format!("--piccat-tls-domain={domain}"))),
            )
        }

        #[test]
        fn enable_with_ca_certificate() {
            assert!(
                arguments("https://piccat:50051", Some("certificate"), Some("piccat"))
                    .tls_config()
                    .is_some()
            );
        }

        #[test]
        fn enable_without_domain() {
            assert!(
                arguments("https://piccat:50051", Some("certificate"), None)
                    .tls_config()
                    .is_some()
            );
        }

        #[test]
        fn disable_without_ca_certificate() {
            assert!(
                arguments("https://piccat:50051", None, None)
                    .tls_config()
                    .is_none()
            );
        }

        #[test]
        fn reject_domain_without_ca_certificate() {
            assert_eq!(
                Arguments::command()
                    .mut_args(|argument| argument.env(None))
                    .try_get_matches_from([
                        "piccat",
                        "--piccat-audience=foo",
                        "--piccat-key-path=key.pem",
                        "--piccat-tls-domain=piccat",
                    ])
                    .map_err(|error| error.kind())
                    .err(),
                Some(ErrorKind::MissingRequiredArgument),
            );
        }

        #[test]
        fn detect_exposed_endpoint() {
            for (endpoint, exposed) in [
                ("http://piccat:50051", true),
                ("http://192.168.0.1:50051", true),
                ("http://[2001:db8::1]:50051", true),
                ("http://localhost.example.com:50051", true),
                ("http://localhost:50051", false),
                ("http://127.0.0.1:50051", false),
                ("http://[::1]:50051", false),
                ("https://piccat:50051", false),
            ] {
                assert_eq!(
                    is_exposed(&endpoint.parse().unwrap()),
                    exposed,
                    "{endpoint}"
                );
            }
        }

        #[test]
        fn build_plain_endpoint() {
            assert!(
                arguments("http://piccat:50051", None, None)
                    .create_endpoint()
                    .is_ok()
            );
        }

        #[test]
        fn build_tls_endpoint() {
            assert!(
                arguments("https://piccat:50051", Some("certificate"), None)
                    .create_endpoint()
                    .is_ok()
            );
        }

        #[test]
        fn reject_tls_endpoint_without_https() {
            assert!(matches!(
                arguments("http://piccat:50051", Some("certificate"), None).create_endpoint(),
                Err(ClientError::TlsWithoutHttps)
            ));
        }
    }

    mod connection {
        use super::*;
        use crate::{BrokerClient as _, test::ED25519_KEY};
        use core::time::Duration;
        use piccat_core::ClockTimer;
        use tempfile::NamedTempFile;
        use tokio::{fs::write, net::TcpListener, time::timeout};
        use tonic::Code;

        const TEST_TIMEOUT: Duration = Duration::from_secs(5);

        // The listener never accepts connections, so the client gets no responses.
        async fn create_client(
            options: impl IntoIterator<Item = String>,
        ) -> (BrokerClient, TcpListener) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let key_file = NamedTempFile::new().unwrap();

            write(key_file.path(), &*ED25519_KEY).await.unwrap();

            (
                parse_arguments_with_key(
                    key_file.path().to_str().unwrap(),
                    once(format!(
                        "--piccat-endpoint=http://{}",
                        listener.local_addr().unwrap()
                    ))
                    .chain(options),
                )
                .connect(Arc::new(ClockTimer::new()))
                .await
                .unwrap(),
                listener,
            )
        }

        #[test]
        fn set_connect_timeout() {
            assert_eq!(
                parse_arguments([
                    "--piccat-endpoint=http://piccat:50051".to_owned(),
                    "--piccat-connect-timeout=42s".to_owned(),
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
                create_client(["--piccat-request-timeout=10ms".to_owned()]).await;

            assert!(matches!(
                timeout(TEST_TIMEOUT, client.portfolio()).await.unwrap(),
                Err(ClientError::Status(status)) if status.code() == Code::Cancelled,
            ));
        }

        #[tokio::test]
        async fn fail_request_on_unanswered_keep_alive() {
            let (client, _listener) = create_client([
                "--piccat-request-timeout=1h".to_owned(),
                "--piccat-keep-alive-interval=10ms".to_owned(),
                "--piccat-keep-alive-timeout=10ms".to_owned(),
            ])
            .await;

            assert!(matches!(
                timeout(TEST_TIMEOUT, client.portfolio()).await.unwrap(),
                Err(ClientError::Status(status)) if status.code() == Code::Unavailable,
            ));
        }
    }
}
