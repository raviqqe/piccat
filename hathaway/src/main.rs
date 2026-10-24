//! Hathaway.

extern crate alloc;

use alloc::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
#[cfg(not(feature = "claude"))]
use async_openai::types::responses::ReasoningEffort;
use clap::Parser;
use core::{cfg_select, error::Error, str::FromStr};
use duration_string::DurationString;
use gigi::{BrokerClient, GrpcBrokerClient};
use hathaway::{
    Agent, AgentProfile, AgentRole, AgentTopology, AiClientFactory, ChatStore, PortfolioMonitor,
    Reporter, ToolExecutor, ToolExecutorConfig, TotalValueCalculator, build_system_prompt,
    default_topology,
};
#[cfg(feature = "postgres")]
use hathaway::{PostgresChatStore, PostgresMemoryStore};
#[cfg(not(feature = "postgres"))]
use hathaway::{TursoChatStore, TursoMemoryStore, run_turso_migrations};
use mafty::{ClockTimer, Currency, PermanentJobProcessor, SecretStore, health_check};
use rust_decimal::Decimal;
use rustls::crypto::aws_lc_rs::default_provider;
#[cfg(not(feature = "claude"))]
use serde::{
    Deserialize,
    de::{IntoDeserializer, value::Error as DeserializeError},
};
#[cfg(feature = "postgres")]
use sqlx::{
    migrate::MigrateError,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::select;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};
use tracing::{error, info};
use uuid::Uuid;

#[cfg(not(feature = "claude"))]
const DEFAULT_OPENAI_MODEL: &str = "gpt-5";
#[cfg(feature = "claude")]
const DEFAULT_CLAUDE_MODEL: &str = "claude-opus-4-7";
#[cfg(feature = "claude")]
const DEFAULT_CLAUDE_MAX_TOKENS: u32 = 16_000;
const DEFAULT_GIGI_ENDPOINT: &str = "http://localhost:50051";
const DEFAULT_GIGI_CONNECT_TIMEOUT: &str = "10s";
const DEFAULT_GIGI_REQUEST_TIMEOUT: &str = "30s";
const DEFAULT_GIGI_KEEP_ALIVE_INTERVAL: &str = "30s";
const DEFAULT_GIGI_KEEP_ALIVE_TIMEOUT: &str = "10s";
#[cfg(feature = "postgres")]
const DEFAULT_POSTGRES_URL: &str = "postgres://localhost/hathaway";
#[cfg(feature = "postgres")]
const DEFAULT_POSTGRES_MAX_CONNECTIONS: u32 = 50;
#[cfg(not(feature = "postgres"))]
const DEFAULT_TURSO_DATABASE_PATH: &str = "hathaway.db";
const DEFAULT_MIN_CASH_RESERVE: &str = "0";
const DEFAULT_MAX_POSITION_SIZE: &str = "1";
const DEFAULT_HEALTH_CHECK_PORT: u16 = 8080;
const DEFAULT_PORTFOLIO_MONITOR_INTERVAL: &str = "1m";
const DEFAULT_REPORT_INTERVAL: &str = "24h";
const DEFAULT_MIN_RATIONALE_LENGTH: usize = 50;
const DEFAULT_CURRENCIES: &str = "EUR,JPY,USD";
const SCOPE_NAME: &str = "hathaway";

#[derive(clap::Parser)]
#[command(about = "The asset management agent", version)]
struct Arguments {
    /// The OpenAI model to use.
    #[cfg(not(feature = "claude"))]
    #[arg(long, env, default_value = DEFAULT_OPENAI_MODEL)]
    openai_model: String,
    /// The OpenAI model reasoning effort.
    #[cfg(not(feature = "claude"))]
    #[arg(long, env, value_parser = parse_effort)]
    openai_effort: Option<ReasoningEffort>,
    /// The OpenAI model temperature.
    #[cfg(not(feature = "claude"))]
    #[arg(long, env)]
    openai_temperature: Option<f32>,
    /// The Claude model to use.
    #[cfg(feature = "claude")]
    #[arg(long, env, default_value = DEFAULT_CLAUDE_MODEL)]
    claude_model: String,
    /// The Claude model temperature.
    #[cfg(feature = "claude")]
    #[arg(long, env)]
    claude_temperature: Option<f32>,
    /// The Claude maximum number of tokens per response.
    #[cfg(feature = "claude")]
    #[arg(long, env, default_value_t = DEFAULT_CLAUDE_MAX_TOKENS)]
    claude_max_tokens: u32,
    /// The Gigi endpoint.
    #[arg(long, env, default_value = DEFAULT_GIGI_ENDPOINT)]
    gigi_endpoint: String,
    /// A CA certificate for Gigi.
    #[arg(long, env)]
    gigi_tls_ca: Option<String>,
    /// A TLS domain of Gigi.
    #[arg(long, env)]
    gigi_tls_domain: Option<String>,
    /// A timeout for connecting to Gigi.
    #[arg(long, env, default_value = DEFAULT_GIGI_CONNECT_TIMEOUT)]
    gigi_connect_timeout: DurationString,
    /// A timeout for each request to Gigi.
    #[arg(long, env, default_value = DEFAULT_GIGI_REQUEST_TIMEOUT)]
    gigi_request_timeout: DurationString,
    /// An HTTP/2 keep-alive interval for Gigi.
    #[arg(long, env, default_value = DEFAULT_GIGI_KEEP_ALIVE_INTERVAL)]
    gigi_keep_alive_interval: DurationString,
    /// An HTTP/2 keep-alive timeout for Gigi.
    #[arg(long, env, default_value = DEFAULT_GIGI_KEEP_ALIVE_TIMEOUT)]
    gigi_keep_alive_timeout: DurationString,
    /// The PostgreSQL database URL.
    #[cfg(feature = "postgres")]
    #[arg(long, env, default_value = DEFAULT_POSTGRES_URL)]
    postgres_url: String,
    /// A maximum number of PostgreSQL connections in the pool.
    #[cfg(feature = "postgres")]
    #[arg(long, env, default_value_t = DEFAULT_POSTGRES_MAX_CONNECTIONS)]
    postgres_max_connections: u32,
    /// The Turso database path.
    #[cfg(not(feature = "postgres"))]
    #[arg(long, env, default_value = DEFAULT_TURSO_DATABASE_PATH)]
    turso_database_path: String,
    /// A minimum cash reserve as a ratio of cash balance in [0, 1].
    #[arg(
        long,
        env,
        default_value = DEFAULT_MIN_CASH_RESERVE,
        value_parser = parse_ratio,
    )]
    min_cash_reserve: Decimal,
    /// A maximum position size as a ratio of total portfolio value in [0, 1].
    #[arg(
        long,
        env,
        default_value = DEFAULT_MAX_POSITION_SIZE,
        value_parser = parse_ratio,
    )]
    max_position_size: Decimal,
    /// The Gigi account.
    #[arg(long, env)]
    gigi_account: Uuid,
    /// A portfolio monitoring interval.
    #[arg(long, env, default_value = DEFAULT_PORTFOLIO_MONITOR_INTERVAL)]
    portfolio_monitor_interval: DurationString,
    /// A reporting interval.
    #[arg(long, env, default_value = DEFAULT_REPORT_INTERVAL)]
    report_interval: DurationString,
    /// A subject line for emailed reports.
    #[cfg(feature = "aws")]
    #[arg(long, env)]
    report_subject: String,
    /// A sender email address for reports.
    #[cfg(feature = "aws")]
    #[arg(long, env)]
    report_sender: String,
    /// A recipient email address for reports.
    #[cfg(feature = "aws")]
    #[arg(long, env)]
    report_recipient: String,
    /// A minimum rationale length in characters.
    #[arg(long, env, default_value_t = DEFAULT_MIN_RATIONALE_LENGTH)]
    min_rationale_length: usize,
    /// Currencies.
    #[arg(long, env, value_delimiter = ',', default_value = DEFAULT_CURRENCIES)]
    currencies: Vec<Currency>,
    /// A TOML-encoded agent topology.
    #[arg(long, env)]
    agent_topology: Option<String>,
    /// A health check port.
    #[arg(long, env, default_value_t = DEFAULT_HEALTH_CHECK_PORT)]
    health_check_port: u16,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Probes a health check server.
    HealthCheck,
}

fn gigi_tls_config(arguments: &Arguments) -> Option<ClientTlsConfig> {
    let config = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(arguments.gigi_tls_ca.as_deref()?));

    Some(if let Some(domain) = arguments.gigi_tls_domain.as_deref() {
        config.domain_name(domain)
    } else {
        config
    })
}

fn gigi_endpoint(arguments: &Arguments) -> Result<Endpoint, Box<dyn Error>> {
    let endpoint = Endpoint::from_shared(arguments.gigi_endpoint.clone())?
        .connect_timeout(arguments.gigi_connect_timeout.into())
        .timeout(arguments.gigi_request_timeout.into())
        .http2_keep_alive_interval(arguments.gigi_keep_alive_interval.into())
        .keep_alive_timeout(arguments.gigi_keep_alive_timeout.into())
        .keep_alive_while_idle(true);

    let Some(tls_config) = gigi_tls_config(arguments) else {
        return Ok(endpoint);
    };

    if endpoint.uri().scheme_str() != Some("https") {
        return Err("TLS configured with HTTP endpoint".into());
    }

    Ok(endpoint.tls_config(tls_config)?)
}

fn parse_ratio(value: &str) -> Result<Decimal, String> {
    let number = Decimal::from_str(value).map_err(|error| error.to_string())?;

    if number < Decimal::ZERO || number > Decimal::ONE {
        return Err(format!("{number} is not in the range [0, 1]"));
    }

    Ok(number)
}

// TODO Define the `openai` feature.
#[cfg(not(feature = "claude"))]
fn parse_effort(value: &str) -> Result<ReasoningEffort, String> {
    ReasoningEffort::deserialize(value.into_deserializer())
        .map_err(|error: DeserializeError| error.to_string())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    default_provider()
        .install_default()
        .map_err(|_| "default crypto provider not available")?;

    let arguments = Arguments::parse();

    if matches!(arguments.command, Some(Command::HealthCheck)) {
        return Ok(health_check::probe(arguments.health_check_port).await?);
    }

    mafty::initialize_tracing();

    #[cfg(feature = "otel")]
    let _meter_provider = mafty::initialize_opentelemetry()?;

    let result = run(arguments).await;

    if let Err(error) = &result {
        error!(%error, "unexpected termination");
    }

    result
}

async fn run(arguments: Arguments) -> Result<(), Box<dyn Error>> {
    let secret_store = cfg_select! {
        feature = "aws" => { mafty::AwsSecretStore::try_new().await? }
        _ => { mafty::EnvironmentSecretStore::new() }
    };

    let timer = Arc::new(ClockTimer::new());

    let (memory_store, chat_store) = cfg_select! {
        feature = "postgres" => {{
            let pool = PgPoolOptions::new()
                .max_connections(arguments.postgres_max_connections)
                .connect_with({
                    let options: PgConnectOptions = arguments.postgres_url.parse()?;

                    if let Ok(password) = secret_store.get("postgres_password").await {
                        options.password(&password)
                    } else {
                        options
                    }
                })
                .await?;

            match sqlx::migrate!("migrations/postgres").run(&pool).await {
                Ok(()) | Err(MigrateError::VersionMissing(_)) => {}
                Err(error) => return Err(error.into()),
            }

            (
                Arc::new(PostgresMemoryStore::new(pool.clone(), timer.clone())),
                Arc::new(PostgresChatStore::new(pool, timer.clone())),
            )
        }}
        _ => {{
            let database = turso::Builder::new_local(&arguments.turso_database_path)
                .experimental_custom_types(true)
                .build()
                .await?;

            run_turso_migrations(&database).await?;

            (
                Arc::new(TursoMemoryStore::new(database.clone(), timer.clone())),
                Arc::new(TursoChatStore::new(database, timer.clone())),
            )
        }}
    };

    info!(
        endpoint = arguments.gigi_endpoint.as_str(),
        model = cfg_select! {
            feature = "claude" => { arguments.claude_model.as_str() }
            _ => { arguments.openai_model.as_str() }
        },
        "initializing agent",
    );

    let broker: Arc<dyn BrokerClient + Send + Sync> = Arc::new(GrpcBrokerClient::new(
        gigi_endpoint(&arguments)?.connect().await?,
        arguments.gigi_account,
    )?);

    let permanent_job_processor = Arc::new(PermanentJobProcessor::new());
    let meter = opentelemetry::global::meter(SCOPE_NAME);

    let total_value_calculator = Arc::new(TotalValueCalculator::new(broker.clone()));

    let portfolio_monitor = PortfolioMonitor::new(
        broker.clone(),
        total_value_calculator.clone(),
        timer.clone(),
        arguments.portfolio_monitor_interval.into(),
        &meter,
    );

    let topology = if let Some(value) = arguments.agent_topology.as_deref() {
        value.parse::<AgentTopology>()?
    } else {
        default_topology()?
    };

    let reporter = Reporter::new(
        broker.clone(),
        total_value_calculator.clone(),
        memory_store.clone(),
        chat_store.clone(),
        cfg_select! {
            feature = "aws" => {
                Arc::new(
                    hathaway::AwsReportClient::try_new(
                        arguments.report_subject,
                        arguments.report_sender,
                        arguments.report_recipient,
                    )
                    .await?,
                )
            }
            _ => { Arc::new(hathaway::LogReportClient::new()) }
        },
        timer.clone(),
        arguments.report_interval.into(),
        topology.agents().keys().cloned().collect(),
        topology.chat_groups().clone(),
    );

    let currencies = arguments.currencies.into_iter().collect::<BTreeSet<_>>();

    let chat_group_ids = resolve_chat_groups(chat_store.as_ref(), &topology).await?;
    let ai_client_factory = cfg_select! {
        feature = "claude" => {{
            hathaway::ClaudeAiClientFactory::new(
                secret_store.get("claude_api_key").await?,
                arguments.claude_model,
                arguments.claude_temperature,
                arguments.claude_max_tokens,
            )
        }}
        _ => {{
            hathaway::OpenaiAiClientFactory::new(
                secret_store.get("openai_api_key").await?,
                arguments.openai_model,
                arguments.openai_effort,
                arguments.openai_temperature,
            )
        }}
    };

    for (name, entry) in topology.agents() {
        info!(name = name.as_str(), "spawning agent");

        let role = topology
            .roles()
            .get(entry.role())
            .expect("validated at topology construction");
        let profile = build_profile(name, role, &chat_group_ids);
        let executor = Arc::new(ToolExecutor::new(
            broker.clone(),
            total_value_calculator.clone(),
            timer.clone(),
            memory_store.clone(),
            chat_store.clone(),
            ToolExecutorConfig::new(
                currencies.clone(),
                arguments.min_rationale_length,
                arguments.max_position_size,
                arguments.min_cash_reserve,
                name.clone(),
                role.chat_groups()
                    .iter()
                    .filter_map(|name| chat_group_ids.get(name).copied())
                    .collect(),
                role.tools().clone(),
            ),
            &meter,
        ));

        let agent = Agent::new(
            executor,
            ai_client_factory
                .create(&build_system_prompt(
                    role.prompt(),
                    &currencies,
                    arguments.min_rationale_length,
                    &profile,
                ))
                .await?,
            name.clone(),
            entry.role().into(),
            &meter,
        );

        permanent_job_processor.spawn(async move { agent.run().await })?;
    }

    select! {
        result = portfolio_monitor.run() => result?,
        result = permanent_job_processor.run() => result?,
        result = reporter.run() => result?,
        result = health_check::serve(arguments.health_check_port) => result?,
    }

    Ok(())
}

async fn resolve_chat_groups(
    chat_store: &(dyn ChatStore + Send + Sync),
    topology: &AgentTopology,
) -> Result<BTreeMap<String, Uuid>, Box<dyn Error>> {
    let mut groups = BTreeMap::new();

    for name in topology.chat_groups() {
        let id = if let Some(id) = chat_store.find_group(name).await? {
            id
        } else {
            info!(name = name, "creating chat group");
            chat_store.create_group(name).await?
        };

        groups.insert(name.to_owned(), id);
    }

    Ok(groups)
}

fn build_profile(
    name: &str,
    role: &AgentRole,
    chat_group_ids: &BTreeMap<String, Uuid>,
) -> AgentProfile {
    AgentProfile::new(
        name.into(),
        role.chat_groups()
            .iter()
            .filter_map(|name| chat_group_ids.get(name).map(|id| (name.clone(), *id)))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::iter::once;

    fn parse_arguments(options: impl IntoIterator<Item = String>) -> Arguments {
        let mut arguments = vec![
            "hathaway".to_owned(),
            "--gigi-account=00000000-0000-0000-0000-000000000000".to_owned(),
        ];

        arguments.extend(options);

        #[cfg(feature = "aws")]
        arguments.extend([
            "--report-subject=subject".to_owned(),
            "--report-sender=sender".to_owned(),
            "--report-recipient=recipient".to_owned(),
        ]);

        Arguments::parse_from(arguments)
    }

    mod ratio {
        use super::*;

        #[test]
        fn parse_zero() {
            assert_eq!(parse_ratio("0").unwrap(), Decimal::ZERO);
        }

        #[test]
        fn parse_one() {
            assert_eq!(parse_ratio("1").unwrap(), Decimal::ONE);
        }

        #[test]
        fn parse_fractional() {
            assert_eq!(parse_ratio("0.055").unwrap(), Decimal::new(55, 3));
        }

        #[test]
        fn reject_negative() {
            assert!(parse_ratio("-0.1").is_err());
        }

        #[test]
        fn reject_over_one() {
            assert!(parse_ratio("1.1").is_err());
        }

        #[test]
        fn reject_non_numeric() {
            assert!(parse_ratio("abc").is_err());
        }
    }

    #[cfg(not(feature = "claude"))]
    mod effort {
        use super::*;

        #[test]
        fn parse_none() {
            assert_eq!(parse_effort("none").unwrap(), ReasoningEffort::None);
        }

        #[test]
        fn parse_high() {
            assert_eq!(parse_effort("high").unwrap(), ReasoningEffort::High);
        }

        #[test]
        fn parse_extra_high() {
            assert_eq!(parse_effort("xhigh").unwrap(), ReasoningEffort::Xhigh);
        }

        #[test]
        fn reject_capitalized() {
            assert!(parse_effort("High").is_err());
        }

        #[test]
        fn reject_unknown() {
            assert!(parse_effort("max").is_err());
        }

        #[test]
        fn reject_empty() {
            assert!(parse_effort("").is_err());
        }
    }

    mod tls {
        use super::*;

        fn arguments(
            gigi_endpoint: &str,
            gigi_tls_ca: Option<&str>,
            gigi_tls_domain: Option<&str>,
        ) -> Arguments {
            parse_arguments(
                once(format!("--gigi-endpoint={gigi_endpoint}"))
                    .chain(gigi_tls_ca.map(|certificate| format!("--gigi-tls-ca={certificate}")))
                    .chain(gigi_tls_domain.map(|domain| format!("--gigi-tls-domain={domain}"))),
            )
        }

        #[test]
        fn enable_with_ca_certificate() {
            assert!(
                gigi_tls_config(&arguments(
                    "https://gigi:50051",
                    Some("certificate"),
                    Some("gigi"),
                ))
                .is_some()
            );
        }

        #[test]
        fn enable_without_domain() {
            assert!(
                gigi_tls_config(&arguments("https://gigi:50051", Some("certificate"), None))
                    .is_some()
            );
        }

        #[test]
        fn disable_without_ca_certificate() {
            assert!(
                gigi_tls_config(&arguments("https://gigi:50051", None, Some("gigi"))).is_none()
            );
        }

        #[test]
        fn build_plain_endpoint() {
            assert!(gigi_endpoint(&arguments("http://gigi:50051", None, None)).is_ok());
        }

        #[test]
        fn build_tls_endpoint() {
            assert!(
                gigi_endpoint(&arguments("https://gigi:50051", Some("certificate"), None)).is_ok()
            );
        }

        #[test]
        fn reject_tls_endpoint_without_https() {
            assert!(
                gigi_endpoint(&arguments("http://gigi:50051", Some("certificate"), None)).is_err()
            );
        }
    }

    mod connection {
        use super::*;
        use core::time::Duration;
        use gigi::ClientError;
        use tokio::{net::TcpListener, time::timeout};
        use tonic::Code;

        const TEST_TIMEOUT: Duration = Duration::from_secs(5);

        // The listener never accepts connections, so the client gets no responses.
        async fn create_client(
            options: impl IntoIterator<Item = String>,
        ) -> (GrpcBrokerClient, TcpListener) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let arguments = parse_arguments(
                once(format!(
                    "--gigi-endpoint=http://{}",
                    listener.local_addr().unwrap()
                ))
                .chain(options),
            );

            (
                GrpcBrokerClient::new(
                    gigi_endpoint(&arguments).unwrap().connect().await.unwrap(),
                    arguments.gigi_account,
                )
                .unwrap(),
                listener,
            )
        }

        #[test]
        fn set_connect_timeout() {
            assert_eq!(
                gigi_endpoint(&parse_arguments([
                    "--gigi-endpoint=http://gigi:50051".to_owned(),
                    "--gigi-connect-timeout=42s".to_owned(),
                ]))
                .unwrap()
                .get_connect_timeout(),
                Some(Duration::from_secs(42)),
            );
        }

        #[tokio::test]
        async fn time_out_unanswered_request() {
            let (client, _listener) =
                create_client(["--gigi-request-timeout=10ms".to_owned()]).await;

            assert!(matches!(
                timeout(TEST_TIMEOUT, client.portfolio()).await.unwrap(),
                Err(ClientError::Status(status)) if status.code() == Code::Cancelled,
            ));
        }

        #[tokio::test]
        async fn fail_request_on_unanswered_keep_alive() {
            let (client, _listener) = create_client([
                "--gigi-request-timeout=1h".to_owned(),
                "--gigi-keep-alive-interval=10ms".to_owned(),
                "--gigi-keep-alive-timeout=10ms".to_owned(),
            ])
            .await;

            assert!(matches!(
                timeout(TEST_TIMEOUT, client.portfolio()).await.unwrap(),
                Err(ClientError::Status(status)) if status.code() == Code::Unavailable,
            ));
        }
    }
}
