//! The agent for Pickat.

extern crate alloc;

use alloc::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
#[cfg(not(feature = "claude"))]
use async_openai::types::responses::ReasoningEffort;
use clap::Parser;
use core::{cfg_select, error::Error};
use duration_string::DurationString;
use pickat::{BrokerClient, GrpcBrokerClientArguments};
use pickat_agent::{
    Agent, AgentProfile, AgentRole, AgentTopology, AiClientFactory, ChatStore, PortfolioMonitor,
    Reporter, ToolExecutor, ToolExecutorConfig, TotalValueCalculator, build_system_prompt,
    default_topology,
};
#[cfg(feature = "postgres")]
use pickat_agent::{PostgresChatStore, PostgresMemoryStore, run_postgres_migrations};
#[cfg(not(feature = "postgres"))]
use pickat_agent::{TursoChatStore, TursoMemoryStore, run_turso_migrations};
#[cfg(feature = "postgres")]
use pickat_core::store::postgres::create_pool;
use pickat_core::{
    ClockTimer, Currency, PermanentJobProcessor, RiskLimit, SecretStore, health_check, parse_ratio,
};
use rust_decimal::Decimal;
use rustls::crypto::aws_lc_rs::default_provider;
#[cfg(not(feature = "claude"))]
use serde::{
    Deserialize,
    de::{IntoDeserializer, value::Error as DeserializeError},
};
#[cfg(feature = "postgres")]
use std::path::PathBuf;
use tokio::select;
#[cfg(feature = "postgres")]
use tokio_postgres::Config;
use tracing::{error, info};
use uuid::Uuid;

#[cfg(not(feature = "claude"))]
const DEFAULT_OPENAI_MODEL: &str = "gpt-5";
#[cfg(feature = "claude")]
const DEFAULT_CLAUDE_MODEL: &str = "claude-opus-4-7";
#[cfg(feature = "claude")]
const DEFAULT_CLAUDE_MAX_TOKENS: u32 = 16_000;
#[cfg(feature = "postgres")]
const DEFAULT_POSTGRES_URL: &str = "postgres://localhost/pickat_agent";
#[cfg(feature = "postgres")]
const DEFAULT_POSTGRES_MAX_CONNECTIONS: usize = 50;
#[cfg(not(feature = "postgres"))]
const DEFAULT_TURSO_DATABASE_PATH: &str = "pickat_agent.db";
const DEFAULT_MIN_CASH_RESERVE: &str = "0";
const DEFAULT_MAX_POSITION_SIZE: &str = "1";
const DEFAULT_HEALTH_CHECK_PORT: u16 = 8080;
const DEFAULT_PORTFOLIO_MONITOR_INTERVAL: &str = "1m";
const DEFAULT_REPORT_INTERVAL: &str = "24h";
const DEFAULT_MIN_RATIONALE_LENGTH: usize = 50;
const DEFAULT_CURRENCIES: &str = "EUR,JPY,USD";
const SCOPE_NAME: &str = "pickat-agent";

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
    #[command(flatten)]
    pickat: GrpcBrokerClientArguments,
    /// The PostgreSQL database URL.
    #[cfg(feature = "postgres")]
    #[arg(long, env, default_value = DEFAULT_POSTGRES_URL)]
    postgres_url: String,
    /// A maximum number of PostgreSQL connections in the pool.
    #[cfg(feature = "postgres")]
    #[arg(long, env, default_value_t = DEFAULT_POSTGRES_MAX_CONNECTIONS)]
    postgres_max_connections: usize,
    /// A path to CA certificates for PostgreSQL. Connections use TLS only if it is set.
    #[cfg(feature = "postgres")]
    #[arg(long, env)]
    postgres_tls_ca_path: Option<PathBuf>,
    /// The Turso database path.
    #[cfg(not(feature = "postgres"))]
    #[arg(long, env, default_value = DEFAULT_TURSO_DATABASE_PATH)]
    turso_database_path: String,
    /// A minimum cash reserve as a ratio of total portfolio value in [0, 1].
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

    pickat_core::initialize_tracing();

    #[cfg(feature = "otel")]
    let _meter_provider = pickat_core::initialize_opentelemetry()?;

    let result = run(arguments).await;

    if let Err(error) = &result {
        error!(%error, "unexpected termination");
    }

    result
}

async fn run(arguments: Arguments) -> Result<(), Box<dyn Error>> {
    let secret_store = cfg_select! {
        feature = "aws" => { pickat_core::AwsSecretStore::try_new().await? }
        _ => { pickat_core::EnvironmentSecretStore::new() }
    };

    let timer = Arc::new(ClockTimer::new());

    let (memory_store, chat_store) = cfg_select! {
        feature = "postgres" => {{
            let pool = create_pool(
                {
                    let mut config = arguments.postgres_url.parse::<Config>()?;

                    if let Ok(password) = secret_store.get("postgres_password").await {
                        config.password(password);
                    }

                    config
                },
                arguments.postgres_max_connections,
                arguments.postgres_tls_ca_path.as_deref(),
            )
            .await?;

            run_postgres_migrations(&pool).await?;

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
        endpoint = arguments.pickat.endpoint(),
        model = cfg_select! {
            feature = "claude" => { arguments.claude_model.as_str() }
            _ => { arguments.openai_model.as_str() }
        },
        "initializing agent",
    );

    let broker: Arc<dyn BrokerClient + Send + Sync> = Arc::new(arguments.pickat.connect().await?);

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
                    pickat_agent::AwsReportClient::try_new(
                        arguments.report_subject,
                        arguments.report_sender,
                        arguments.report_recipient,
                    )
                    .await?,
                )
            }
            _ => { Arc::new(pickat_agent::LogReportClient::new()) }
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
            pickat_agent::ClaudeAiClientFactory::new(
                secret_store.get("claude_api_key").await?,
                arguments.claude_model,
                arguments.claude_temperature,
                arguments.claude_max_tokens,
            )
        }}
        _ => {{
            pickat_agent::OpenaiAiClientFactory::new(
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
                RiskLimit::new(arguments.max_position_size, arguments.min_cash_reserve),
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
    use clap::CommandFactory;

    fn parse_arguments(options: impl IntoIterator<Item = String>) -> Arguments {
        let mut arguments = vec![
            "pickat-agent".to_owned(),
            "--pickat-account=00000000-0000-0000-0000-000000000000".to_owned(),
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

    #[test]
    fn verify_arguments() {
        Arguments::command().debug_assert();
    }

    #[test]
    fn parse_pickat_arguments() {
        assert_eq!(
            parse_arguments(["--pickat-endpoint=http://pickat:50051".to_owned()])
                .pickat
                .endpoint(),
            "http://pickat:50051"
        );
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
}
