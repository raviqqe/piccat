//! Hathaway.

extern crate alloc;

use alloc::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use clap::Parser;
use core::{cfg_select, error::Error, str::FromStr};
use duration_string::DurationString;
use hathaway::{
    Agent, AgentProfile, AgentRole, AgentTopology, AiClientFactory, Broker, Cache, ChatStore,
    ClockTimer, Currency, InteractiveBrokersBrokerClient, OrderResultProcessor,
    PermanentJobProcessor, PortfolioMonitor, Reporter, SecretStore, ToolExecutor,
    ToolExecutorConfig, TotalValueCalculator, TransientJobProcessor, build_system_prompt,
    default_topology, health_check,
};
#[cfg(feature = "postgres")]
use hathaway::{
    PostgresBarStore, PostgresChatStore, PostgresContractStore, PostgresExternalOrderStore,
    PostgresMemoryStore, PostgresNewsStore, PostgresPriceTickStore, PostgresSizeTickStore,
    PostgresTradeStore,
};
#[cfg(not(feature = "postgres"))]
use hathaway::{
    TursoBarStore, TursoChatStore, TursoContractStore, TursoExternalOrderStore, TursoMemoryStore,
    TursoNewsStore, TursoPriceTickStore, TursoSizeTickStore, TursoTradeStore, run_turso_migrations,
};
#[cfg(feature = "otel")]
use opentelemetry::trace::TracerProvider;
#[cfg(feature = "otel")]
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
#[cfg(feature = "otel")]
use opentelemetry_sdk::{
    logs::SdkLoggerProvider,
    metrics::{PeriodicReader, SdkMeterProvider},
    trace::SdkTracerProvider,
};
use rust_decimal::Decimal;
use rustls::crypto::aws_lc_rs::default_provider;
#[cfg(feature = "postgres")]
use sqlx::{PgPool, migrate::MigrateError, postgres::PgConnectOptions};
use tokio::select;
use tracing::{error, info};
#[cfg(feature = "otel")]
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};
use uuid::Uuid;

#[cfg(not(feature = "claude"))]
const DEFAULT_OPENAI_MODEL: &str = "gpt-5";
#[cfg(feature = "claude")]
const DEFAULT_CLAUDE_MODEL: &str = "claude-opus-4-7";
#[cfg(feature = "claude")]
const DEFAULT_CLAUDE_MAX_TOKENS: u32 = 16_000;
const DEFAULT_IB_GATEWAY_ADDRESS: &str = "127.0.0.1:4002";
const DEFAULT_IB_CLIENT_ID: i32 = 1;
#[cfg(feature = "postgres")]
const DEFAULT_POSTGRES_URL: &str = "postgres://localhost/hathaway";
#[cfg(not(feature = "postgres"))]
const DEFAULT_TURSO_DATABASE_PATH: &str = "hathaway.db";
#[cfg(feature = "valkey")]
const DEFAULT_VALKEY_URL: &str = "redis://localhost:6379";
const DEFAULT_MIN_CASH_RESERVE: &str = "0";
const DEFAULT_MAX_POSITION_SIZE: &str = "1";
const DEFAULT_HEALTH_CHECK_PORT: u16 = 8080;
#[cfg(feature = "otel")]
const DEFAULT_OTEL_EXPORTER: &str = "console";
const DEFAULT_PORTFOLIO_MONITOR_INTERVAL: &str = "1m";
const DEFAULT_REPORT_INTERVAL: &str = "24h";
const DEFAULT_MIN_RATIONALE_LENGTH: usize = 50;
const DEFAULT_CURRENCIES: &str = "EUR,JPY,USD";
const SCOPE_NAME: &str = "hathaway";

#[cfg(feature = "otel")]
#[derive(Clone, Copy, clap::ValueEnum)]
enum OtelExporter {
    Otlp,
    Console,
    None,
}

#[derive(clap::Parser)]
#[command(about = "The asset management agent", version)]
struct Arguments {
    /// The OpenAI model to use.
    #[cfg(not(feature = "claude"))]
    #[arg(long, env, default_value = DEFAULT_OPENAI_MODEL)]
    openai_model: String,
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
    /// The TWS or IB Gateway address (host:port).
    #[arg(long, env, default_value = DEFAULT_IB_GATEWAY_ADDRESS)]
    ib_gateway_address: String,
    /// The TWS API client ID.
    #[arg(long, env, default_value_t = DEFAULT_IB_CLIENT_ID)]
    ib_client_id: i32,
    /// Whether Nagle's algorithm is enabled on the TWS API connection.
    #[arg(long, env, default_value_t = false)]
    ib_nagle: bool,
    /// News provider codes to subscribe to via the TWS API.
    #[arg(long, env, value_delimiter = ',')]
    ib_news_providers: Vec<String>,
    /// The PostgreSQL database URL.
    #[cfg(feature = "postgres")]
    #[arg(long, env, default_value = DEFAULT_POSTGRES_URL)]
    postgres_url: String,
    /// The Turso database path.
    #[cfg(not(feature = "postgres"))]
    #[arg(long, env, default_value = DEFAULT_TURSO_DATABASE_PATH)]
    turso_database_path: String,
    /// The Valkey or Redis URL.
    #[cfg(feature = "valkey")]
    #[arg(long, env, default_value = DEFAULT_VALKEY_URL)]
    valkey_url: String,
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
    /// A JSON-encoded agent topology.
    #[arg(long, env)]
    agent_topology: Option<String>,
    /// A health check port.
    #[arg(long, env, default_value_t = DEFAULT_HEALTH_CHECK_PORT)]
    health_check_port: u16,
    /// The OpenTelemetry logs exporter.
    #[cfg(feature = "otel")]
    #[arg(long, env, default_value = DEFAULT_OTEL_EXPORTER, value_enum)]
    otel_logs_exporter: OtelExporter,
    /// The OpenTelemetry metrics exporter.
    #[cfg(feature = "otel")]
    #[arg(long, env, default_value = DEFAULT_OTEL_EXPORTER, value_enum)]
    otel_metrics_exporter: OtelExporter,
    /// The OpenTelemetry traces exporter.
    #[cfg(feature = "otel")]
    #[arg(long, env, default_value = DEFAULT_OTEL_EXPORTER, value_enum)]
    otel_traces_exporter: OtelExporter,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Probes a health check server.
    HealthCheck,
}

fn parse_ratio(value: &str) -> Result<Decimal, String> {
    let number = Decimal::from_str(value).map_err(|error| error.to_string())?;

    if number < Decimal::ZERO || number > Decimal::ONE {
        return Err(format!("{number} is not in the range [0, 1]"));
    }

    Ok(number)
}

fn parse_news_providers(values: Vec<String>) -> BTreeSet<String> {
    values
        .into_iter()
        .filter(|value| !value.is_empty())
        .collect()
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

    #[cfg(feature = "otel")]
    let _providers = initialize_telemetry(
        arguments.otel_logs_exporter,
        arguments.otel_metrics_exporter,
        arguments.otel_traces_exporter,
    )?;

    #[cfg(not(feature = "otel"))]
    tracing_subscriber::fmt::init();

    let result = run(arguments).await;

    if let Err(error) = &result {
        error!(%error, "unexpected termination");
    }

    result
}

#[cfg(feature = "otel")]
fn initialize_telemetry(
    logs_exporter: OtelExporter,
    metrics_exporter: OtelExporter,
    traces_exporter: OtelExporter,
) -> Result<(SdkLoggerProvider, SdkMeterProvider, SdkTracerProvider), Box<dyn Error>> {
    let mut logger_builder = SdkLoggerProvider::builder();

    logger_builder = match logs_exporter {
        OtelExporter::Otlp => logger_builder.with_batch_exporter(
            opentelemetry_otlp::LogExporter::builder()
                .with_tonic()
                .build()?,
        ),
        OtelExporter::Console => {
            logger_builder.with_simple_exporter(opentelemetry_stdout::LogExporter::default())
        }
        OtelExporter::None => logger_builder,
    };

    let logger_provider = logger_builder.build();

    let mut meter_builder = SdkMeterProvider::builder();

    meter_builder = match metrics_exporter {
        OtelExporter::Otlp => meter_builder.with_reader(
            PeriodicReader::builder(
                opentelemetry_otlp::MetricExporter::builder()
                    .with_tonic()
                    .build()?,
            )
            .build(),
        ),
        OtelExporter::Console => meter_builder.with_reader(
            PeriodicReader::builder(opentelemetry_stdout::MetricExporter::default()).build(),
        ),
        OtelExporter::None => meter_builder,
    };

    let meter_provider = meter_builder.build();
    opentelemetry::global::set_meter_provider(meter_provider.clone());

    let mut tracer_builder = SdkTracerProvider::builder();

    tracer_builder = match traces_exporter {
        OtelExporter::Otlp => tracer_builder.with_batch_exporter(
            opentelemetry_otlp::SpanExporter::builder()
                .with_tonic()
                .build()?,
        ),
        // No console output for traces.
        OtelExporter::Console | OtelExporter::None => tracer_builder,
    };

    let tracer_provider = tracer_builder.build();

    tracing_subscriber::registry()
        .with(EnvFilter::from_default_env())
        .with(tracing_subscriber::fmt::layer().json())
        .with(OpenTelemetryTracingBridge::new(&logger_provider))
        .with(tracing_opentelemetry::layer().with_tracer(tracer_provider.tracer(SCOPE_NAME)))
        .init();

    Ok((logger_provider, meter_provider, tracer_provider))
}

async fn run(arguments: Arguments) -> Result<(), Box<dyn Error>> {
    let secret_store = cfg_select! {
        feature = "aws" => { hathaway::AwsSecretStore::try_new().await? }
        _ => { hathaway::EnvironmentSecretStore::new() }
    };

    let timer = Arc::new(ClockTimer::new());

    let (
        contract_store,
        price_tick_store,
        size_tick_store,
        bar_store,
        trade_store,
        external_order_store,
        memory_store,
        news_store,
        chat_store,
    ) = cfg_select! {
        feature = "postgres" => {{
            let pool = PgPool::connect_with({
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
                Arc::new(PostgresContractStore::new(pool.clone())),
                Arc::new(PostgresPriceTickStore::new(pool.clone())),
                Arc::new(PostgresSizeTickStore::new(pool.clone())),
                Arc::new(PostgresBarStore::new(pool.clone())),
                Arc::new(PostgresTradeStore::new(pool.clone(), timer.clone())),
                Arc::new(PostgresExternalOrderStore::new(pool.clone(), timer.clone())),
                Arc::new(PostgresMemoryStore::new(pool.clone(), timer.clone())),
                Arc::new(PostgresNewsStore::new(pool.clone(), timer.clone())),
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
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoExternalOrderStore::new(database.clone(), timer.clone())),
                Arc::new(TursoMemoryStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database.clone(), timer.clone())),
                Arc::new(TursoChatStore::new(database, timer.clone())),
            )
        }}
    };

    info!(
        model = cfg_select! {
            feature = "claude" => { arguments.claude_model.as_str() }
            _ => { arguments.openai_model.as_str() }
        },
        "initializing agent",
    );

    let cache: Arc<dyn Cache + Send + Sync> = cfg_select! {
        feature = "valkey" => { Arc::new(hathaway::ValkeyCache::try_new(&arguments.valkey_url).await?) }
        _ => { Arc::new(hathaway::MemoryCache::new()) }
    };

    let permanent_job_processor = Arc::new(PermanentJobProcessor::new());
    let transient_job_processor = Arc::new(TransientJobProcessor::new());

    let broker = Arc::new(
        Broker::try_new(
            Arc::new(
                InteractiveBrokersBrokerClient::try_new(
                    &arguments.ib_gateway_address,
                    arguments.ib_client_id,
                    &secret_store.get("ib_account_id").await?,
                    arguments.ib_nagle,
                    cache,
                    parse_news_providers(arguments.ib_news_providers),
                )
                .await?,
            ),
            contract_store,
            price_tick_store,
            size_tick_store,
            bar_store,
            external_order_store,
            news_store,
            transient_job_processor.clone(),
            timer.clone(),
        )
        .await?,
    );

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
        trade_store.clone(),
        memory_store.clone(),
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
    );

    let order_result_processor =
        OrderResultProcessor::new(broker.clone(), trade_store.clone(), &meter);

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
            trade_store.clone(),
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
            &meter,
        );

        permanent_job_processor.spawn(async move { agent.run().await })?;
    }

    select! {
        result = portfolio_monitor.run() => result?,
        result = permanent_job_processor.run() => result?,
        result = transient_job_processor.run() => result?,
        result = reporter.run() => result?,
        result = order_result_processor.run() => result?,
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

    mod news_providers {
        use super::*;

        // cspell: ignore brfg djnl

        #[test]
        fn parse_none() {
            assert!(parse_news_providers(vec![]).is_empty());
        }

        #[test]
        fn parse_single() {
            assert_eq!(
                parse_news_providers(vec!["DJNL".into()]),
                ["DJNL".to_owned()].into_iter().collect(),
            );
        }

        #[test]
        fn parse_multiple() {
            assert_eq!(
                parse_news_providers(vec!["DJNL".into(), "BRFG".into()]),
                ["BRFG".to_owned(), "DJNL".to_owned()].into_iter().collect(),
            );
        }

        #[test]
        fn drop_blank() {
            assert!(parse_news_providers(vec![String::new()]).is_empty());
        }

        #[test]
        fn drop_blank_among_values() {
            assert_eq!(
                parse_news_providers(vec!["DJNL".into(), String::new(), "BRFG".into()]),
                ["BRFG".to_owned(), "DJNL".to_owned()].into_iter().collect(),
            );
        }
    }
}
