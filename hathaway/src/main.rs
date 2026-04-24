//! Hathaway.

extern crate alloc;

use alloc::{collections::BTreeSet, sync::Arc};
use clap::Parser;
use core::{cfg_select, error::Error, str::FromStr};
use duration_string::DurationString;
use hathaway::{
    Agent, AgentConfig, Broker, ClockTimer, Currency, DEFAULT_PROMPT,
    InteractiveBrokersBrokerClient, JobProcessor, JsonAiClientAdapter, OpenaiClient,
    PortfolioMonitor, PromptConfig, SecretStore, ToolExecutor, ToolExecutorConfig,
    build_system_prompt, health_check,
};
#[cfg(feature = "postgres")]
use hathaway::{
    PostgresContractStore, PostgresPriceTickStore, PostgresSizeTickStore, PostgresTradeStore,
};
#[cfg(not(feature = "postgres"))]
use hathaway::{
    TursoContractStore, TursoPriceTickStore, TursoSizeTickStore, TursoTradeStore,
    run_turso_migrations,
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
use sqlx::{PgPool, postgres::PgConnectOptions};
use tokio::select;
use tracing::{error, info};
#[cfg(feature = "otel")]
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

const DEFAULT_OPENAI_MODEL: &str = "gpt-5.4";
const DEFAULT_OPENAI_TEMPERATURE: f32 = 0.2;
const DEFAULT_IB_GATEWAY_ADDRESS: &str = "127.0.0.1:4002";
const DEFAULT_IB_CLIENT_ID: i32 = 1;
#[cfg(feature = "postgres")]
const DEFAULT_POSTGRES_URL: &str = "postgres://localhost/hathaway";
#[cfg(not(feature = "postgres"))]
const DEFAULT_TURSO_DATABASE_PATH: &str = "hathaway.db";
#[cfg(feature = "valkey")]
const DEFAULT_VALKEY_URL: &str = "redis://localhost:6379";
const DEFAULT_MIN_CASH_RESERVE: &str = "0.05";
const DEFAULT_MAX_POSITION_SIZE: &str = "0.5";
const DEFAULT_MAX_SECTOR_CONCENTRATION: &str = "0.6";
const DEFAULT_MIN_CORE_POSITIONS: usize = 4;
const DEFAULT_LOSS_REDUCTION_THRESHOLD: &str = "0.015";
const DEFAULT_LOSS_EXIT_THRESHOLD: &str = "0.03";
const DEFAULT_PROFIT_TAKING_THRESHOLD: &str = "0.6";
const DEFAULT_MIN_DAILY_VOLUME: u64 = 1_000_000;
const DEFAULT_ERROR_BACKOFF: &str = "1m";
const DEFAULT_HEALTH_CHECK_PORT: u16 = 8080;
#[cfg(feature = "otel")]
const DEFAULT_OTEL_EXPORTER: &str = "console";
const DEFAULT_PORTFOLIO_MONITOR_INTERVAL: &str = "1m";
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
    #[arg(long, env, default_value = DEFAULT_OPENAI_MODEL)]
    openai_model: String,
    /// The OpenAI model temperature.
    #[arg(long, env, default_value_t = DEFAULT_OPENAI_TEMPERATURE)]
    openai_temperature: f32,
    /// The TWS or IB Gateway address (host:port).
    #[arg(long, env, default_value = DEFAULT_IB_GATEWAY_ADDRESS)]
    ib_gateway_address: String,
    /// The TWS API client ID.
    #[arg(long, env, default_value_t = DEFAULT_IB_CLIENT_ID)]
    ib_client_id: i32,
    /// Whether Nagle's algorithm is enabled on the TWS API connection.
    #[arg(long, env, default_value_t = false)]
    ib_nagle: bool,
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
    /// A maximum sector concentration as a ratio of total portfolio value in
    /// [0, 1].
    #[arg(
        long,
        env,
        default_value = DEFAULT_MAX_SECTOR_CONCENTRATION,
        value_parser = parse_ratio,
    )]
    max_sector_concentration: Decimal,
    /// A minimum number of core positions.
    #[arg(long, env, default_value_t = DEFAULT_MIN_CORE_POSITIONS)]
    min_core_positions: usize,
    /// A loss ratio in [0, 1] at which to reduce a core position by half.
    #[arg(
        long,
        env,
        default_value = DEFAULT_LOSS_REDUCTION_THRESHOLD,
        value_parser = parse_ratio,
    )]
    loss_reduction_threshold: Decimal,
    /// A loss ratio in [0, 1] at which to exit a core position entirely.
    #[arg(
        long,
        env,
        default_value = DEFAULT_LOSS_EXIT_THRESHOLD,
        value_parser = parse_ratio,
    )]
    loss_exit_threshold: Decimal,
    /// A gain ratio in [0, 1] at which to trim a core position back to its
    /// original size.
    #[arg(
        long,
        env,
        default_value = DEFAULT_PROFIT_TAKING_THRESHOLD,
        value_parser = parse_ratio,
    )]
    profit_taking_threshold: Decimal,
    /// A minimum average daily trading volume in shares.
    #[arg(long, env, default_value_t = DEFAULT_MIN_DAILY_VOLUME)]
    min_daily_volume: u64,
    /// A backoff duration after errors.
    #[arg(long, env, default_value = DEFAULT_ERROR_BACKOFF)]
    error_backoff: DurationString,
    /// A portfolio monitoring interval.
    #[arg(long, env, default_value = DEFAULT_PORTFOLIO_MONITOR_INTERVAL)]
    portfolio_monitor_interval: DurationString,
    /// A minimum rationale length in characters.
    #[arg(long, env, default_value_t = DEFAULT_MIN_RATIONALE_LENGTH)]
    min_rationale_length: usize,
    /// Currencies.
    #[arg(long, env, value_delimiter = ',', default_value = DEFAULT_CURRENCIES)]
    currencies: Vec<Currency>,
    /// A prompt.
    #[arg(long, env, default_value = DEFAULT_PROMPT, hide_default_value = true)]
    prompt: String,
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
        feature = "aws" => { hathaway::AwsSecretStore::new().await? }
        _ => { hathaway::EnvironmentSecretStore::new() }
    };

    let timer = Arc::new(ClockTimer::new());

    let (contract_store, price_tick_store, size_tick_store, trade_store) = cfg_select! {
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

            sqlx::migrate!("migrations/postgres").run(&pool).await?;

            (
                Arc::new(PostgresContractStore::new(pool.clone())),
                Arc::new(PostgresPriceTickStore::new(pool.clone())),
                Arc::new(PostgresSizeTickStore::new(pool.clone())),
                Arc::new(PostgresTradeStore::new(pool, timer.clone())),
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
                Arc::new(TursoTradeStore::new(database, timer.clone())),
            )
        }}
    };

    info!(
        model = arguments.openai_model.as_str(),
        "initializing agent",
    );

    let _cache = cfg_select! {
        feature = "valkey" => { hathaway::ValkeyCache::new(&arguments.valkey_url).await? }
        _ => { hathaway::MemoryCache::new() }
    };

    let job_processor = Arc::new(JobProcessor::new());

    let broker = Arc::new(Broker::new(
        Arc::new(
            InteractiveBrokersBrokerClient::new(
                &arguments.ib_gateway_address,
                arguments.ib_client_id,
                &secret_store.get("ib_account_id").await?,
                arguments.ib_nagle,
            )
            .await?,
        ),
        contract_store,
        price_tick_store,
        size_tick_store,
        job_processor.clone(),
    ));

    let currencies = arguments.currencies.into_iter().collect::<BTreeSet<_>>();
    let meter = opentelemetry::global::meter(SCOPE_NAME);

    let portfolio_monitor = PortfolioMonitor::new(
        broker.clone(),
        timer.clone(),
        arguments.portfolio_monitor_interval.into(),
        &meter,
    );

    let executor = ToolExecutor::new(
        broker,
        timer.clone(),
        trade_store,
        ToolExecutorConfig::new(
            currencies.clone(),
            arguments.min_rationale_length,
            arguments.max_position_size,
            arguments.min_cash_reserve,
        ),
        &meter,
    );

    let agent = Agent::new(
        executor,
        Box::new(JsonAiClientAdapter::new(Box::new(OpenaiClient::new(
            secret_store.get("openai_api_key").await?,
            arguments.openai_model,
            build_system_prompt(
                &arguments.prompt,
                &PromptConfig::new(
                    currencies.clone(),
                    arguments.min_rationale_length,
                    arguments.max_position_size,
                    arguments.min_cash_reserve,
                    arguments.max_sector_concentration,
                    arguments.min_core_positions,
                    arguments.loss_reduction_threshold,
                    arguments.loss_exit_threshold,
                    arguments.profit_taking_threshold,
                    arguments.min_daily_volume,
                ),
            ),
            arguments.openai_temperature,
        )))),
        timer,
        AgentConfig::new(arguments.error_backoff.into()),
        &meter,
    );

    select! {
        result = agent.run() => result?,
        result = health_check::serve(arguments.health_check_port) => result?,
        result = job_processor.run() => result?,
        result = portfolio_monitor.run() => result?,
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_zero_ratio() {
        assert_eq!(parse_ratio("0").unwrap(), Decimal::ZERO);
    }

    #[test]
    fn parse_one_ratio() {
        assert_eq!(parse_ratio("1").unwrap(), Decimal::ONE);
    }

    #[test]
    fn parse_fractional_ratio() {
        assert_eq!(parse_ratio("0.055").unwrap(), Decimal::new(55, 3));
    }

    #[test]
    fn reject_negative_ratio() {
        assert!(parse_ratio("-0.1").is_err());
    }

    #[test]
    fn reject_over_one_ratio() {
        assert!(parse_ratio("1.1").is_err());
    }

    #[test]
    fn reject_non_numeric_ratio() {
        assert!(parse_ratio("abc").is_err());
    }
}
