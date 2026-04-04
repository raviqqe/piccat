//! Hathaway, the AI-powered stock and ETF trading agent.

extern crate alloc;

use alloc::sync::Arc;
use cfg_elif::expr::feature;
use clap::Parser;
use core::{error::Error, str::FromStr};
use duration_string::DurationString;
use hathaway::{
    AgentConfig, Broker, ClockTimer, InteractiveBrokersBrokerClient, JobProcessor, OpenaiClient,
    PostgresContractStore, PostgresPriceTickStore, PostgresSizeTickStore, PostgresTradeStore,
    SecretStore, TradingAgent, build_system_prompt, health_check,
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
use sqlx::PgPool;
use tokio::select;
use tracing::{error, info};
#[cfg(feature = "otel")]
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

#[cfg(feature = "otel")]
const TRACE_SCOPE_NAME: &str = "hathaway";

const DEFAULT_OPENAI_MODEL: &str = "gpt-5.4";
const DEFAULT_OPENAI_TEMPERATURE: f32 = 0.2;
const DEFAULT_IB_GATEWAY_ADDRESS: &str = "127.0.0.1:4002";
const DEFAULT_IB_CLIENT_ID: i32 = 1;
const DEFAULT_POSTGRES_URL: &str = "postgres://localhost/hathaway";
#[cfg(feature = "valkey")]
const DEFAULT_VALKEY_URL: &str = "redis://localhost:6379";
const DEFAULT_MIN_CASH_RESERVE: &str = "5";
const DEFAULT_MAX_POSITION_SIZE: &str = "5";
const DEFAULT_ERROR_BACKOFF: &str = "10s";
const DEFAULT_MIN_CYCLE_INTERVAL: &str = "1s";
const DEFAULT_HEALTH_CHECK_PORT: u16 = 8080;
#[cfg(feature = "otel")]
const DEFAULT_OTEL_EXPORTER: &str = "console";
const DEFAULT_MIN_RATIONALE_LENGTH: usize = 50;
const DEFAULT_MIN_RISK_ASSESSMENT_LENGTH: usize = 50;
const DEFAULT_CURRENCY: &str = "USD";
const DEFAULT_EXCHANGE: &str = "SMART";

#[cfg(feature = "otel")]
#[derive(Clone, Copy, clap::ValueEnum)]
enum OtelExporter {
    Otlp,
    Console,
    None,
}

const DEFAULT_SYMBOLS: &[&str] = &[
    "AAPL", "MSFT", "GOOG", "AMZN", "NVDA", "META", "TSLA", "JPM", "V", "UNH", "JNJ", "XOM", "PG",
    "MA", "HD", "AVGO", "MRK", "COST", "PEP", "SPY", "QQQ", "IWM", "DIA", "VTI", "VOO", "VEA",
    "VWO", "BND", "GLD",
];

#[derive(clap::Parser)]
#[command(about = "AI-powered stock and ETF trading agent", version)]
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
    /// The PostgreSQL database URL.
    #[arg(long, env, default_value = DEFAULT_POSTGRES_URL)]
    postgres_url: String,
    /// The Valkey or Redis URL.
    #[cfg(feature = "valkey")]
    #[arg(long, env, default_value = DEFAULT_VALKEY_URL)]
    valkey_url: String,
    /// Symbols to watch.
    #[arg(long, env, value_delimiter = ',')]
    symbol: Vec<String>,
    /// A minimum cash reserve as a percentage of cash balance.
    #[arg(
        long,
        env,
        default_value = DEFAULT_MIN_CASH_RESERVE,
        value_parser = parse_percentage,
    )]
    min_cash_reserve: Decimal,
    /// A maximum position size as a percentage of total portfolio value.
    #[arg(
        long,
        env,
        default_value = DEFAULT_MAX_POSITION_SIZE,
        value_parser = parse_percentage,
    )]
    max_position_size: Decimal,
    /// A backoff duration after errors.
    #[arg(long, env, default_value = DEFAULT_ERROR_BACKOFF)]
    error_backoff: DurationString,
    /// A minimum cycle interval.
    #[arg(long, env, default_value = DEFAULT_MIN_CYCLE_INTERVAL)]
    min_cycle_interval: DurationString,
    /// A minimum rationale length in characters.
    #[arg(long, env, default_value_t = DEFAULT_MIN_RATIONALE_LENGTH)]
    min_rationale_length: usize,
    /// A minimum risk assessment length in characters.
    #[arg(long, env, default_value_t = DEFAULT_MIN_RISK_ASSESSMENT_LENGTH)]
    min_risk_assessment_length: usize,
    /// A currency.
    #[arg(long, env, default_value = DEFAULT_CURRENCY)]
    currency: String,
    /// An exchange.
    #[arg(long, env, default_value = DEFAULT_EXCHANGE)]
    exchange: String,
    /// A health check port.
    #[arg(long, env, default_value_t = DEFAULT_HEALTH_CHECK_PORT)]
    health_check_port: u16,
    /// A namespace prefix for AWS Secrets Manager secret names.
    #[cfg(feature = "aws")]
    #[arg(long, env)]
    aws_secret_namespace: Option<String>,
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

fn parse_percentage(value: &str) -> Result<Decimal, String> {
    let number = Decimal::from_str(value).map_err(|error| error.to_string())?;

    if number < Decimal::ZERO || number > Decimal::ONE_HUNDRED {
        return Err(format!("{number} is not in the range [0, 100]"));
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
        .with(tracing_opentelemetry::MetricsLayer::new(
            meter_provider.clone(),
        ))
        .with(tracing_opentelemetry::layer().with_tracer(tracer_provider.tracer(TRACE_SCOPE_NAME)))
        .init();

    Ok((logger_provider, meter_provider, tracer_provider))
}

async fn run(arguments: Arguments) -> Result<(), Box<dyn Error>> {
    let pool = PgPool::connect(&arguments.postgres_url).await?;

    sqlx::migrate!("migrations/postgres").run(&pool).await?;

    let symbols = if arguments.symbol.is_empty() {
        DEFAULT_SYMBOLS
            .iter()
            .map(|symbol| symbol.to_string())
            .collect()
    } else {
        arguments.symbol
    };

    info!(
        model = arguments.openai_model.as_str(),
        symbols = symbols.len(),
        "initializing agent",
    );

    let _cache = feature!(if ("valkey") {
        hathaway::ValkeyCache::new(&arguments.valkey_url).await?
    } else {
        hathaway::MemoryCache::new()
    });

    let secret_store = feature!(if ("aws") {
        hathaway::AwsSecretStore::new(arguments.aws_secret_namespace).await?
    } else {
        hathaway::EnvironmentSecretStore::new()
    });

    let job_processor = Arc::new(JobProcessor::new());

    let broker = Broker::new(
        Arc::new(
            InteractiveBrokersBrokerClient::new(
                &arguments.ib_gateway_address,
                arguments.ib_client_id,
                &secret_store.get("ib_account_id").await?,
            )
            .await?,
        ),
        Arc::new(PostgresContractStore::new(pool.clone())),
        Arc::new(PostgresPriceTickStore::new(pool.clone())),
        Arc::new(PostgresSizeTickStore::new(pool.clone())),
        job_processor.clone(),
    );

    let agent = TradingAgent::new(
        Box::new(OpenaiClient::new(
            secret_store.get("openai_api_key").await?,
            arguments.openai_model,
            build_system_prompt(
                arguments.max_position_size,
                arguments.min_cash_reserve,
                arguments.min_cycle_interval.into(),
                arguments.min_rationale_length,
                arguments.min_risk_assessment_length,
            ),
            arguments.openai_temperature,
        )),
        broker,
        Arc::new(PostgresTradeStore::new(pool)),
        Arc::new(ClockTimer::new()),
        AgentConfig::new(
            symbols,
            arguments.currency,
            arguments.exchange,
            arguments.min_cash_reserve / Decimal::ONE_HUNDRED,
            arguments.max_position_size / Decimal::ONE_HUNDRED,
            arguments.min_cycle_interval.into(),
            arguments.error_backoff.into(),
            arguments.min_rationale_length,
            arguments.min_risk_assessment_length,
        ),
    );

    select! {
        result = agent.run() => result?,
        result = health_check::serve(arguments.health_check_port) => result?,
        result = job_processor.run() => result?,
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_zero_percentage() {
        assert_eq!(parse_percentage("0").unwrap(), Decimal::ZERO);
    }

    #[test]
    fn parse_hundred_percentage() {
        assert_eq!(parse_percentage("100").unwrap(), Decimal::ONE_HUNDRED);
    }

    #[test]
    fn parse_fractional_percentage() {
        assert_eq!(parse_percentage("5.5").unwrap(), Decimal::new(55, 1));
    }

    #[test]
    fn reject_negative_percentage() {
        assert!(parse_percentage("-1").is_err());
    }

    #[test]
    fn reject_over_hundred_percentage() {
        assert!(parse_percentage("100.1").is_err());
    }

    #[test]
    fn reject_non_numeric_percentage() {
        assert!(parse_percentage("abc").is_err());
    }
}
