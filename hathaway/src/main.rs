//! Hathaway, the AI-powered stock and ETF trading agent.

extern crate alloc;

use alloc::sync::Arc;
use cfg_elif::expr::feature;
use clap::Parser;
use core::{error::Error, str::FromStr};
use duration_string::DurationString;
use hathaway::{
    AgentConfig, Broker, ClockTimer, InteractiveBrokersBrokerClient, OpenAiClient,
    PostgresPriceTickStore, PostgresSizeTickStore, PostgresTradeStore, SecretStore, TradingAgent,
    build_system_prompt,
};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{LogExporter, SpanExporter};
use opentelemetry_sdk::{logs::SdkLoggerProvider, trace::SdkTracerProvider};
use rust_decimal::Decimal;
use tracing::info;
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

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
const DEFAULT_MIN_RATIONALE_LENGTH: usize = 50;
const DEFAULT_MIN_RISK_ASSESSMENT_LENGTH: usize = 50;

const DEFAULT_WATCH_SYMBOLS: &[&str] = &[
    "AAPL", "MSFT", "GOOG", "AMZN", "NVDA", "META", "TSLA", "BRK.B", "JPM", "V", "UNH", "JNJ",
    "XOM", "PG", "MA", "HD", "AVGO", "MRK", "COST", "PEP", "SPY", "QQQ", "IWM", "DIA", "VTI",
    "VOO", "VEA", "VWO", "BND", "GLD",
];

#[derive(clap::Parser)]
#[command(about = "AI-powered stock and ETF trading agent", version)]
struct Arguments {
    /// An OpenAI model to use.
    #[arg(long, env, default_value = DEFAULT_OPENAI_MODEL)]
    openai_model: String,
    /// An OpenAI model temperature.
    #[arg(long, env, default_value_t = DEFAULT_OPENAI_TEMPERATURE)]
    openai_temperature: f32,
    /// A TWS or IB Gateway address (host:port).
    #[arg(long, env, default_value = DEFAULT_IB_GATEWAY_ADDRESS)]
    ib_gateway_address: String,
    /// A TWS API client identifier.
    #[arg(long, env, default_value_t = DEFAULT_IB_CLIENT_ID)]
    ib_client_id: i32,
    /// A PostgreSQL database URL.
    #[arg(long, env, default_value = DEFAULT_POSTGRES_URL)]
    postgres_url: String,
    /// A Valkey or Redis URL.
    #[cfg(feature = "valkey")]
    #[arg(long, env, default_value = DEFAULT_VALKEY_URL)]
    valkey_url: String,
    /// Ticker symbols to watch.
    #[arg(long, env, value_delimiter = ',')]
    symbol: Vec<String>,
    /// Minimum cash reserve as a percentage of cash balance.
    #[arg(
        long,
        env,
        default_value = DEFAULT_MIN_CASH_RESERVE,
        value_parser = parse_percentage,
    )]
    min_cash_reserve: Decimal,
    /// Maximum position size as a percentage of total portfolio value.
    #[arg(
        long,
        env,
        default_value = DEFAULT_MAX_POSITION_SIZE,
        value_parser = parse_percentage,
    )]
    max_position_size: Decimal,
    /// Backoff duration after errors.
    #[arg(long, env, default_value = DEFAULT_ERROR_BACKOFF)]
    error_backoff: DurationString,
    /// Minimum cycle interval.
    #[arg(long, env, default_value = DEFAULT_MIN_CYCLE_INTERVAL)]
    min_cycle_interval: DurationString,
    /// Minimum rationale length in characters.
    #[arg(long, env, default_value_t = DEFAULT_MIN_RATIONALE_LENGTH)]
    min_rationale_length: usize,
    /// Minimum risk assessment length in characters.
    #[arg(long, env, default_value_t = DEFAULT_MIN_RISK_ASSESSMENT_LENGTH)]
    min_risk_assessment_length: usize,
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
    let (tracer_provider, logger_provider) = init_telemetry()?;

    let result = run().await;

    tracer_provider.shutdown()?;
    logger_provider.shutdown()?;

    result
}

fn init_telemetry() -> Result<(SdkTracerProvider, SdkLoggerProvider), Box<dyn Error>> {
    let tracer_provider = SdkTracerProvider::builder()
        .with_batch_exporter(SpanExporter::builder().with_tonic().build()?)
        .build();

    let logger_provider = SdkLoggerProvider::builder()
        .with_batch_exporter(LogExporter::builder().with_tonic().build()?)
        .build();

    tracing_subscriber::registry()
        .with(EnvFilter::from_default_env())
        .with(tracing_subscriber::fmt::layer())
        .with(tracing_opentelemetry::layer().with_tracer(tracer_provider.tracer("hathaway")))
        .with(OpenTelemetryTracingBridge::new(&logger_provider))
        .init();

    Ok((tracer_provider, logger_provider))
}

async fn run() -> Result<(), Box<dyn Error>> {
    let arguments = Arguments::parse();

    let symbols = if arguments.symbol.is_empty() {
        DEFAULT_WATCH_SYMBOLS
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
        hathaway::AwsSecretStore::new().await?
    } else {
        hathaway::EnvironmentSecretStore::new()
    });

    let broker = Broker::new(
        Arc::new(
            InteractiveBrokersBrokerClient::new(
                &arguments.ib_gateway_address,
                arguments.ib_client_id,
            )
            .await?,
        ),
        Arc::new(PostgresPriceTickStore::new(&arguments.postgres_url).await?),
        Arc::new(PostgresSizeTickStore::new(&arguments.postgres_url).await?),
    );

    broker.subscribe(&symbols).await?;

    TradingAgent::new(
        Box::new(OpenAiClient::new(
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
        Arc::new(PostgresTradeStore::new(&arguments.postgres_url).await?),
        Arc::new(ClockTimer::new()),
        symbols,
        AgentConfig::new(
            arguments.min_cash_reserve / Decimal::ONE_HUNDRED,
            arguments.max_position_size / Decimal::ONE_HUNDRED,
            arguments.min_cycle_interval.into(),
            arguments.error_backoff.into(),
            arguments.min_rationale_length,
            arguments.min_risk_assessment_length,
        ),
    )
    .run()
    .await?;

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
