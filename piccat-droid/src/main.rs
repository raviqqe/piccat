//! The algorithmic trader.

extern crate alloc;

use alloc::sync::Arc;
use clap::{Parser, builder::PossibleValuesParser};
use core::{error::Error, num::NonZeroU32, time::Duration};
use duration_string::DurationString;
use piccat::{
    BrokerClient,
    grpc::{BrokerClientArguments, ClientCommand},
};
use piccat_core::{BarInterval, ClockTimer, ContractId, RiskLimit, health_check};
use piccat_droid::{Trader, TraderConfig, static_algorithm, static_algorithm_names};
use rust_decimal::Decimal;
use tokio::select;
use tracing::{error, info};

const DEFAULT_BAR_INTERVAL: &str = "1m";
const DEFAULT_BAR_COUNT: &str = "100";
const DEFAULT_POLL_INTERVAL: &str = "10s";
const DEFAULT_ORDER_TIMEOUT: &str = "5m";
const DEFAULT_SUBMISSION_COOLDOWN: &str = "1m";
const DEFAULT_MAX_SUBMISSION_COOLDOWN: &str = "1h";
const DEFAULT_MIN_CASH_RESERVE: &str = "0";
const DEFAULT_MAX_POSITION_SIZE: &str = "1";
const SCOPE_NAME: &str = "piccat-droid";

#[derive(clap::Parser)]
#[command(about, version)]
struct Arguments {
    #[command(flatten)]
    piccat: BrokerClientArguments,
    /// An algorithm.
    #[arg(long, env, value_parser = PossibleValuesParser::new(static_algorithm_names()))]
    algorithm: String,
    /// A contract ID of a security to trade.
    #[arg(long, env)]
    contract_id: u32,
    /// A bar interval of 1m, 5m, 15m, 30m, 1h, 4h, or 1d.
    #[arg(long, env, default_value = DEFAULT_BAR_INTERVAL, value_parser = parse_bar_interval)]
    bar_interval: Duration,
    /// A maximum number of recent bars passed to the algorithm.
    #[arg(long, env, default_value = DEFAULT_BAR_COUNT)]
    bar_count: NonZeroU32,
    /// A polling interval of pending orders, retries, and broken bar streams.
    #[arg(long, env, default_value = DEFAULT_POLL_INTERVAL)]
    poll_interval: DurationString,
    /// A timeout of a pending order and its cancellation.
    #[arg(long, env, default_value = DEFAULT_ORDER_TIMEOUT)]
    order_timeout: DurationString,
    /// A cooldown after an order submission failure or timeout, doubled on every consecutive one.
    #[arg(long, env, default_value = DEFAULT_SUBMISSION_COOLDOWN)]
    submission_cooldown: DurationString,
    /// A maximum cooldown after consecutive order submission failures or timeouts.
    #[arg(long, env, default_value = DEFAULT_MAX_SUBMISSION_COOLDOWN)]
    max_submission_cooldown: DurationString,
    /// A minimum cash reserve as a ratio of total portfolio value in [0, 1].
    #[arg(long, env, default_value = DEFAULT_MIN_CASH_RESERVE)]
    min_cash_reserve: Decimal,
    /// A maximum position size as a ratio of total portfolio value in [0, 1].
    #[arg(long, env, default_value = DEFAULT_MAX_POSITION_SIZE)]
    max_position_size: Decimal,
    /// A health check port.
    #[arg(long, env, default_value_t = health_check::DEFAULT_PORT)]
    health_check_port: u16,
}

fn parse_bar_interval(value: &str) -> Result<Duration, String> {
    let duration = value
        .parse::<DurationString>()
        .map_err(|error| error.to_string())?
        .into();

    if !BarInterval::ALL.map(Duration::from).contains(&duration) {
        return Err(format!("unsupported bar interval: {value}"));
    }

    Ok(duration)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let arguments = match ClientCommand::<Arguments>::parse() {
        ClientCommand::ClientId(arguments) => {
            println!("{}", arguments.client_id().await?);

            return Ok(());
        }
        ClientCommand::Run(arguments) => arguments,
    };

    piccat_core::initialize_tracing();

    #[cfg(feature = "otel")]
    let _meter_provider = piccat_core::initialize_opentelemetry()?;

    let result = run(arguments).await;

    if let Err(error) = &result {
        error!(%error, "unexpected termination");
    }

    result
}

async fn run(arguments: Arguments) -> Result<(), Box<dyn Error>> {
    let risk_limit = RiskLimit::new(arguments.max_position_size, arguments.min_cash_reserve)?;

    info!(
        endpoint = arguments.piccat.endpoint(),
        algorithm = arguments.algorithm.as_str(),
        "initializing trader",
    );

    let timer = Arc::new(ClockTimer::new());
    let broker: Arc<dyn BrokerClient + Send + Sync> =
        Arc::new(arguments.piccat.connect(timer.clone()).await?);

    let mut trader = Trader::new(
        broker.clone(),
        Arc::new(
            static_algorithm(&arguments.algorithm)
                .ok_or_else(|| format!("unknown algorithm: {}", arguments.algorithm))?,
        ),
        timer,
        broker
            .contract(ContractId::new(arguments.contract_id))
            .await?,
        TraderConfig::new(
            arguments.bar_interval,
            arguments.bar_count,
            arguments.poll_interval.into(),
            arguments.order_timeout.into(),
            arguments.submission_cooldown.into(),
            arguments.max_submission_cooldown.into(),
            risk_limit,
        ),
        &opentelemetry::global::meter(SCOPE_NAME),
    );

    select! {
        () = trader.run() => {}
        result = health_check::serve(arguments.health_check_port) => result?,
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    const REQUIRED_ARGUMENTS: [&str; 4] = [
        "--piccat-audience=piccat",
        "--piccat-key-path=key.pem",
        "--algorithm=moving_average_crossover",
        "--contract-id=42",
    ];

    fn parse(arguments: &[&str]) -> Result<Arguments, clap::Error> {
        Arguments::try_parse_from(
            ["piccat-droid"]
                .into_iter()
                .chain(REQUIRED_ARGUMENTS)
                .chain(arguments.iter().copied()),
        )
    }

    #[test]
    fn verify_arguments() {
        ClientCommand::<Arguments>::command().debug_assert();
    }

    #[test]
    fn print_client_id_without_other_arguments() {
        assert!(matches!(
            ClientCommand::<Arguments>::try_parse_from([
                "piccat-droid",
                "client-id",
                "--piccat-key-path=key.pem",
            ]),
            Ok(ClientCommand::ClientId(_)),
        ));
    }

    #[test]
    fn parse_required_arguments() {
        let arguments = parse(&[]).unwrap();

        assert_eq!(arguments.algorithm, "moving_average_crossover");
        assert_eq!(arguments.contract_id, 42);
        assert_eq!(arguments.bar_count.get(), 100);
    }

    #[test]
    fn reject_unknown_algorithm() {
        assert!(parse(&["--algorithm=unknown"]).is_err());
    }

    #[test]
    fn parse_supported_bar_intervals() {
        for (value, interval) in ["1m", "5m", "15m", "30m", "1h", "4h", "1d"]
            .into_iter()
            .zip(BarInterval::ALL)
        {
            assert_eq!(
                parse(&[&format!("--bar-interval={value}")])
                    .unwrap()
                    .bar_interval,
                Duration::from(interval)
            );
        }
    }

    #[test]
    fn parse_equivalent_bar_interval() {
        assert_eq!(
            parse(&["--bar-interval=60s"]).unwrap().bar_interval,
            Duration::from_mins(1)
        );
    }

    #[test]
    fn reject_unsupported_bar_interval() {
        assert!(parse(&["--bar-interval=2m"]).is_err());
        assert!(parse(&["--bar-interval=0s"]).is_err());
    }

    #[test]
    fn reject_zero_bar_count() {
        assert!(parse(&["--bar-count=0"]).is_err());
    }
}
