//! Gigi.

extern crate alloc;

use alloc::{collections::BTreeSet, sync::Arc};
use clap::Parser;
use core::{cfg_select, error::Error, net::SocketAddr};
use gigi::{BrokerServer, BrokerService};
use hathaway::{
    Broker, Cache, ClockTimer, InteractiveBrokersBrokerClient, SecretStore, TransientJobProcessor,
};
use rustls::crypto::aws_lc_rs::default_provider;
use tokio::{select, signal};
use tonic::transport::Server;
use tracing::{error, info};

cfg_select! {
    feature = "postgres" => {
        use hathaway::{
            PostgresBarStore, PostgresContractStore, PostgresExternalOrderStore, PostgresNewsStore,
            PostgresPriceTickStore, PostgresSizeTickStore, PostgresTradeStore,
        };
        use sqlx::{PgPool, migrate::MigrateError, postgres::PgConnectOptions};
    }
    _ => {
        use hathaway::{
            TursoBarStore, TursoContractStore, TursoExternalOrderStore, TursoNewsStore,
            TursoPriceTickStore, TursoSizeTickStore, TursoTradeStore, run_turso_migrations,
        };
    }
}

const SCOPE_NAME: &str = "gigi";
const DEFAULT_PORT: u16 = 50051;
const DEFAULT_IB_GATEWAY_ADDRESS: &str = "127.0.0.1:4002";
const DEFAULT_IB_CLIENT_ID: i32 = 1;
#[cfg(feature = "valkey")]
const DEFAULT_VALKEY_URL: &str = "redis://localhost:6379";

cfg_select! {
    feature = "postgres" => {
        const DEFAULT_POSTGRES_URL: &str = "postgres://localhost/hathaway";
    }
    _ => {
        const DEFAULT_TURSO_DATABASE_PATH: &str = "hathaway.db";
    }
}

#[derive(clap::Parser)]
#[command(about = "Gigi, the broker", version)]
struct Arguments {
    /// A gRPC server port.
    #[arg(long, env, default_value_t = DEFAULT_PORT)]
    port: u16,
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

    tracing_subscriber::fmt::init();

    let result = run(Arguments::parse()).await;

    if let Err(error) = &result {
        error!(%error, "unexpected termination");
    }

    result
}

async fn run(arguments: Arguments) -> Result<(), Box<dyn Error>> {
    // TODO Move in SQL migration scripts and run migrations here.
    // TODO Implement observability.
    // TODO Use TLS.
    // TODO Support paper accounts simultaneously.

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
        external_order_store,
        trade_store,
        news_store,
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

            match sqlx::migrate!("../hathaway/migrations/postgres").run(&pool).await {
                Ok(()) | Err(MigrateError::VersionMissing(_)) => {}
                Err(error) => return Err(error.into()),
            }

            (
                Arc::new(PostgresContractStore::new(pool.clone())),
                Arc::new(PostgresPriceTickStore::new(pool.clone())),
                Arc::new(PostgresSizeTickStore::new(pool.clone())),
                Arc::new(PostgresBarStore::new(pool.clone())),
                Arc::new(PostgresExternalOrderStore::new(pool.clone(), timer.clone())),
                Arc::new(PostgresTradeStore::new(pool.clone(), timer.clone())),
                Arc::new(PostgresNewsStore::new(pool, timer.clone())),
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
                Arc::new(TursoExternalOrderStore::new(database.clone(), timer.clone())),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
            )
        }}
    };

    let cache: Arc<dyn Cache + Send + Sync> = cfg_select! {
        feature = "valkey" => { Arc::new(hathaway::ValkeyCache::try_new(&arguments.valkey_url).await?) }
        _ => { Arc::new(hathaway::MemoryCache::new()) }
    };

    let transient_job_processor = Arc::new(TransientJobProcessor::new());

    info!(
        address = arguments.ib_gateway_address.as_str(),
        client_id = arguments.ib_client_id,
        "connecting to interactive brokers",
    );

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
            trade_store,
            news_store,
            transient_job_processor.clone(),
            timer,
            &opentelemetry::global::meter(SCOPE_NAME),
        )
        .await?,
    );

    let address = SocketAddr::from(([0, 0, 0, 0], arguments.port));

    info!(%address, "starting broker server");

    select! {
        result = Server::builder()
            .add_service(BrokerServer::new(BrokerService::new(broker)))
            .serve_with_shutdown(address, shutdown_signal()) => result?,
        result = transient_job_processor.run() => result?,
    }

    Ok(())
}

async fn shutdown_signal() {
    let interrupt = async {
        let _ = signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) = signal::unix::signal(signal::unix::SignalKind::terminate()) {
            signal.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = core::future::pending::<()>();

    select! {
        () = interrupt => info!("received SIGINT, shutting down"),
        () = terminate => info!("received SIGTERM, shutting down"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod news_providers {
        use super::*;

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
    }
}
