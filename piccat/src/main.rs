//! Piccat.

extern crate alloc;

use alloc::{collections::BTreeSet, sync::Arc};
use clap::Parser;
use core::{cfg_select, error::Error, net::SocketAddr, time::Duration};
use piccat::{
    BarCalculator, BroadNewsSubscriber, Broker, BrokerService, BrokerServiceServer,
    ContractNewsProvider, InteractiveBrokersExternalBrokerClient, MarketDataProvider,
    MarketDepthProvider, MetricsLayer, OrderResultProcessor, SubscriptionMonitor,
};
use piccat_core::{
    Cache, ClockTimer, PermanentJobProcessor, SecretError, SecretStore, TransientJobProcessor,
    health_check,
};
use rustls::crypto::aws_lc_rs::default_provider;
use tokio::{select, signal};
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tracing::{error, info};

cfg_select! {
    feature = "postgres" => {
        use piccat::{PostgresAccountStore, PostgresBarStore, PostgresContractStore, PostgresExternalOrderStore, PostgresNewsStore, PostgresPriceTickStore, PostgresSizeTickStore, PostgresSubscriptionStore, PostgresTradeStore, run_postgres_migrations};
        use piccat_core::store::postgres::create_pool;
        use std::path::PathBuf;
        use tokio_postgres::Config;
    }
    _ => {
        use piccat::{TursoAccountStore, TursoBarStore, TursoContractStore, TursoExternalOrderStore, TursoNewsStore, TursoPriceTickStore, TursoSizeTickStore, TursoSubscriptionStore, TursoTradeStore, run_turso_migrations};
    }
}

const SCOPE_NAME: &str = "piccat";
const DEFAULT_PORT: u16 = 50051;
const DEFAULT_HEALTH_CHECK_PORT: u16 = 8080;
const DEFAULT_IB_LIVE_GATEWAY_ADDRESS: &str = "127.0.0.1:4002";
const DEFAULT_IB_CLIENT_ID: i32 = 1;
const SUBSCRIPTION_MONITOR_INTERVAL: Duration = Duration::from_secs(60);
#[cfg(feature = "valkey")]
const DEFAULT_VALKEY_URL: &str = "redis://localhost:6379";

cfg_select! {
    feature = "postgres" => {
        const DEFAULT_POSTGRES_URL: &str = "postgres://localhost/piccat";
        const DEFAULT_POSTGRES_MAX_CONNECTIONS: usize = 50;
    }
    _ => {
        const DEFAULT_TURSO_DATABASE_PATH: &str = "piccat.db";
    }
}

#[derive(clap::Parser)]
#[command(about = "Piccat, the broker", version)]
struct Arguments {
    /// A gRPC server port.
    #[arg(long, env, default_value_t = DEFAULT_PORT)]
    port: u16,
    /// The live IB Gateway address.
    #[arg(long, env, default_value = DEFAULT_IB_LIVE_GATEWAY_ADDRESS)]
    live_ib_gateway_address: String,
    /// The paper IB Gateway address.
    #[arg(long, env)]
    paper_ib_gateway_address: Option<String>,
    /// The TWS API client ID.
    #[arg(long, env, default_value_t = DEFAULT_IB_CLIENT_ID)]
    ib_client_id: i32,
    /// Whether Nagle's algorithm is enabled on the TWS API connection.
    #[arg(long, env, default_value_t = false)]
    ib_nagle: bool,
    /// IB news provider codes.
    #[arg(long, env, value_delimiter = ',')]
    ib_news_providers: Vec<String>,
    /// A maximum number of market data subscriptions.
    #[arg(long, env)]
    market_data_subscription_limit: Option<usize>,
    /// A maximum number of market depth subscriptions.
    #[arg(long, env)]
    market_depth_subscription_limit: Option<usize>,
    /// A maximum number of contract news subscriptions.
    #[arg(long, env)]
    contract_news_subscription_limit: Option<usize>,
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
    /// The Valkey URL.
    #[cfg(feature = "valkey")]
    #[arg(long, env, default_value = DEFAULT_VALKEY_URL)]
    valkey_url: String,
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
    let secret_store = cfg_select! {
        feature = "aws" => { piccat_core::AwsSecretStore::try_new().await? }
        _ => { piccat_core::EnvironmentSecretStore::new() }
    };

    let timer = Arc::new(ClockTimer::new());

    let (
        account_store,
        contract_store,
        price_tick_store,
        size_tick_store,
        bar_store,
        external_order_store,
        trade_store,
        news_store,
        subscription_store,
    ) = cfg_select! {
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
                Arc::new(PostgresAccountStore::new(pool.clone(), timer.clone())),
                Arc::new(PostgresContractStore::new(pool.clone())),
                Arc::new(PostgresPriceTickStore::new(pool.clone())),
                Arc::new(PostgresSizeTickStore::new(pool.clone())),
                Arc::new(PostgresBarStore::new(pool.clone())),
                Arc::new(PostgresExternalOrderStore::new(pool.clone(), timer.clone())),
                Arc::new(PostgresTradeStore::new(pool.clone(), timer.clone())),
                Arc::new(PostgresNewsStore::new(pool.clone(), timer.clone())),
                Arc::new(PostgresSubscriptionStore::new(pool)),
            )
        }}
        _ => {{
            let database = turso::Builder::new_local(&arguments.turso_database_path)
                .experimental_custom_types(true)
                .build()
                .await?;

            run_turso_migrations(&database).await?;

            (
                Arc::new(TursoAccountStore::new(database.clone(), timer.clone())),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(database.clone(), timer.clone())),
                Arc::new(TursoTradeStore::new(database.clone(), timer.clone())),
                Arc::new(TursoNewsStore::new(database.clone(), timer.clone())),
                Arc::new(TursoSubscriptionStore::new(database)),
            )
        }}
    };

    let cache: Arc<dyn Cache + Send + Sync> = cfg_select! {
        feature = "valkey" => { Arc::new(piccat_core::ValkeyCache::try_new(&arguments.valkey_url).await?) }
        _ => { Arc::new(piccat_core::MemoryCache::new()) }
    };

    let transient_job_processor = Arc::new(TransientJobProcessor::new());
    let permanent_job_processor = Arc::new(PermanentJobProcessor::new());

    info!(
        client_id = arguments.ib_client_id,
        live_address = %arguments.live_ib_gateway_address,
        paper_address = %arguments.paper_ib_gateway_address.as_deref().unwrap_or(""),
        "connecting to interactive brokers gateways",
    );

    let client = Arc::new(
        InteractiveBrokersExternalBrokerClient::try_new(
            &arguments.live_ib_gateway_address,
            arguments.paper_ib_gateway_address.as_deref(),
            arguments.ib_client_id,
            account_store.as_ref(),
            arguments.ib_nagle,
            cache,
            parse_news_providers(arguments.ib_news_providers),
            &permanent_job_processor,
        )
        .await?,
    );

    let market_data_provider = MarketDataProvider::new(
        client.clone(),
        contract_store.clone(),
        price_tick_store,
        size_tick_store,
        bar_store.clone(),
        Arc::new(BarCalculator::new(
            bar_store,
            &opentelemetry::global::meter(SCOPE_NAME),
        )),
        subscription_store.clone(),
        arguments.market_data_subscription_limit,
        transient_job_processor.clone(),
        timer.clone(),
        &opentelemetry::global::meter(SCOPE_NAME),
    );

    let market_depth_provider = MarketDepthProvider::new(
        client.clone(),
        contract_store.clone(),
        subscription_store.clone(),
        arguments.market_depth_subscription_limit,
        transient_job_processor.clone(),
        timer.clone(),
    );

    let contract_news_provider = ContractNewsProvider::new(
        client.clone(),
        contract_store.clone(),
        news_store.clone(),
        subscription_store.clone(),
        arguments.contract_news_subscription_limit,
        transient_job_processor.clone(),
        timer.clone(),
    );

    let subscription_monitor = SubscriptionMonitor::new(
        subscription_store,
        timer,
        SUBSCRIPTION_MONITOR_INTERVAL,
        &opentelemetry::global::meter(SCOPE_NAME),
    );

    let broker = Broker::new(
        client.clone(),
        contract_store.clone(),
        external_order_store.clone(),
        trade_store.clone(),
        news_store.clone(),
        &opentelemetry::global::meter(SCOPE_NAME),
    );

    contract_news_provider.restore_subscriptions().await?;
    market_data_provider.restore_subscriptions().await?;
    market_depth_provider.restore_subscriptions().await?;

    let order_result_processor = OrderResultProcessor::new(
        client.clone(),
        contract_store,
        external_order_store,
        trade_store,
        &opentelemetry::global::meter(SCOPE_NAME),
    );

    let broad_news_subscriber = BroadNewsSubscriber::new(client, news_store);

    let address = SocketAddr::from(([0, 0, 0, 0], arguments.port));

    let router = if let Some(tls_config) = server_tls_config(&secret_store).await? {
        info!(%address, "starting broker server with TLS");
        Server::builder().tls_config(tls_config)?
    } else {
        info!(%address, "starting broker server without TLS");
        Server::builder()
    }
    .layer(MetricsLayer::new(&opentelemetry::global::meter(SCOPE_NAME)))
    .add_service(BrokerServiceServer::new(BrokerService::new(
        broker,
        contract_news_provider,
        market_data_provider,
        market_depth_provider,
    )));

    select! {
        result = router.serve_with_shutdown(address, shutdown_signal()) => result?,
        result = transient_job_processor.run() => result?,
        result = permanent_job_processor.run() => result?,
        result = order_result_processor.run() => result?,
        result = broad_news_subscriber.run() => result?,
        result = subscription_monitor.run() => result?,
        result = health_check::serve(arguments.health_check_port) => result?,
    }

    Ok(())
}

async fn shutdown_signal() {
    let interrupt = async {
        let _ = signal::ctrl_c().await;
    };

    let terminate = cfg_select! {
        unix => {
            async {
                if let Ok(mut signal) = signal::unix::signal(signal::unix::SignalKind::terminate())
                {
                    signal.recv().await;
                }
            }
        }
        _ => { core::future::pending::<()>() }
    };

    select! {
        () = interrupt => info!("received SIGINT, shutting down"),
        () = terminate => info!("received SIGTERM, shutting down"),
    }
}

async fn server_tls_config(
    secret_store: &impl SecretStore,
) -> Result<Option<ServerTlsConfig>, SecretError> {
    match (
        secret_store.try_get("tls_certificate").await?,
        secret_store.try_get("tls_key").await?,
    ) {
        (Some(certificate), Some(key)) => Ok(Some(
            ServerTlsConfig::new().identity(Identity::from_pem(certificate, key)),
        )),
        (None, None) => Ok(None),
        (Some(_), None) | (None, Some(_)) => {
            Err(SecretError::new("TLS certificate and key both required"))
        }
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

    mod tls {
        use super::*;
        use async_trait::async_trait;

        struct StubSecretStore {
            certificate: Result<Option<String>, ()>,
            key: Result<Option<String>, ()>,
        }

        #[async_trait]
        impl SecretStore for StubSecretStore {
            async fn try_get(&self, name: &str) -> Result<Option<String>, SecretError> {
                match name {
                    "tls_certificate" => self.certificate.clone(),
                    "tls_key" => self.key.clone(),
                    _ => Ok(None),
                }
                .map_err(|()| SecretError::new(format!("failed to fetch secret: {name}")))
            }
        }

        #[tokio::test]
        async fn enable_with_certificate_and_key() {
            assert!(
                server_tls_config(&StubSecretStore {
                    certificate: Ok(Some("certificate".into())),
                    key: Ok(Some("key".into())),
                })
                .await
                .unwrap()
                .is_some()
            );
        }

        #[tokio::test]
        async fn disable_without_certificate_and_key() {
            assert!(
                server_tls_config(&StubSecretStore {
                    certificate: Ok(None),
                    key: Ok(None),
                })
                .await
                .unwrap()
                .is_none()
            );
        }

        #[tokio::test]
        async fn fail_without_certificate() {
            assert!(
                server_tls_config(&StubSecretStore {
                    certificate: Ok(None),
                    key: Ok(Some("key".into())),
                })
                .await
                .is_err()
            );
        }

        #[tokio::test]
        async fn fail_without_key() {
            assert!(
                server_tls_config(&StubSecretStore {
                    certificate: Ok(Some("certificate".into())),
                    key: Ok(None),
                })
                .await
                .is_err()
            );
        }

        #[tokio::test]
        async fn fail_on_secret_store_error() {
            assert!(
                server_tls_config(&StubSecretStore {
                    certificate: Err(()),
                    key: Ok(None),
                })
                .await
                .is_err()
            );
        }
    }
}
