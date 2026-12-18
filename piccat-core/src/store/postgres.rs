//! PostgreSQL utilities.

use super::StoreError;
use alloc::sync::Arc;
use core::time::Duration;
use deadpool_postgres::{
    Manager, ManagerConfig, Metrics, Object, Pool, RecyclingMethod, Runtime, WeakPool,
};
use refinery::Runner;
use rustls::{
    ClientConfig, RootCertStore,
    crypto::aws_lc_rs,
    pki_types::{CertificateDer, pem::PemObject},
};
use std::path::Path;
use tokio::{fs::read, spawn, time::interval};
use tokio_postgres::{Config, NoTls};
use tokio_postgres_rustls::MakeRustlsConnect;
#[cfg(any(test, feature = "test"))]
use uuid::Uuid;

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(30);
const IDLE_TIMEOUT: Duration = Duration::from_mins(10);
const MAX_LIFETIME: Duration = Duration::from_mins(30);
const CLEANUP_INTERVAL: Duration = Duration::from_mins(1);
const MIGRATION_LOCK_ID: i64 = 0x7265_6669_6e65_7279;
const MAX_IDENTIFIER_LENGTH: usize = 63;
#[cfg(any(test, feature = "test"))]
const TEST_MAX_CONNECTIONS: usize = 10;

/// Creates a connection pool.
///
/// Connections use TLS only if a path to CA certificates is given, and verify servers with them.
/// They use a schema only if its name is given. The name consists of at most 63 ASCII lowercase
/// letters, digits, and underscores. The schema is created if it does not exist.
pub async fn create_pool(
    mut config: Config,
    max_size: usize,
    tls_ca_path: Option<&Path>,
    schema: Option<&str>,
) -> Result<Pool, StoreError> {
    let schema = schema.map(quote_schema).transpose()?;

    if let Some(schema) = &schema {
        config.options(format!("-c search_path={schema}"));
    }

    let manager_config = ManagerConfig {
        recycling_method: RecyclingMethod::Verified,
    };
    let pool = Pool::builder(if let Some(path) = tls_ca_path {
        Manager::from_config(
            config,
            MakeRustlsConnect::new(tls_config(&read(path).await?)?),
            manager_config,
        )
    } else {
        Manager::from_config(config, NoTls, manager_config)
    })
    .max_size(max_size)
    .runtime(Runtime::Tokio1)
    .wait_timeout(Some(CONNECTION_TIMEOUT))
    .create_timeout(Some(CONNECTION_TIMEOUT))
    .recycle_timeout(Some(CONNECTION_TIMEOUT))
    .build()?;

    if let Some(schema) = schema {
        pool.get()
            .await?
            .batch_execute(&format!("create schema if not exists {schema}"))
            .await?;
    }

    spawn(close_stale_connections(pool.weak()));

    Ok(pool)
}

fn quote_schema(name: &str) -> Result<String, StoreError> {
    if name.is_empty()
        || name.len() > MAX_IDENTIFIER_LENGTH
        || !name
            .chars()
            .all(|character| matches!(character, 'a'..='z' | '0'..='9' | '_'))
    {
        return Err(StoreError::new(format!("invalid schema name: {name}")));
    }

    Ok(format!(r#""{name}""#))
}

fn tls_config(certificates: &[u8]) -> Result<ClientConfig, StoreError> {
    let mut store = RootCertStore::empty();

    for certificate in CertificateDer::pem_slice_iter(certificates) {
        store.add(certificate?)?;
    }

    if store.is_empty() {
        return Err(StoreError::new("no CA certificates"));
    }

    Ok(
        ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(store)
            .with_no_client_auth(),
    )
}

// Close idle connections so that databases can scale down to zero.
async fn close_stale_connections(pool: WeakPool) {
    let mut interval = interval(CLEANUP_INTERVAL);

    loop {
        interval.tick().await;

        let Some(pool) = pool.upgrade() else {
            return;
        };

        pool.retain(|_, metrics| is_fresh(metrics));
    }
}

fn is_fresh(metrics: Metrics) -> bool {
    metrics.last_used() < IDLE_TIMEOUT && metrics.age() < MAX_LIFETIME
}

/// Runs migrations.
pub async fn run_migrations(pool: &Pool, runner: Runner) -> Result<(), StoreError> {
    let mut client = Object::take(pool.get().await?);

    client
        .execute("select pg_advisory_lock($1)", &[&MIGRATION_LOCK_ID])
        .await?;
    runner
        .set_abort_divergent(false)
        .set_abort_missing(false)
        .run_async(&mut *client)
        .await?;

    Ok(())
}

/// Creates a connection pool on a new schema for testing.
///
/// # Panics
///
/// Panics if a database is unavailable.
#[cfg(any(test, feature = "test"))]
pub async fn create_test_pool() -> Pool {
    create_test_pool_with_schema(&format!("test_{}", Uuid::now_v7().simple())).await
}

#[cfg(any(test, feature = "test"))]
async fn create_test_pool_with_schema(schema: &str) -> Pool {
    create_pool(
        std::env::var("POSTGRES_URL").unwrap().parse().unwrap(),
        TEST_MAX_CONNECTIONS,
        std::env::var_os("POSTGRES_TLS_CA_PATH")
            .as_deref()
            .map(Path::new),
        Some(schema),
    )
    .await
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[tokio::test]
    async fn create_pool_without_connection() {
        let pool = create_pool(Config::new(), 1, None, None).await.unwrap();

        assert_eq!(pool.status().size, 0);
        assert_eq!(pool.status().max_size, 1);
    }

    mod schema {
        use super::*;

        #[cfg(feature = "postgres-test")]
        #[tokio::test]
        async fn create_pool_with_schema() {
            let schema = format!("test_{}", Uuid::now_v7().simple());
            let pool = create_test_pool_with_schema(&schema).await;

            for client in [pool.get().await.unwrap(), pool.get().await.unwrap()] {
                let row = client
                    .query_one(
                        "select current_schema(), current_setting('search_path')",
                        &[],
                    )
                    .await
                    .unwrap();

                assert_eq!(row.get::<_, &str>(0), schema);
                assert_eq!(row.get::<_, &str>(1), format!(r#""{schema}""#));
            }
        }

        #[tokio::test]
        async fn fail_with_invalid_name() {
            assert_eq!(
                create_pool(Config::new(), 1, None, Some("foo bar"))
                    .await
                    .err(),
                Some(StoreError::new("invalid schema name: foo bar"))
            );
        }

        #[test]
        fn quote_name() {
            assert_eq!(quote_schema("foo_1"), Ok(r#""foo_1""#.into()));
        }

        #[test]
        fn quote_longest_name() {
            assert!(quote_schema(&"a".repeat(MAX_IDENTIFIER_LENGTH)).is_ok());
        }

        #[test]
        fn reject_empty_name() {
            assert!(quote_schema("").is_err());
        }

        #[test]
        fn reject_long_name() {
            assert!(quote_schema(&"a".repeat(MAX_IDENTIFIER_LENGTH + 1)).is_err());
        }

        #[test]
        fn reject_uppercase_letter() {
            assert!(quote_schema("Foo").is_err());
        }

        #[test]
        fn reject_non_ascii_letter() {
            assert!(quote_schema("fóo").is_err());
        }

        #[test]
        fn reject_double_quote() {
            assert!(quote_schema(r#"foo"bar"#).is_err());
        }

        #[test]
        fn reject_space() {
            assert!(quote_schema("foo bar").is_err());
        }

        #[test]
        fn reject_backslash() {
            assert!(quote_schema(r"foo\bar").is_err());
        }
    }

    mod tls {
        use super::*;

        const CERTIFICATE: &[u8] = include_bytes!("postgres/ca.pem");

        #[tokio::test]
        async fn create_pool_with_certificates() {
            assert!(
                create_pool(
                    Config::new(),
                    1,
                    Some(Path::new(concat!(
                        env!("CARGO_MANIFEST_DIR"),
                        "/src/store/postgres/ca.pem"
                    ))),
                    None,
                )
                .await
                .is_ok()
            );
        }

        #[tokio::test]
        async fn fail_to_read_certificates() {
            assert!(
                create_pool(Config::new(), 1, Some(Path::new("missing.pem")), None)
                    .await
                    .is_err()
            );
        }

        #[test]
        fn parse_certificate() {
            assert!(tls_config(CERTIFICATE).is_ok());
        }

        #[test]
        fn parse_certificates() {
            assert!(tls_config(&[CERTIFICATE, CERTIFICATE].concat()).is_ok());
        }

        #[test]
        fn reject_no_certificate() {
            assert_eq!(
                tls_config(b"").err(),
                Some(StoreError::new("no CA certificates"))
            );
        }

        #[test]
        fn reject_invalid_certificate() {
            assert!(
                tls_config(b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n")
                    .is_err()
            );
        }

        #[test]
        fn reject_invalid_pem() {
            assert!(
                tls_config(b"-----BEGIN CERTIFICATE-----\n!\n-----END CERTIFICATE-----\n").is_err()
            );
        }
    }

    mod freshness {
        use super::*;

        fn metrics(age: Duration, idle_time: Option<Duration>) -> Metrics {
            let now = Instant::now();

            Metrics {
                created: now - age,
                recycled: idle_time.map(|time| now - time),
                recycle_count: 0,
            }
        }

        #[test]
        fn keep_new_connection() {
            assert!(is_fresh(metrics(Duration::ZERO, None)));
        }

        #[test]
        fn keep_recently_used_connection() {
            assert!(is_fresh(metrics(
                Duration::from_mins(20),
                Some(Duration::from_mins(1)),
            )));
        }

        #[test]
        fn close_unused_connection() {
            assert!(!is_fresh(metrics(Duration::from_mins(11), None)));
        }

        #[test]
        fn close_idle_connection() {
            assert!(!is_fresh(metrics(
                Duration::from_mins(20),
                Some(Duration::from_mins(11)),
            )));
        }

        #[test]
        fn close_old_connection() {
            assert!(!is_fresh(metrics(
                Duration::from_mins(31),
                Some(Duration::ZERO),
            )));
        }
    }

    #[cfg(feature = "postgres-test")]
    mod migrations {
        use super::*;
        use refinery::Migration;
        use tokio::time::timeout;
        use tokio_postgres::Client;

        const FOO: (&str, &str) = ("V1__create_foo", "create table foo (id integer)");
        const BAR: (&str, &str) = ("V2__create_bar", "create table bar (id integer)");

        fn runner(migrations: &[(&str, &str)]) -> Runner {
            Runner::new(
                &migrations
                    .iter()
                    .map(|(name, sql)| Migration::unapplied(name, sql).unwrap())
                    .collect::<Vec<_>>(),
            )
        }

        async fn table_exists(pool: &Pool, name: &str) -> bool {
            pool.get()
                .await
                .unwrap()
                .query_one("select to_regclass($1) is not null", &[&name])
                .await
                .unwrap()
                .get(0)
        }

        async fn lock_migrations(client: &Client) {
            timeout(
                Duration::from_secs(10),
                client.execute("select pg_advisory_lock($1)", &[&MIGRATION_LOCK_ID]),
            )
            .await
            .unwrap()
            .unwrap();
        }

        async fn unlock_migrations(client: &Client) {
            client
                .execute("select pg_advisory_unlock($1)", &[&MIGRATION_LOCK_ID])
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn apply_migrations() {
            let pool = create_test_pool().await;

            run_migrations(&pool, runner(&[FOO, BAR])).await.unwrap();

            assert!(table_exists(&pool, "foo").await);
            assert!(table_exists(&pool, "bar").await);
        }

        #[tokio::test]
        async fn apply_migrations_twice() {
            let pool = create_test_pool().await;

            run_migrations(&pool, runner(&[FOO])).await.unwrap();
            run_migrations(&pool, runner(&[FOO])).await.unwrap();

            assert!(table_exists(&pool, "foo").await);
        }

        #[tokio::test]
        async fn apply_new_migrations() {
            let pool = create_test_pool().await;

            run_migrations(&pool, runner(&[FOO])).await.unwrap();
            run_migrations(&pool, runner(&[FOO, BAR])).await.unwrap();

            assert!(table_exists(&pool, "bar").await);
        }

        #[tokio::test]
        async fn ignore_missing_migrations() {
            let pool = create_test_pool().await;

            run_migrations(&pool, runner(&[FOO, BAR])).await.unwrap();
            run_migrations(&pool, runner(&[FOO])).await.unwrap();
        }

        #[tokio::test]
        async fn ignore_divergent_migrations() {
            let pool = create_test_pool().await;

            run_migrations(&pool, runner(&[FOO])).await.unwrap();
            run_migrations(&pool, runner(&[("V1__create_foo", "select 1")]))
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn apply_new_migrations_after_divergent_migrations() {
            let pool = create_test_pool().await;

            run_migrations(&pool, runner(&[FOO])).await.unwrap();
            run_migrations(&pool, runner(&[("V1__create_foo", "select 1"), BAR]))
                .await
                .unwrap();

            assert!(table_exists(&pool, "bar").await);
        }

        #[tokio::test]
        async fn apply_migrations_to_each_schema() {
            let pool = create_test_pool().await;
            let other_pool = create_test_pool().await;

            run_migrations(&pool, runner(&[FOO, BAR])).await.unwrap();
            run_migrations(&other_pool, runner(&[FOO])).await.unwrap();

            assert!(table_exists(&other_pool, "foo").await);
            assert!(!table_exists(&other_pool, "bar").await);
        }

        #[tokio::test]
        async fn apply_new_migrations_across_pools() {
            let schema = format!("test_{}", Uuid::now_v7().simple());

            run_migrations(&create_test_pool_with_schema(&schema).await, runner(&[FOO]))
                .await
                .unwrap();

            let pool = create_test_pool_with_schema(&schema).await;

            assert!(table_exists(&pool, "foo").await);

            run_migrations(&pool, runner(&[FOO, BAR])).await.unwrap();

            assert!(table_exists(&pool, "bar").await);
        }

        #[tokio::test]
        async fn release_lock() {
            let pool = create_test_pool().await;

            run_migrations(&pool, runner(&[FOO])).await.unwrap();

            let client = create_test_pool().await.get().await.unwrap();
            lock_migrations(&client).await;
            unlock_migrations(&client).await;
        }

        #[tokio::test]
        async fn release_lock_after_failure() {
            let pool = create_test_pool().await;

            assert!(
                run_migrations(&pool, runner(&[("V1__fail", "invalid")]))
                    .await
                    .is_err()
            );

            let client = create_test_pool().await.get().await.unwrap();
            lock_migrations(&client).await;
            unlock_migrations(&client).await;
        }

        #[tokio::test]
        async fn wait_for_lock() {
            let pool = create_test_pool().await;
            let client = pool.get().await.unwrap();

            lock_migrations(&client).await;

            assert!(
                timeout(
                    Duration::from_millis(100),
                    run_migrations(&pool, runner(&[FOO]))
                )
                .await
                .is_err()
            );
            assert!(!table_exists(&pool, "foo").await);

            unlock_migrations(&client).await;
            run_migrations(&pool, runner(&[FOO])).await.unwrap();

            assert!(table_exists(&pool, "foo").await);
        }
    }
}
