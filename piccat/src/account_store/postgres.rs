//! A PostgreSQL account store.

use super::AccountStore;
use crate::AccountId;
use alloc::sync::Arc;
use async_trait::async_trait;
use deadpool_postgres::Pool;
use piccat_core::{BrokerKind, Timer, store::StoreError};
use tokio_postgres::Row;

/// An account store by PostgreSQL.
pub struct PostgresAccountStore {
    pool: Pool,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl PostgresAccountStore {
    /// Creates a store.
    pub fn new(pool: Pool, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { pool, timer }
    }
}

#[async_trait]
impl AccountStore for PostgresAccountStore {
    async fn get(
        &self,
        broker: BrokerKind,
        external_account: &str,
    ) -> Result<AccountId, StoreError> {
        let client = self.pool.get().await?;

        // Look up accounts first because conflicting inserts consume IDs too.
        if let Some(row) = client
            .query_opt(
                &client
                    .prepare_cached(
                        "select id from accounts \
                         where broker = $1::text::broker and external_account = $2",
                    )
                    .await?,
                &[&broker.to_string(), &external_account],
            )
            .await?
        {
            return id_from_row(&row);
        }

        id_from_row(
            &client
                .query_one(
                    &client
                        .prepare_cached(
                            "insert into accounts (broker, external_account, created_at) \
                             values ($1::text::broker, $2, $3) \
                             on conflict (broker, external_account) do update set external_account = excluded.external_account \
                             returning id",
                        )
                        .await?,
                    &[
                        &broker.to_string(),
                        &external_account,
                        &self.timer.now().await,
                    ],
                )
                .await?,
        )
    }
}

fn id_from_row(row: &Row) -> Result<AccountId, StoreError> {
    Ok(AccountId::new(row.try_get::<_, i16>("id")?.try_into()?))
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::account_store_tests, *};
    use crate::postgres_test::create_pool;
    use core::time::Duration;
    use futures::future::join;
    use piccat_core::ClockTimer;
    use tokio::time::{sleep, timeout};

    const TEST_TIMEOUT: Duration = Duration::from_secs(30);

    account_store_tests!({
        let pool = create_pool().await;
        PostgresAccountStore::new(pool, Arc::new(ClockTimer::new()))
    });

    #[tokio::test]
    async fn reuse_mapping_created_by_concurrent_transaction() {
        let pool = create_pool().await;
        let store = PostgresAccountStore::new(pool.clone(), Arc::new(ClockTimer::new()));
        let mut client = pool.get().await.unwrap();
        let transaction = client.transaction().await.unwrap();

        transaction
            .execute(
                "insert into accounts (broker, external_account) \
                 values ('interactive_brokers', 'DU1111111')",
                &[],
            )
            .await
            .unwrap();

        let (id, _) = timeout(
            TEST_TIMEOUT,
            join(
                store.get(BrokerKind::InteractiveBrokers, "DU1111111"),
                async {
                    while !transaction
                        .query_one(
                            "select exists ( \
                             select from pg_locks \
                             where pg_backend_pid() = any(pg_blocking_pids(pid)) \
                         )",
                            &[],
                        )
                        .await
                        .unwrap()
                        .get::<_, bool>(0)
                    {
                        sleep(Duration::from_millis(10)).await;
                    }

                    transaction.commit().await.unwrap();
                },
            ),
        )
        .await
        .unwrap();

        assert_eq!(id.unwrap(), AccountId::new(1));
    }

    #[tokio::test]
    async fn reject_out_of_range_id() {
        let pool = create_pool().await;

        pool.get()
            .await
            .unwrap()
            .execute(
                "insert into accounts (id, broker, external_account) \
                 overriding system value values (-1, 'interactive_brokers', 'DU1111111')",
                &[],
            )
            .await
            .unwrap();

        assert!(
            PostgresAccountStore::new(pool, Arc::new(ClockTimer::new()))
                .get(BrokerKind::InteractiveBrokers, "DU1111111")
                .await
                .is_err()
        );
    }
}
