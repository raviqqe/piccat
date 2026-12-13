//! A PostgreSQL account store.

use super::AccountStore;
use alloc::sync::Arc;
use async_trait::async_trait;
use deadpool_postgres::Pool;
use pickat_core::{BrokerKind, Timer, store::StoreError};
use uuid::Uuid;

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
    async fn get(&self, broker: BrokerKind, external_account: &str) -> Result<Uuid, StoreError> {
        let client = self.pool.get().await?;

        Ok(client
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
            .await?
            .try_get("id")?)
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::account_store_tests, *};
    use crate::postgres_test::create_pool;
    use pickat_core::ClockTimer;

    account_store_tests!({
        let pool = create_pool().await;
        PostgresAccountStore::new(pool, Arc::new(ClockTimer::new()))
    });
}
