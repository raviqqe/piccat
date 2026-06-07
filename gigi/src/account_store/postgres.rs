//! A PostgreSQL account store.

use super::AccountStore;
use alloc::sync::Arc;
use async_trait::async_trait;
use mafty::{BrokerKind, Timer, store::StoreError};
use sqlx::{PgPool, Row};
use uuid::Uuid;

/// An account store by PostgreSQL.
pub struct PostgresAccountStore {
    pool: PgPool,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl PostgresAccountStore {
    /// Creates a store.
    pub fn new(pool: PgPool, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { pool, timer }
    }
}

#[async_trait]
impl AccountStore for PostgresAccountStore {
    async fn get(&self, broker: BrokerKind, external_account: &str) -> Result<Uuid, StoreError> {
        Ok(sqlx::query(
            "insert into accounts (broker, external_account, created_at) \
             values ($1::broker, $2, $3) \
             on conflict (broker, external_account) do update set external_account = excluded.external_account \
             returning id",
        )
        .bind(broker.to_string())
        .bind(external_account)
        .bind(self.timer.now().await)
        .fetch_one(&self.pool)
        .await?
        .try_get("id")?)
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::account_store_tests, *};
    use crate::postgres_test::create_pool;
    use mafty::ClockTimer;

    account_store_tests!({
        let pool = create_pool().await;
        PostgresAccountStore::new(pool, Arc::new(ClockTimer::new()))
    });
}
