//! A PostgreSQL external order store.

use super::ExternalOrderStore;
use crate::external_broker_client::ExternalOrder;
use alloc::sync::Arc;
use async_trait::async_trait;
use mafty::{Timer, store::StoreError};
use serde_json::Value;
use sqlx::{PgPool, Row};
use tracing::debug;
use uuid::Uuid;

/// An external order store by PostgreSQL.
pub struct PostgresExternalOrderStore {
    pool: PgPool,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl PostgresExternalOrderStore {
    /// Creates a store.
    pub fn new(pool: PgPool, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { pool, timer }
    }
}

#[async_trait]
impl ExternalOrderStore for PostgresExternalOrderStore {
    async fn create(
        &self,
        order_id: Uuid,
        external_order: &ExternalOrder,
    ) -> Result<(), StoreError> {
        debug!(
            %order_id,
            broker = %external_order.broker(),
            external_id = external_order.id(),
            metadata = %external_order.metadata(),
            "creating external order",
        );

        sqlx::query(
            "insert into external_orders (order_id, broker, external_id, metadata, created_at)
             values ($1, $2::broker, $3, $4, $5)",
        )
        .bind(order_id)
        .bind(external_order.broker().to_string())
        .bind(external_order.id())
        .bind(external_order.metadata())
        .bind(self.timer.now().await)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn get(&self, order_id: Uuid) -> Result<Option<ExternalOrder>, StoreError> {
        debug!(%order_id, "fetching external order");

        sqlx::query(
            "select broker::text, external_id, metadata \
             from external_orders where order_id = $1",
        )
        .bind(order_id)
        .fetch_optional(&self.pool)
        .await?
        .map(|row| {
            Ok(ExternalOrder::new(
                row.try_get("external_id")?,
                row.try_get::<String, _>("broker")?.parse()?,
                row.try_get::<Value, _>("metadata")?,
            ))
        })
        .transpose()
    }

    async fn resolve_id(
        &self,
        external_id: &str,
        account: Uuid,
    ) -> Result<Option<Uuid>, StoreError> {
        debug!(external_id, %account, "looking up external order id");

        sqlx::query(
            "select external_orders.order_id from external_orders \
             join orders on orders.id = external_orders.order_id \
             where external_orders.external_id = $1 and orders.account = $2 \
             order by external_orders.created_at desc limit 1",
        )
        .bind(external_id)
        .bind(account)
        .fetch_optional(&self.pool)
        .await?
        .map(|row| Ok(row.try_get("order_id")?))
        .transpose()
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::external_order_store_tests, *};
    use crate::{PostgresContractStore, PostgresTradeStore, postgres_test::create_pool};
    use mafty::ClockTimer;

    external_order_store_tests!({
        let pool = create_pool().await;
        let timer = Arc::new(ClockTimer::new());
        (
            PostgresContractStore::new(pool.clone()),
            PostgresTradeStore::new(pool.clone(), timer.clone()),
            PostgresExternalOrderStore::new(pool, timer),
        )
    });
}
