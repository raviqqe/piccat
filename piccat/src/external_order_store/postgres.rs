//! A PostgreSQL external order store.

use super::ExternalOrderStore;
use crate::{AccountId, external_broker_client::ExternalOrder};
use alloc::sync::Arc;
use async_trait::async_trait;
use deadpool_postgres::Pool;
use piccat_core::{Timer, store::StoreError};
use serde_json::Value;
use tracing::debug;
use uuid::Uuid;

/// An external order store by PostgreSQL.
pub struct PostgresExternalOrderStore {
    pool: Pool,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl PostgresExternalOrderStore {
    /// Creates a store.
    pub fn new(pool: Pool, timer: Arc<dyn Timer + Send + Sync>) -> Self {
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

        let client = self.pool.get().await?;

        // An existing external order is kept when it has the same broker and external ID.
        if client
            .execute(
                &client
                    .prepare_cached(
                        "insert into external_orders \
                             (order_id, broker, external_id, metadata, created_at) \
                         values ($1, $2::text::broker, $3, $4, $5) \
                         on conflict (order_id) do update set external_id = excluded.external_id \
                         where external_orders.broker = excluded.broker \
                           and external_orders.external_id = excluded.external_id",
                    )
                    .await?,
                &[
                    &order_id,
                    &external_order.broker().to_string(),
                    &external_order.id(),
                    external_order.metadata(),
                    &self.timer.now().await,
                ],
            )
            .await?
            == 0
        {
            return Err(StoreError::new(format!(
                "order {order_id} has another external order",
            )));
        }

        Ok(())
    }

    async fn get(&self, order_id: Uuid) -> Result<Option<ExternalOrder>, StoreError> {
        debug!(%order_id, "fetching external order");

        let client = self.pool.get().await?;

        client
            .query_opt(
                &client
                    .prepare_cached(
                        "select broker::text, external_id, metadata \
                         from external_orders where order_id = $1",
                    )
                    .await?,
                &[&order_id],
            )
            .await?
            .map(|row| {
                Ok(ExternalOrder::new(
                    row.try_get("external_id")?,
                    row.try_get::<_, String>("broker")?.parse()?,
                    row.try_get::<_, Value>("metadata")?,
                ))
            })
            .transpose()
    }

    async fn resolve_id(
        &self,
        external_id: &str,
        account: AccountId,
    ) -> Result<Option<Uuid>, StoreError> {
        debug!(external_id, %account, "looking up external order id");

        let client = self.pool.get().await?;

        client
            .query_opt(
                &client
                    .prepare_cached(
                        "select external_orders.order_id from external_orders \
                         join orders on orders.id = external_orders.order_id \
                         where external_orders.external_id = $1 and orders.account = $2 \
                         order by external_orders.created_at desc limit 1",
                    )
                    .await?,
                &[&external_id, &i16::try_from(account.value())?],
            )
            .await?
            .map(|row| Ok(row.try_get("order_id")?))
            .transpose()
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::external_order_store_tests, *};
    use crate::{
        PostgresContractStore, PostgresTradeStore, postgres_test::create_pool_with_accounts,
    };
    use piccat_core::ClockTimer;

    external_order_store_tests!({
        let pool = create_pool_with_accounts().await;
        let timer = Arc::new(ClockTimer::new());
        (
            PostgresContractStore::new(pool.clone()),
            PostgresTradeStore::new(pool.clone(), timer.clone()),
            PostgresExternalOrderStore::new(pool, timer),
        )
    });
}
