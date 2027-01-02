//! A Turso external order store.

use super::ExternalOrderStore;
use crate::{AccountId, external_broker_client::ExternalOrder};
use alloc::sync::Arc;
use async_trait::async_trait;
use piccat_core::{
    BrokerKind, Timer,
    store::{
        StoreError,
        turso::{connect, format_timestamp, text_column},
    },
};
use turso::Database;
use uuid::Uuid;

/// An external order store by Turso.
pub struct TursoExternalOrderStore {
    database: Database,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl TursoExternalOrderStore {
    /// Creates a store.
    pub fn new(database: Database, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { database, timer }
    }
}

#[async_trait]
impl ExternalOrderStore for TursoExternalOrderStore {
    async fn create(
        &self,
        order_id: Uuid,
        external_order: &ExternalOrder,
    ) -> Result<(), StoreError> {
        // An existing external order is kept when it has the same broker and external ID.
        if connect(&self.database)?
            .execute(
                "insert into external_orders \
                     (order_id, broker, external_id, metadata, created_at) \
                 values (?1, ?2, ?3, ?4, ?5) \
                 on conflict (order_id) do update set external_id = excluded.external_id \
                 where external_orders.broker = excluded.broker \
                   and external_orders.external_id = excluded.external_id",
                (
                    order_id.to_string(),
                    external_order.broker().to_string(),
                    external_order.id().to_owned(),
                    serde_json::to_string(external_order.metadata())?,
                    format_timestamp(self.timer.now().await),
                ),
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
        let connection = connect(&self.database)?;
        let mut rows = connection
            .query(
                "select broker, external_id, metadata \
                 from external_orders where order_id = ?1",
                [order_id.to_string()],
            )
            .await?;

        Ok(if let Some(row) = rows.next().await? {
            Some(ExternalOrder::new(
                text_column(&row, 1)?,
                text_column(&row, 0)?.parse::<BrokerKind>()?,
                serde_json::from_str(&text_column(&row, 2)?)?,
            ))
        } else {
            None
        })
    }

    async fn resolve_id(
        &self,
        external_id: &str,
        account: AccountId,
    ) -> Result<Option<Uuid>, StoreError> {
        let connection = connect(&self.database)?;
        let mut rows = connection
            .query(
                "select external_orders.order_id from external_orders \
                 join orders on orders.id = external_orders.order_id \
                 where external_orders.external_id = ?1 and orders.account = ?2 \
                 order by external_orders.created_at desc limit 1",
                (external_id.to_owned(), i64::from(account.value())),
            )
            .await?;

        rows.next()
            .await?
            .map(|row| {
                text_column(&row, 0)?
                    .parse::<Uuid>()
                    .map_err(|error| StoreError::new(format!("invalid order id: {error}")))
            })
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::{super::test::external_order_store_tests, *};
    use crate::{TursoContractStore, TursoTradeStore, store::turso::create_test_database};
    use piccat_core::ClockTimer;

    external_order_store_tests!({
        let database = create_test_database().await;
        let timer = Arc::new(ClockTimer::new());
        (
            TursoContractStore::new(database.clone()),
            TursoTradeStore::new(database.clone(), timer.clone()),
            TursoExternalOrderStore::new(database, timer),
        )
    });

    // The broker type of PostgreSQL has no other broker yet.
    #[tokio::test]
    async fn reject_external_order_of_other_broker() {
        let database = create_test_database().await;
        let timer = Arc::new(ClockTimer::new());
        let store = TursoExternalOrderStore::new(database.clone(), timer.clone());
        let order_id = create_order(
            &TursoTradeStore::new(database.clone(), timer),
            create_contract(&TursoContractStore::new(database)).await,
        )
        .await;
        let external_order =
            ExternalOrder::new("ext-1".into(), BrokerKind::InteractiveBrokers, json!({}));

        store.create(order_id, &external_order).await.unwrap();

        assert_eq!(
            store
                .create(
                    order_id,
                    &ExternalOrder::new("ext-1".into(), BrokerKind::Stub, json!({})),
                )
                .await
                .unwrap_err()
                .to_string(),
            format!("order {order_id} has another external order"),
        );
        assert_eq!(store.get(order_id).await.unwrap(), Some(external_order));
    }
}
