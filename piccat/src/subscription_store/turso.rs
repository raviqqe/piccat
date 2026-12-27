//! A Turso subscription store.

use super::SubscriptionStore;
use crate::{
    ClientId, ClientIdError,
    subscription::{Subscription, SubscriptionKind},
};
use async_trait::async_trait;
use piccat_core::{
    ContractId,
    store::{
        StoreError,
        turso::{connect, format_timestamp, integer_column, parse_timestamp, text_column},
    },
};
use turso::{Database, params_from_iter};

/// A subscription store by Turso.
pub struct TursoSubscriptionStore {
    database: Database,
}

impl TursoSubscriptionStore {
    /// Creates a store.
    pub const fn new(database: Database) -> Self {
        Self { database }
    }
}

#[async_trait]
impl SubscriptionStore for TursoSubscriptionStore {
    async fn create(&self, subscription: &Subscription) -> Result<(), StoreError> {
        connect(&self.database)?
            .execute(
                "insert into subscriptions (client, contract_id, kind, subscribed_at) \
                 values (?1, ?2, ?3, ?4) \
                 on conflict (client, contract_id, kind) \
                 do update set subscribed_at = excluded.subscribed_at",
                (
                    subscription.client().to_string(),
                    i64::from(subscription.contract_id().value()),
                    subscription.kind().to_string(),
                    format_timestamp(subscription.subscribed_at()),
                ),
            )
            .await?;

        Ok(())
    }

    async fn delete(
        &self,
        contract_id: ContractId,
        kind: SubscriptionKind,
        client: ClientId,
    ) -> Result<(), StoreError> {
        connect(&self.database)?
            .execute(
                "delete from subscriptions \
                 where contract_id = ?1 and kind = ?2 and client = ?3",
                (
                    i64::from(contract_id.value()),
                    kind.to_string(),
                    client.to_string(),
                ),
            )
            .await?;

        Ok(())
    }

    async fn retain_clients(&self, clients: &[ClientId]) -> Result<(), StoreError> {
        let placeholders = (1..=clients.len())
            .map(|index| format!("?{index}"))
            .collect::<Vec<_>>()
            .join(", ");

        connect(&self.database)?
            .execute(
                &format!("delete from subscriptions where client not in ({placeholders})"),
                params_from_iter(clients.iter().map(ToString::to_string).collect::<Vec<_>>()),
            )
            .await?;

        Ok(())
    }

    async fn list(&self, kind: SubscriptionKind) -> Result<Vec<Subscription>, StoreError> {
        let mut rows = connect(&self.database)?
            .query(
                "select client, contract_id, kind, subscribed_at from subscriptions \
                 where kind = ?1 \
                 order by subscribed_at desc, contract_id desc",
                (kind.to_string(),),
            )
            .await?;

        let mut subscriptions = vec![];

        while let Some(row) = rows.next().await? {
            subscriptions.push(Subscription::new(
                text_column(&row, 0)?
                    .parse()
                    .map_err(|error: ClientIdError| StoreError::new(error))?,
                ContractId::new(integer_column(&row, 1)? as u32),
                text_column(&row, 2)?.parse()?,
                parse_timestamp(&text_column(&row, 3)?)?,
            ));
        }

        Ok(subscriptions)
    }

    async fn count(&self, kind: SubscriptionKind) -> Result<u64, StoreError> {
        let mut rows = connect(&self.database)?
            .query(
                "select count(distinct contract_id) from subscriptions where kind = ?1",
                (kind.to_string(),),
            )
            .await?;

        let row = rows
            .next()
            .await?
            .ok_or_else(|| StoreError::new("count query returned no rows"))?;

        Ok(integer_column(&row, 0)? as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::{super::test::subscription_store_tests, *};
    use crate::{TursoContractStore, store::turso::create_test_database};

    subscription_store_tests!({
        let database = create_test_database().await;
        (
            TursoContractStore::new(database.clone()),
            TursoSubscriptionStore::new(database),
        )
    });
}
