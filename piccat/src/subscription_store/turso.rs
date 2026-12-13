//! A Turso subscription store.

use super::SubscriptionStore;
use crate::subscription::{Subscription, SubscriptionKind};
use async_trait::async_trait;
use piccat_core::{
    ContractId,
    store::{
        StoreError,
        turso::{format_timestamp, integer_column, parse_timestamp, text_column},
    },
};
use turso::Database;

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
        self.database
            .connect()?
            .execute(
                "insert into subscriptions (contract_id, kind, subscribed_at) \
                 values (?1, ?2, ?3) \
                 on conflict (contract_id, kind) \
                 do update set subscribed_at = excluded.subscribed_at",
                (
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
    ) -> Result<(), StoreError> {
        self.database
            .connect()?
            .execute(
                "delete from subscriptions where contract_id = ?1 and kind = ?2",
                (i64::from(contract_id.value()), kind.to_string()),
            )
            .await?;

        Ok(())
    }

    async fn get(
        &self,
        contract_id: ContractId,
        kind: SubscriptionKind,
    ) -> Result<Option<Subscription>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select contract_id, kind, subscribed_at from subscriptions \
                 where contract_id = ?1 and kind = ?2",
                (i64::from(contract_id.value()), kind.to_string()),
            )
            .await?;

        Ok(if let Some(row) = rows.next().await? {
            Some(Subscription::new(
                ContractId::new(integer_column(&row, 0)? as u32),
                text_column(&row, 1)?.parse()?,
                parse_timestamp(&text_column(&row, 2)?)?,
            ))
        } else {
            None
        })
    }

    async fn list(&self, kind: SubscriptionKind) -> Result<Vec<Subscription>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select contract_id, kind, subscribed_at from subscriptions \
                 where kind = ?1 \
                 order by subscribed_at desc, contract_id desc",
                (kind.to_string(),),
            )
            .await?;

        let mut subscriptions = vec![];

        while let Some(row) = rows.next().await? {
            subscriptions.push(Subscription::new(
                ContractId::new(integer_column(&row, 0)? as u32),
                text_column(&row, 1)?.parse()?,
                parse_timestamp(&text_column(&row, 2)?)?,
            ));
        }

        Ok(subscriptions)
    }

    async fn count(&self, kind: SubscriptionKind) -> Result<u64, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select count(*) from subscriptions where kind = ?1",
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
