//! A PostgreSQL subscription store.

use super::SubscriptionStore;
use crate::{
    ClientId, ClientIdError,
    subscription::{Subscription, SubscriptionKind},
};
use async_trait::async_trait;
use deadpool_postgres::Pool;
use piccat_core::{ContractId, store::StoreError};

/// A subscription store by PostgreSQL.
pub struct PostgresSubscriptionStore {
    pool: Pool,
}

impl PostgresSubscriptionStore {
    /// Creates a store.
    pub const fn new(pool: Pool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl SubscriptionStore for PostgresSubscriptionStore {
    async fn create(&self, subscription: &Subscription) -> Result<(), StoreError> {
        let client = self.pool.get().await?;

        client
            .execute(
                &client
                    .prepare_cached(
                        "insert into subscriptions (client, contract_id, kind, subscribed_at) \
                         values ($1, $2, $3::text::subscription_kind, $4) \
                         on conflict (client, contract_id, kind) \
                         do update set subscribed_at = excluded.subscribed_at",
                    )
                    .await?,
                &[
                    &subscription.client().to_string(),
                    &(subscription.contract_id().value() as i32),
                    &subscription.kind().to_string(),
                    &subscription.subscribed_at(),
                ],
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
        let connection = self.pool.get().await?;

        connection
            .execute(
                &connection
                    .prepare_cached(
                        "delete from subscriptions \
                         where contract_id = $1 and kind = $2::text::subscription_kind \
                         and client = $3",
                    )
                    .await?,
                &[
                    &(contract_id.value() as i32),
                    &kind.to_string(),
                    &client.to_string(),
                ],
            )
            .await?;

        Ok(())
    }

    async fn retain_clients(&self, clients: &[ClientId]) -> Result<(), StoreError> {
        let client = self.pool.get().await?;

        client
            .execute(
                &client
                    .prepare_cached("delete from subscriptions where client <> all($1)")
                    .await?,
                &[&clients.iter().map(ToString::to_string).collect::<Vec<_>>()],
            )
            .await?;

        Ok(())
    }

    async fn list(&self, kind: SubscriptionKind) -> Result<Vec<Subscription>, StoreError> {
        let client = self.pool.get().await?;

        client
            .query(
                &client
                    .prepare_cached(
                        "select client, contract_id, kind::text, subscribed_at from subscriptions \
                         where kind = $1::text::subscription_kind \
                         order by subscribed_at desc, contract_id desc",
                    )
                    .await?,
                &[&kind.to_string()],
            )
            .await?
            .iter()
            .map(|row| {
                Ok(Subscription::new(
                    row.try_get::<_, String>("client")?
                        .parse()
                        .map_err(|error: ClientIdError| StoreError::new(error))?,
                    ContractId::new(row.try_get::<_, i32>("contract_id")? as u32),
                    row.try_get::<_, String>("kind")?.parse()?,
                    row.try_get("subscribed_at")?,
                ))
            })
            .collect()
    }

    async fn count(&self, kind: SubscriptionKind) -> Result<u64, StoreError> {
        let client = self.pool.get().await?;

        Ok(client
            .query_one(
                &client
                    .prepare_cached(
                        "select count(distinct contract_id) from subscriptions \
                         where kind = $1::text::subscription_kind",
                    )
                    .await?,
                &[&kind.to_string()],
            )
            .await?
            .try_get::<_, i64>(0)? as u64)
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::subscription_store_tests, *};
    use crate::{PostgresContractStore, postgres_test::create_pool};

    subscription_store_tests!({
        let pool = create_pool().await;
        (
            PostgresContractStore::new(pool.clone()),
            PostgresSubscriptionStore::new(pool),
        )
    });
}
