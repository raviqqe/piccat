//! A PostgreSQL subscription store.

use super::SubscriptionStore;
use crate::subscription::{Subscription, SubscriptionKind};
use async_trait::async_trait;
use mafty::{ContractId, store::StoreError};
use sqlx::{PgPool, Row};

/// A subscription store by PostgreSQL.
pub struct PostgresSubscriptionStore {
    pool: PgPool,
}

impl PostgresSubscriptionStore {
    /// Creates a store.
    pub const fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl SubscriptionStore for PostgresSubscriptionStore {
    async fn create(&self, subscription: &Subscription) -> Result<(), StoreError> {
        sqlx::query(
            "insert into subscriptions (contract_id, kind, subscribed_at) \
             values ($1, $2::subscription_kind, $3) \
             on conflict (contract_id, kind) \
             do update set subscribed_at = excluded.subscribed_at",
        )
        .bind(subscription.contract_id().value() as i32)
        .bind(subscription.kind().to_string())
        .bind(subscription.subscribed_at())
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn delete(
        &self,
        contract_id: ContractId,
        kind: SubscriptionKind,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "delete from subscriptions where contract_id = $1 and kind = $2::subscription_kind",
        )
        .bind(contract_id.value() as i32)
        .bind(kind.to_string())
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn get(
        &self,
        contract_id: ContractId,
        kind: SubscriptionKind,
    ) -> Result<Option<Subscription>, StoreError> {
        sqlx::query(
            "select contract_id, kind::text, subscribed_at from subscriptions \
             where contract_id = $1 and kind = $2::subscription_kind",
        )
        .bind(contract_id.value() as i32)
        .bind(kind.to_string())
        .fetch_optional(&self.pool)
        .await?
        .map(|row| {
            Ok(Subscription::new(
                ContractId::new(row.try_get::<i32, _>("contract_id")? as u32),
                row.try_get::<String, _>("kind")?.parse()?,
                row.try_get("subscribed_at")?,
            ))
        })
        .transpose()
    }

    async fn list(&self, kind: SubscriptionKind) -> Result<Vec<Subscription>, StoreError> {
        sqlx::query(
            "select contract_id, kind::text, subscribed_at from subscriptions \
             where kind = $1::subscription_kind \
             order by subscribed_at desc, contract_id desc",
        )
        .bind(kind.to_string())
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(|row| {
            Ok(Subscription::new(
                ContractId::new(row.try_get::<i32, _>("contract_id")? as u32),
                row.try_get::<String, _>("kind")?.parse()?,
                row.try_get("subscribed_at")?,
            ))
        })
        .collect()
    }

    async fn count(&self, kind: SubscriptionKind) -> Result<u64, StoreError> {
        Ok(
            sqlx::query("select count(*) from subscriptions where kind = $1::subscription_kind")
                .bind(kind.to_string())
                .fetch_one(&self.pool)
                .await?
                .try_get::<i64, _>(0)? as u64,
        )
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
