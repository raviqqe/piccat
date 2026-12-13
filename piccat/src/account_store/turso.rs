//! A Turso account store.

use super::AccountStore;
use alloc::sync::Arc;
use async_trait::async_trait;
use piccat_core::{
    BrokerKind, Timer,
    store::{
        StoreError,
        turso::{format_timestamp, text_column},
    },
};
use turso::Database;
use uuid::Uuid;

/// An account store by Turso.
pub struct TursoAccountStore {
    database: Database,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl TursoAccountStore {
    /// Creates a store.
    pub fn new(database: Database, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { database, timer }
    }
}

#[async_trait]
impl AccountStore for TursoAccountStore {
    async fn get(&self, broker: BrokerKind, external_account: &str) -> Result<Uuid, StoreError> {
        let connection = self.database.connect()?;

        // Turso cannot drop the existing uniqueness on external accounts, so an
        // external account belongs to a single broker. Inserting deduplicates on the
        // external account, while querying by both rejects the same external account
        // under a different broker, which PostgreSQL instead resolves to a distinct
        // per-broker account.
        connection
            .execute(
                "insert into accounts (id, broker, external_account, created_at) \
                 values (?1, ?2, ?3, ?4) \
                 on conflict (external_account) do nothing",
                (
                    Uuid::new_v4().to_string(),
                    broker.to_string(),
                    external_account.to_owned(),
                    format_timestamp(self.timer.now().await),
                ),
            )
            .await?;

        let mut rows = connection
            .query(
                "select id from accounts where broker = ?1 and external_account = ?2",
                (broker.to_string(), external_account.to_owned()),
            )
            .await?;

        rows.next()
            .await?
            .ok_or_else(|| {
                StoreError::new(format!(
                    "external account {external_account} is already registered for another broker"
                ))
            })
            .and_then(|row| {
                text_column(&row, 0)?
                    .parse()
                    .map_err(|error| StoreError::new(format!("invalid account ID: {error}")))
            })
    }
}

#[cfg(test)]
mod tests {
    use super::{super::test::account_store_tests, *};
    use crate::store::turso::create_test_database;
    use piccat_core::ClockTimer;

    account_store_tests!({
        let database = create_test_database().await;
        TursoAccountStore::new(database, Arc::new(ClockTimer::new()))
    });

    #[tokio::test]
    async fn reject_external_account_reuse_across_brokers() {
        let store =
            TursoAccountStore::new(create_test_database().await, Arc::new(ClockTimer::new()));
        let account = store
            .get(piccat_core::BrokerKind::InteractiveBrokers, "DU1111111")
            .await
            .unwrap();

        assert!(
            store
                .get(piccat_core::BrokerKind::Stub, "DU1111111")
                .await
                .is_err()
        );
        assert_eq!(
            store
                .get(piccat_core::BrokerKind::InteractiveBrokers, "DU1111111")
                .await
                .unwrap(),
            account,
        );
    }
}
