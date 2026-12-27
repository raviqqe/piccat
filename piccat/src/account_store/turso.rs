//! A Turso account store.

use super::AccountStore;
use alloc::sync::Arc;
use async_trait::async_trait;
use piccat_core::{
    AccountId, BrokerKind, Timer,
    store::{
        StoreError,
        turso::{connect, format_timestamp, integer_column},
    },
};
use turso::{Connection, Database};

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
    async fn get(
        &self,
        broker: BrokerKind,
        external_account: &str,
    ) -> Result<AccountId, StoreError> {
        let connection = connect(&self.database)?;

        if let Some(id) = find(&connection, broker, external_account).await? {
            return Ok(id);
        }

        connection
            .execute(
                "insert into accounts (broker, external_account, created_at) \
                 values (?1, ?2, ?3) \
                 on conflict (broker, external_account) do nothing",
                (
                    broker.to_string(),
                    external_account.to_owned(),
                    format_timestamp(self.timer.now().await),
                ),
            )
            .await?;

        find(&connection, broker, external_account)
            .await?
            .ok_or_else(|| StoreError::new("account not found"))
    }
}

async fn find(
    connection: &Connection,
    broker: BrokerKind,
    external_account: &str,
) -> Result<Option<AccountId>, StoreError> {
    connection
        .query(
            "select id from accounts where broker = ?1 and external_account = ?2",
            (broker.to_string(), external_account.to_owned()),
        )
        .await?
        .next()
        .await?
        .map(|row| Ok(AccountId::new(integer_column(&row, 0)?.try_into()?)))
        .transpose()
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
    async fn reject_out_of_range_id() {
        let database = create_test_database().await;

        connect(&database)
            .unwrap()
            .execute(
                "insert into accounts (id, broker, external_account, created_at) \
                 values (65536, 'interactive_brokers', 'DU1111111', '2025-01-15 16:00:00')",
                (),
            )
            .await
            .unwrap();

        assert!(
            TursoAccountStore::new(database, Arc::new(ClockTimer::new()))
                .get(BrokerKind::InteractiveBrokers, "DU1111111")
                .await
                .is_err()
        );
    }
}
