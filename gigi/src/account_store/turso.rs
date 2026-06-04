//! A Turso account store.

use super::AccountStore;
use alloc::sync::Arc;
use async_trait::async_trait;
use mafty::{
    Timer,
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
    async fn get(&self, external_account: &str) -> Result<Uuid, StoreError> {
        let connection = self.database.connect()?;

        connection
            .execute(
                "insert into accounts (id, external_account, created_at) \
                 values (?1, ?2, ?3) \
                 on conflict (external_account) do nothing",
                (
                    Uuid::new_v4().to_string(),
                    external_account.to_owned(),
                    format_timestamp(self.timer.now().await),
                ),
            )
            .await?;

        let mut rows = connection
            .query(
                "select id from accounts where external_account = ?1",
                [external_account.to_owned()],
            )
            .await?;

        rows.next()
            .await?
            .ok_or_else(|| StoreError::new("account missing after insertion"))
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
    use mafty::ClockTimer;

    account_store_tests!({
        let database = create_test_database().await;
        TursoAccountStore::new(database, Arc::new(ClockTimer::new()))
    });
}
