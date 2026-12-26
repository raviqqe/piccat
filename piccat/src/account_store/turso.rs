//! A Turso account store.

use super::AccountStore;
use crate::store::turso::connect;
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
        text_column(
            &connect(&self.database)?
                .prepare(
                    "insert into accounts (id, broker, external_account, created_at) \
                     values (?1, ?2, ?3, ?4) \
                     on conflict (broker, external_account) do update set external_account = excluded.external_account \
                     returning id",
                )
                .await?
                .query_row((
                    Uuid::new_v4().to_string(),
                    broker.to_string(),
                    external_account.to_owned(),
                    format_timestamp(self.timer.now().await),
                ))
                .await?,
            0,
        )?
        .parse()
        .map_err(|error| StoreError::new(format!("invalid account ID: {error}")))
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
}
