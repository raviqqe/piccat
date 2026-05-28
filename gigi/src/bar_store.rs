//! A bar store.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(test)]
mod test;
mod turso;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresBarStore;
pub use self::turso::TursoBarStore;
use crate::{bar::Bar, bar_interval::BarInterval};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mafty::{ContractId, store::StoreError};

/// A bar store.
#[async_trait]
pub trait BarStore {
    /// Creates a bar.
    async fn create(&self, contract_id: ContractId, bar: &Bar) -> Result<(), StoreError>;

    /// Returns the latest bar.
    async fn latest(
        &self,
        contract_id: ContractId,
        interval: BarInterval,
        since: Option<DateTime<Utc>>,
    ) -> Result<Option<Bar>, StoreError>;

    /// Returns a bar history.
    async fn history(
        &self,
        contract_id: ContractId,
        interval: BarInterval,
        since: DateTime<Utc>,
    ) -> Result<Vec<Bar>, StoreError>;
}
