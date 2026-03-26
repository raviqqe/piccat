//! A size tick store.

#[cfg(test)]
mod fake;
mod postgres;

#[cfg(test)]
pub use self::fake::FakeSizeTickStore;
pub use self::postgres::PostgresSizeTickStore;
use crate::{BrokerError, Tick};
use async_trait::async_trait;
use std::collections::HashMap;

/// A store for size ticks.
#[async_trait]
pub trait SizeTickStore {
    /// Persists a size tick.
    async fn create(&self, symbol: &str, tick: &Tick) -> Result<(), BrokerError>;

    /// Returns latest size tick of each type for given symbols.
    async fn latest(&self, symbols: &[String]) -> Result<HashMap<String, Vec<Tick>>, BrokerError>;
}
