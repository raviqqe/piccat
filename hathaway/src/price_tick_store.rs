//! A price tick store.

#[cfg(test)]
mod fake;
mod postgres;

#[cfg(test)]
pub use self::fake::FakePriceTickStore;
pub use self::postgres::PostgresPriceTickStore;
use crate::{BrokerError, Tick};
use async_trait::async_trait;
use std::collections::HashMap;

/// A store for price ticks.
#[async_trait]
pub trait PriceTickStore {
    /// Persists a price tick.
    async fn create(&self, symbol: &str, tick: &Tick) -> Result<(), BrokerError>;

    /// Returns latest price tick of each type for given symbols.
    async fn latest(&self, symbols: &[String]) -> Result<HashMap<String, Vec<Tick>>, BrokerError>;
}
