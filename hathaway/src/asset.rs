//! A tradeable asset.

use serde::{Deserialize, Serialize};

/// A tradeable asset identified by its ticker symbol.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct Asset {
    symbol: String,
}

impl Asset {
    /// Creates an asset.
    pub const fn new(symbol: String) -> Self {
        Self { symbol }
    }

    /// Returns the ticker symbol.
    pub fn symbol(&self) -> &str {
        &self.symbol
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create() {
        let asset = Asset::new("AAPL".into());

        assert_eq!(asset.symbol(), "AAPL");
    }

    #[test]
    fn round_trip_json() {
        let asset = Asset::new("MSFT".into());
        let json = serde_json::to_string(&asset).unwrap();
        let deserialized: Asset = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, asset);
    }
}
