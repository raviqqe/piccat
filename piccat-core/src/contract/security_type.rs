//! A security type.

use serde::{Deserialize, Serialize};

/// A security type.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SecurityType {
    /// An exchange-traded fund.
    Etf,
    /// A stock.
    Stock,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialize() {
        assert_eq!(
            serde_json::to_string(&SecurityType::Etf).unwrap(),
            "\"etf\"",
        );
    }

    #[test]
    fn deserialize() {
        assert_eq!(
            serde_json::from_str::<SecurityType>("\"stock\"").unwrap(),
            SecurityType::Stock,
        );
    }
}
