//! A contract ID.

use core::fmt::{self, Display, Formatter};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A contract ID.
#[derive(
    Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, Ord, PartialEq, PartialOrd, Serialize,
)]
pub struct ContractId(u32);

impl ContractId {
    /// Creates a contract ID.
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    /// Returns a raw value.
    pub const fn value(self) -> u32 {
        self.0
    }
}

impl Display for ContractId {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create() {
        assert_eq!(ContractId::new(42).value(), 42);
    }

    #[test]
    fn display() {
        assert_eq!(ContractId::new(42).to_string(), "42");
    }

    #[test]
    fn round_trip_json() {
        let id = ContractId::new(123);
        let json = serde_json::to_string(&id).unwrap();
        let deserialized: ContractId = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized, id);
    }

    #[test]
    fn compare() {
        assert_eq!(ContractId::new(1), ContractId::new(1));
        assert_ne!(ContractId::new(1), ContractId::new(2));
    }

    #[test]
    fn use_as_hash_key() {
        let mut map = std::collections::HashMap::new();
        map.insert(ContractId::new(1), "one");

        assert_eq!(map[&ContractId::new(1)], "one");
    }
}
