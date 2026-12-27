//! An account ID.

use core::{
    fmt::{self, Display, Formatter},
    num::ParseIntError,
    str::FromStr,
};

/// An account ID.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct AccountId(u16);

impl AccountId {
    /// Creates an account ID.
    pub const fn new(value: u16) -> Self {
        Self(value)
    }

    /// Returns a raw value.
    pub const fn value(self) -> u16 {
        self.0
    }
}

impl Display for AccountId {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl FromStr for AccountId {
    type Err = ParseIntError;

    fn from_str(string: &str) -> Result<Self, Self::Err> {
        Ok(Self(string.parse()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create() {
        assert_eq!(AccountId::new(42).value(), 42);
    }

    #[test]
    fn display() {
        assert_eq!(AccountId::new(42).to_string(), "42");
    }

    #[test]
    fn parse() {
        assert_eq!("42".parse(), Ok(AccountId::new(42)));
    }

    #[test]
    fn reject_invalid_id() {
        for string in ["", "foo", "-1", "00000000-0000-0000-0000-000000000001"] {
            assert!(string.parse::<AccountId>().is_err());
        }
    }

    #[test]
    fn reject_out_of_range_id() {
        assert!("65536".parse::<AccountId>().is_err());
    }

    #[test]
    fn compare() {
        assert_eq!(AccountId::new(1), AccountId::new(1));
        assert_ne!(AccountId::new(1), AccountId::new(2));
    }
}
