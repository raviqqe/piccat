//! Hathaway.

extern crate alloc;

use alloc::collections::BTreeSet;

/// Discover stocks to invest.
pub fn discover_stocks() -> BTreeSet<String> {
    ["AAPL".into(), "GOOG".into(), "MSFT".into()].into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discover_stocks_with_fixtures() {
        let stocks = discover_stocks();

        assert_eq!(stocks, ["AAPL".into(), "GOOG".into(), "MSFT".into()].into());
    }
}
