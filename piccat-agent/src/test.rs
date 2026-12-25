use alloc::collections::BTreeMap;
use piccat_core::{ContractId, Currency, Money, Portfolio, Position};
use rust_decimal::Decimal;

pub fn portfolio(
    cash: BTreeMap<Currency, Decimal>,
    positions: BTreeMap<ContractId, Position>,
) -> Portfolio {
    Portfolio::new(cash, positions, Money::new(Decimal::ZERO, Currency::Usd))
}
