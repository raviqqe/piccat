use alloc::collections::BTreeMap;
use piccat_core::{
    Contract, ContractId, Currency, Money, Portfolio, Position, PriceIncrement, SecurityType,
};
use rust_decimal::Decimal;

pub fn contract(id: ContractId, symbol: &str, currency: Currency, exchange: &str) -> Contract {
    Contract::new(
        id,
        symbol.into(),
        currency,
        exchange.into(),
        SecurityType::Stock,
        vec![PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 2))],
        None,
    )
}

pub fn portfolio(
    cash: BTreeMap<Currency, Decimal>,
    positions: BTreeMap<ContractId, Position>,
) -> Portfolio {
    Portfolio::new(cash, positions, Money::new(Decimal::ZERO, Currency::Usd))
}
