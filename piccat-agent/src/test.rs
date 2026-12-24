use piccat_core::{Contract, ContractId, Currency, PriceIncrement, SecurityType};
use rust_decimal::Decimal;

pub fn create_contract(
    id: ContractId,
    symbol: &str,
    currency: Currency,
    exchange: &str,
) -> Contract {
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
