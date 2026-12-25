use core::time::Duration;
use jiff::Timestamp;
use piccat_core::{Bar, Contract, ContractId, Currency, PriceIncrement, SecurityType};
use rust_decimal::Decimal;

pub fn contract(id: ContractId, symbol: &str, currency: Currency, exchange: &str) -> Contract {
    contract_with_security_type(id, symbol, currency, exchange, SecurityType::Stock)
}

pub fn contract_with_security_type(
    id: ContractId,
    symbol: &str,
    currency: Currency,
    exchange: &str,
    security_type: SecurityType,
) -> Contract {
    Contract::new(
        id,
        symbol.into(),
        currency,
        exchange.into(),
        security_type,
        vec![PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 2))],
        None,
    )
}

pub fn bar(minute: u64, close: Decimal) -> Bar {
    create_bar(minute, close, 100, 10)
}

pub fn carry_forward_bar(minute: u64, close: Decimal) -> Bar {
    create_bar(minute, close, 0, 0)
}

fn create_bar(minute: u64, close: Decimal, volume: u64, trade_count: u32) -> Bar {
    Bar::new(
        Duration::from_mins(1),
        "2026-10-15T14:00:00Z".parse::<Timestamp>().unwrap() + Duration::from_mins(minute),
        close,
        close,
        close,
        close,
        volume,
        trade_count,
        close,
    )
}
