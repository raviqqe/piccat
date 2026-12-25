//! Telemetry.

use opentelemetry::KeyValue;
use piccat_core::{ContractValue, Order};
use uuid::Uuid;

pub fn order_attributes(contract: &ContractValue, order: &Order, account: Uuid) -> [KeyValue; 4] {
    [
        KeyValue::new("symbol", contract.symbol().to_owned()),
        KeyValue::new("exchange", contract.exchange().to_owned()),
        KeyValue::new("side", order.side().to_string()),
        KeyValue::new("account", account.to_string()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;
    use piccat_core::{ContractId, Currency, OrderSide, OrderType, SecurityType, TimeInForce};
    use rust_decimal::Decimal;

    #[test]
    fn describe_order() {
        let contract = ContractValue::new(
            "AAPL".into(),
            Currency::Usd,
            "SMART".into(),
            SecurityType::Stock,
        );
        let account = Uuid::from_u128(7);
        let order = Order::new(
            Uuid::nil(),
            ContractId::new(1),
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(1, 0),
            TimeInForce::Day,
            Timestamp::now(),
        );

        assert_eq!(
            order_attributes(&contract, &order, account),
            [
                KeyValue::new("symbol", "AAPL"),
                KeyValue::new("exchange", "SMART"),
                KeyValue::new("side", "buy"),
                KeyValue::new("account", account.to_string()),
            ],
        );
    }
}
