//! Telemetry.

use crate::AccountId;
use opentelemetry::KeyValue;
use piccat_core::{ContractValue, Order};

pub fn order_attributes(
    contract: &ContractValue,
    order: &Order,
    account: AccountId,
    client: &str,
) -> [KeyValue; 5] {
    [
        KeyValue::new("symbol", contract.symbol().to_owned()),
        KeyValue::new("exchange", contract.exchange().to_owned()),
        KeyValue::new("side", order.side().to_string()),
        KeyValue::new("account", account.to_string()),
        KeyValue::new("client", client.to_owned()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;
    use piccat_core::{ContractId, Currency, OrderSide, OrderType, TimeInForce};
    use rust_decimal::Decimal;
    use uuid::Uuid;

    #[test]
    fn describe_order() {
        let contract = ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into());
        let account = AccountId::new(7);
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
            order_attributes(&contract, &order, account, "foo"),
            [
                KeyValue::new("symbol", "AAPL"),
                KeyValue::new("exchange", "SMART"),
                KeyValue::new("side", "buy"),
                KeyValue::new("account", account.to_string()),
                KeyValue::new("client", "foo"),
            ],
        );
    }
}
