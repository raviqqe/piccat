use crate::external_broker_client::ExternalBrokerClientError;
use ibapi::subscriptions::Gap;

pub fn convert_gap(gap: Gap, context: &str) -> ExternalBrokerClientError {
    ExternalBrokerClientError::new(format!("{context} gap: {gap}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn convert_lag() {
        assert_eq!(
            convert_gap(Gap::Lagged { skipped: 3 }, "market data").to_string(),
            format!("market data gap: {}", Gap::Lagged { skipped: 3 }),
        );
    }
}
