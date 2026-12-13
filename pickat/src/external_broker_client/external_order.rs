//! An external order.

use pickat_core::BrokerKind;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// An external order.
#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ExternalOrder {
    id: String,
    broker: BrokerKind,
    metadata: Value,
}

impl ExternalOrder {
    /// Creates an external order.
    pub const fn new(id: String, broker: BrokerKind, metadata: Value) -> Self {
        Self {
            id,
            broker,
            metadata,
        }
    }

    /// Returns an ID.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Returns a broker.
    pub const fn broker(&self) -> BrokerKind {
        self.broker
    }

    /// Returns metadata.
    pub const fn metadata(&self) -> &Value {
        &self.metadata
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn read_id() {
        assert_eq!(
            ExternalOrder::new("ext-1".into(), BrokerKind::Stub, Value::Null).id(),
            "ext-1",
        );
    }

    #[test]
    fn read_broker() {
        assert_eq!(
            ExternalOrder::new("ext-1".into(), BrokerKind::Stub, Value::Null).broker(),
            BrokerKind::Stub,
        );
    }

    #[test]
    fn read_metadata() {
        assert_eq!(
            ExternalOrder::new("ext-1".into(), BrokerKind::Stub, json!({ "perm_id": 42 }))
                .metadata(),
            &json!({ "perm_id": 42 }),
        );
    }

    #[test]
    fn round_trip_json() {
        let order = ExternalOrder::new(
            "ext-1".into(),
            BrokerKind::InteractiveBrokers,
            json!({ "perm_id": 42 }),
        );

        assert_eq!(
            serde_json::from_str::<ExternalOrder>(&serde_json::to_string(&order).unwrap()).unwrap(),
            order,
        );
    }
}
