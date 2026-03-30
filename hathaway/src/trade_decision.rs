//! A trade decision.

use crate::TradeAction;
use serde::{Deserialize, Serialize};

/// A complete trade decision containing zero or more actions and analysis.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct TradeDecision {
    actions: Vec<TradeAction>,
    market_outlook: String,
    risk_assessment: String,
}

impl TradeDecision {
    /// Creates a trade decision.
    pub const fn new(
        actions: Vec<TradeAction>,
        market_outlook: String,
        risk_assessment: String,
    ) -> Self {
        Self {
            actions,
            market_outlook,
            risk_assessment,
        }
    }

    /// Returns the trade actions.
    pub fn actions(&self) -> &[TradeAction] {
        &self.actions
    }

    /// Returns the overall market outlook.
    pub fn market_outlook(&self) -> &str {
        &self.market_outlook
    }

    /// Returns the risk assessment.
    pub fn risk_assessment(&self) -> &str {
        &self.risk_assessment
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ContractId, OrderSide, OrderType, OrderValue};
    use rust_decimal::Decimal;

    #[test]
    fn create() {
        let decision = TradeDecision::new(
            vec![TradeAction::new(
                OrderValue::new(
                    ContractId::new(0),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(15000, 2),
                    },
                    Decimal::new(10, 0),
                ),
                "Strong earnings growth and expanding services revenue".into(),
                Decimal::new(85, 2),
            )],
            "Cautiously optimistic with resilient consumer spending".into(),
            "Moderate risk due to elevated valuations in technology sector".into(),
        );

        assert_eq!(decision.actions().len(), 1);
        assert_eq!(
            decision.actions()[0].order().contract_id(),
            ContractId::new(0)
        );
        assert_eq!(decision.actions()[0].confidence(), Decimal::new(85, 2));
    }

    #[test]
    fn create_hold_decision() {
        let decision = TradeDecision::new(
            vec![],
            "Markets are range-bound".into(),
            "Low risk, maintain current positions".into(),
        );

        assert!(decision.actions().is_empty());
    }
}
