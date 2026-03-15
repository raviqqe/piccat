//! A trading agent.

mod config;

pub use self::config::AgentConfig;
use crate::{
    Error, Order, OrderSide, OrderType, Portfolio, TradeAction, ai_client::AiClient,
    broker::BrokerClient, trade_store::TradeStore,
};
use futures::future::join_all;
use log::{error, info, warn};
use rust_decimal::Decimal;
use std::collections::HashMap;
use tokio::{time::sleep, try_join};

/// A trading agent.
pub struct TradingAgent {
    ai_client: Box<dyn AiClient>,
    broker: Box<dyn BrokerClient>,
    store: Box<dyn TradeStore>,
    watch_symbols: Vec<String>,
    config: AgentConfig,
}

impl TradingAgent {
    /// Creates an agent.
    pub fn new(
        ai_client: Box<dyn AiClient>,
        broker: Box<dyn BrokerClient>,
        store: Box<dyn TradeStore>,
        watch_symbols: Vec<String>,
        config: AgentConfig,
    ) -> Self {
        Self {
            ai_client,
            broker,
            store,
            watch_symbols,
            config,
        }
    }

    /// Returns the broker client.
    pub fn broker(&self) -> &dyn BrokerClient {
        self.broker.as_ref()
    }

    /// Returns the trade store.
    pub fn store(&self) -> &dyn TradeStore {
        self.store.as_ref()
    }

    /// Runs a loop.
    pub async fn run(&self) -> Result<(), Error> {
        info!(
            "starting trading agent, watching {} symbols",
            self.watch_symbols.len()
        );

        loop {
            match self.run_cycle().await {
                Ok(()) => {
                    info!(
                        "cycle completed, sleeping for {}s",
                        self.config.cycle_interval().as_secs()
                    );

                    sleep(self.config.cycle_interval()).await;
                }
                Err(error) => {
                    // TODO Report an error.
                    error!("cycle failed: {error}");
                    info!("backing off for {}s", self.config.error_backoff().as_secs());

                    sleep(self.config.error_backoff()).await;
                }
            }
        }
    }

    /// Runs a cycle.
    pub async fn run_cycle(&self) -> Result<(), Error> {
        let (portfolio, market_data) = try_join!(
            self.broker.portfolio(),
            self.broker.market_data(&self.watch_symbols),
        )?;

        info!(
            "portfolio: cash={}, positions={}",
            portfolio.cash(),
            portfolio.positions().len(),
        );

        let decision = self.ai_client.analyze(&portfolio, &market_data).await?;
        self.store.create_decision(&decision).await?;

        info!(
            "AI decision: {} actions, outlook: {}",
            decision.actions().len(),
            &decision.market_outlook()[..decision.market_outlook().len().min(80)],
        );

        let market_data = market_data
            .iter()
            .map(|data| (data.symbol(), data.close()))
            .collect::<HashMap<_, _>>();
        let total_value = portfolio.cash()
            + portfolio
                .positions()
                .iter()
                .map(|position| {
                    if let Some(&price) = market_data.get(position.symbol()) {
                        position.market_value(price)
                    } else {
                        position.cost_basis()
                    }
                })
                .sum::<Decimal>();

        for (action, result) in decision.actions().iter().zip(
            join_all(
                decision
                    .actions()
                    .iter()
                    .map(|action| self.run_action(action, &portfolio, &market_data, total_value)),
            )
            .await,
        ) {
            if let Err(error) = result {
                // TODO Report an error.
                warn!("skipping order for {}: {error}", action.symbol());
            }
        }

        Ok(())
    }

    async fn run_action(
        &self,
        action: &TradeAction,
        portfolio: &Portfolio,
        market_data: &HashMap<&str, Decimal>,
        total_value: Decimal,
    ) -> Result<(), Error> {
        if action.side() == OrderSide::Buy {
            // TODO Fix calculation.
            let estimated_cost = action.quantity()
                * match action.r#type() {
                    OrderType::Limit { price } => price,
                    OrderType::Market => *market_data
                        .get(action.symbol())
                        .ok_or_else(|| Error::MissingMarketData(action.symbol().into()))?,
                };
            let maximum_position_size = total_value * self.config.maximum_position_ratio();

            if estimated_cost > maximum_position_size {
                return Err(Error::PositionSizeExceeded {
                    estimated: estimated_cost,
                    maximum: maximum_position_size,
                });
            }

            // TODO Validate the cash reserve ratio against the total value on every cycle
            // and return errors.
            let available =
                portfolio.cash() - total_value * self.config.minimum_cash_reserve_ratio();

            if estimated_cost > available {
                return Err(Error::InsufficientCashReserve {
                    required: estimated_cost,
                    available,
                });
            }
        }

        let order = Order::new(
            action.symbol().into(),
            action.side(),
            action.r#type(),
            action.quantity(),
        );

        let id = self.store.create_order(&order).await?;
        let result = self.broker.submit_order(&order).await;
        self.store.update_order_failed(id, result.is_err()).await?;
        result?;

        info!(
            "submitted {} {} {} shares of {}",
            action.side(),
            action.r#type(),
            action.quantity(),
            action.symbol(),
        );

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Fundamentals, MarketData, OrderType, Portfolio, Position, TradeAction, TradeDecision,
        ai_client::StubAiClient, broker::StubBrokerClient, trade_store::FakeTradeStore,
    };
    use chrono::DateTime;
    use core::any::Any;
    use rust_decimal::Decimal;
    use tokio::time::Duration;

    fn sample_portfolio() -> Portfolio {
        Portfolio::new(
            Decimal::new(100_000_00, 2),
            vec![Position::new(
                "AAPL".into(),
                Decimal::new(10, 0),
                Decimal::new(15000, 2),
            )],
        )
    }

    fn sample_market_data() -> Vec<MarketData> {
        vec![MarketData::new(
            "AAPL".into(),
            Decimal::new(14900, 2),
            Decimal::new(15200, 2),
            Decimal::new(14850, 2),
            Decimal::new(15100, 2),
            1_000_000,
            DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
                .unwrap()
                .into(),
            Some(Fundamentals::new().set_pe_ratio(Decimal::new(2850, 2))),
        )]
    }

    fn default_config() -> AgentConfig {
        AgentConfig::new(
            Decimal::new(5, 2),
            Decimal::new(5, 2),
            Duration::from_secs(60),
            Duration::from_secs(300),
        )
    }

    fn create_agent(decisions: Vec<Result<TradeDecision, crate::AiError>>) -> TradingAgent {
        create_agent_with_config(decisions, default_config())
    }

    fn create_agent_with_config(
        decisions: Vec<Result<TradeDecision, crate::AiError>>,
        config: AgentConfig,
    ) -> TradingAgent {
        TradingAgent::new(
            Box::new(StubAiClient::new(decisions)),
            Box::new(StubBrokerClient::new(
                sample_portfolio(),
                sample_market_data(),
            )),
            Box::new(FakeTradeStore::new()),
            vec!["AAPL".into()],
            config,
        )
    }

    fn broker(agent: &TradingAgent) -> &StubBrokerClient {
        (agent.broker() as &dyn Any)
            .downcast_ref()
            .expect("unexpected broker type")
    }

    fn store(agent: &TradingAgent) -> &FakeTradeStore {
        (agent.store() as &dyn Any)
            .downcast_ref()
            .expect("unexpected store type")
    }

    #[tokio::test]
    async fn execute_hold_decision() {
        let agent = create_agent(vec![Ok(TradeDecision::new(
            vec![],
            "Markets stable".into(),
            "Low risk".into(),
        ))]);

        agent.run_cycle().await.unwrap();

        assert!(broker(&agent).submitted_orders().await.is_empty());
        assert!(store(&agent).recorded_orders().await.is_empty());
        assert_eq!(store(&agent).recorded_decisions().await.len(), 1);
    }

    #[tokio::test]
    async fn execute_buy_decision() {
        let agent = create_agent(vec![Ok(TradeDecision::new(
            vec![TradeAction::new(
                "MSFT".into(),
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(40000, 2),
                },
                Decimal::new(5, 0),
                "Strong cloud growth".into(),
                Decimal::new(80, 2),
            )],
            "Bullish tech outlook".into(),
            "Moderate risk".into(),
        ))]);

        agent.run_cycle().await.unwrap();

        let orders = broker(&agent).submitted_orders().await;

        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].symbol(), "MSFT");
        assert_eq!(orders[0].side(), OrderSide::Buy);
        assert_eq!(orders[0].quantity(), Decimal::new(5, 0));

        let stored = store(&agent).recorded_orders().await;

        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].failed(), Some(false));
        assert_eq!(store(&agent).recorded_decisions().await.len(), 1);
    }

    #[tokio::test]
    async fn execute_sell_decision() {
        let agent = create_agent(vec![Ok(TradeDecision::new(
            vec![TradeAction::new(
                "AAPL".into(),
                OrderSide::Sell,
                OrderType::Market,
                Decimal::new(5, 0),
                "Taking profits".into(),
                Decimal::new(70, 2),
            )],
            "Overextended market".into(),
            "High risk environment".into(),
        ))]);

        agent.run_cycle().await.unwrap();

        let orders = broker(&agent).submitted_orders().await;

        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].symbol(), "AAPL");
        assert_eq!(orders[0].side(), OrderSide::Sell);

        let stored = store(&agent).recorded_orders().await;

        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].failed(), Some(false));
    }

    #[tokio::test]
    async fn reject_order_exceeding_position_size() {
        let agent = create_agent(vec![Ok(TradeDecision::new(
            vec![TradeAction::new(
                "BRK.B".into(),
                OrderSide::Buy,
                OrderType::Limit {
                    price: Decimal::new(500_000_00, 2),
                },
                Decimal::new(10, 0),
                "Value play".into(),
                Decimal::new(90, 2),
            )],
            "Neutral".into(),
            "High concentration risk".into(),
        ))]);

        agent.run_cycle().await.unwrap();

        assert!(broker(&agent).submitted_orders().await.is_empty());
        assert!(store(&agent).recorded_orders().await.is_empty());
        assert_eq!(store(&agent).recorded_decisions().await.len(), 1);
    }

    #[tokio::test]
    async fn reject_order_exceeding_cash_reserve() {
        // Total portfolio value: $100,000 cash + 10 × $151 (market price) = $101,510.
        // Reserve ratio 5%: $5,075.50 reserve.
        // Available: $100,000 - $5,075.50 = $94,924.50.
        // Order: 100 shares × $950 = $95,000 > $94,924.50.
        let agent = create_agent_with_config(
            vec![Ok(TradeDecision::new(
                vec![TradeAction::new(
                    "MSFT".into(),
                    OrderSide::Buy,
                    OrderType::Limit {
                        price: Decimal::new(950_00, 2),
                    },
                    Decimal::new(100, 0),
                    "Large position".into(),
                    Decimal::new(80, 2),
                )],
                "Bullish".into(),
                "Moderate risk".into(),
            ))],
            AgentConfig::new(
                Decimal::new(5, 2),
                Decimal::ONE,
                Duration::from_secs(60),
                Duration::from_secs(300),
            ),
        );

        agent.run_cycle().await.unwrap();

        assert!(broker(&agent).submitted_orders().await.is_empty());
        assert!(store(&agent).recorded_orders().await.is_empty());
        assert_eq!(store(&agent).recorded_decisions().await.len(), 1);
    }
}
