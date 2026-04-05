//! A trading agent.

mod config;

pub use self::config::AgentConfig;
use crate::{
    Contract, ContractId, Error, Order, OrderSide, OrderSubmission, OrderType, OrderValue,
    Portfolio, TradeAction, ai_client::AiClient, broker::Broker, timer::Timer,
    trade_store::TradeStore,
};
use alloc::{collections::BTreeSet, sync::Arc};
use chrono::{DateTime, Utc};
use futures::future::join_all;
use rust_decimal::{Decimal, prelude::ToPrimitive};
use std::collections::HashMap;
use tokio::{spawn, try_join};
use tracing::{error, info, instrument, warn};

const MAX_MARKET_OUTLOOK_LENGTH: usize = 80;

/// A trading agent.
pub struct TradingAgent {
    ai_client: Box<dyn AiClient>,
    broker: Broker,
    trade_store: Arc<dyn TradeStore + Send + Sync>,
    timer: Arc<dyn Timer + Send + Sync>,
    config: AgentConfig,
}

impl TradingAgent {
    /// Creates an agent.
    pub fn new(
        ai_client: Box<dyn AiClient>,
        broker: Broker,
        trade_store: Arc<dyn TradeStore + Send + Sync>,
        timer: Arc<dyn Timer + Send + Sync>,
        config: AgentConfig,
    ) -> Self {
        Self {
            ai_client,
            broker,
            trade_store,
            timer,
            config,
        }
    }

    /// Runs a loop.
    pub async fn run(&self) -> Result<(), Error> {
        info!("starting trading agent");

        let contracts = join_all(self.config.symbols().iter().map(|symbol| {
            self.broker
                .find_contract(symbol, self.config.currency(), self.config.exchange())
        }))
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

        self.broker
            .subscribe_contracts(&contracts.iter().map(Contract::id).collect())
            .await?;

        info!(contracts = contracts.len(), "starting trading agent loop");

        let mut previous_time = self.timer.now().await;

        loop {
            let current_time = self.timer.now().await;

            if let Err(error) = self
                .run_cycle(&contracts, previous_time, current_time)
                .await
            {
                error!(monotonic_counter.cycle.errors = 1, %error, "cycle failed");

                info!(
                    backoff_seconds = self.config.error_backoff().as_secs_f64(),
                    "backing off",
                );
                self.timer.sleep(self.config.error_backoff()).await;
                continue;
            }

            previous_time = current_time;
        }
    }

    /// Runs a cycle.
    #[instrument(skip_all)]
    async fn run_cycle(
        &self,
        contracts: &[Contract],
        previous_time: DateTime<Utc>,
        current_time: DateTime<Utc>,
    ) -> Result<(), Error> {
        let contract_ids = contracts.iter().map(Contract::id).collect::<BTreeSet<_>>();
        let (portfolio, market_data) = try_join!(
            self.broker.portfolio(&contract_ids),
            self.broker.market_data(&contract_ids),
        )?;
        let concluded_submissions = self
            .trade_store
            .order_submissions(previous_time, current_time)
            .await?;

        let cash = portfolio
            .cash()
            .get(self.config.currency())
            .copied()
            .unwrap_or(Decimal::ZERO);

        info!(
            gauge.portfolio.cash = cash
                .to_f64()
                .ok_or(Error::DecimalConversion(cash))?,
            gauge.portfolio.positions = portfolio.positions().len() as f64,
            cash = %cash,
            positions = portfolio.positions().len(),
            concluded_submissions = concluded_submissions.len(),
            "portfolio",
        );

        let decision = self
            .ai_client
            .run(contracts, &portfolio, &market_data, &concluded_submissions)
            .await?;
        let orders = self.trade_store.create_decision(decision.trade()).await?;

        info!(
            monotonic_counter.trade.actions = decision.trade().actions().len(),
            actions = decision.trade().actions().len(),
            outlook = &decision.trade().market_outlook()[..decision
                .trade()
                .market_outlook()
                .len()
                .min(MAX_MARKET_OUTLOOK_LENGTH)],
            "trade decision",
        );

        if decision.trade().risk_assessment().chars().count()
            < self.config.min_risk_assessment_length()
        {
            return Err(Error::RiskAssessmentTooShort {
                length: decision.trade().risk_assessment().chars().count(),
                min_length: self.config.min_risk_assessment_length(),
            });
        }

        let market_data = market_data
            .iter()
            .filter_map(|data| Some((data.contract_id(), data.last().or(data.close())?)))
            .collect::<HashMap<_, _>>();
        let total_value = cash
            + portfolio
                .positions()
                .values()
                .map(|position| {
                    if let Some(&price) = market_data.get(&position.contract_id()) {
                        position.market_value(price)
                    } else {
                        position.cost_basis()
                    }
                })
                .sum::<Decimal>();
        let cash_ratio = cash.checked_div(total_value).unwrap_or(Decimal::ONE);

        if cash_ratio < self.config.min_cash_reserve_ratio() {
            return Err(Error::InsufficientCashReserve {
                ratio: cash_ratio,
                min_ratio: self.config.min_cash_reserve_ratio(),
            });
        }

        for (action, result) in decision.trade().actions().iter().zip(
            join_all(
                decision
                    .trade()
                    .actions()
                    .iter()
                    .zip(&orders)
                    .map(|(action, order)| {
                        self.run_action(action, order, &portfolio, &market_data, total_value)
                    }),
            )
            .await,
        ) {
            if let Err(error) = result {
                warn!(monotonic_counter.orders.skipped = 1, contract_id = %action.order().contract_id(), %error, "skipping order");
            }
        }

        let interval = decision
            .cycle_interval()
            .max(self.config.min_cycle_interval());

        info!(
            monotonic_counter.cycles = 1,
            gauge.portfolio.value = total_value
                .to_f64()
                .ok_or(Error::DecimalConversion(total_value))?,
            sleep_seconds = interval.as_secs_f64(),
            "cycle completed",
        );

        self.timer.sleep(interval).await;

        Ok(())
    }

    #[instrument(skip_all, fields(contract_id = %action.order().contract_id()))]
    async fn run_action(
        &self,
        action: &TradeAction,
        order: &Order,
        portfolio: &Portfolio,
        market_data: &HashMap<ContractId, Decimal>,
        total_value: Decimal,
    ) -> Result<(), Error> {
        if action.rationale().chars().count() < self.config.min_rationale_length() {
            return Err(Error::RationaleTooShort {
                length: action.rationale().chars().count(),
                min_length: self.config.min_rationale_length(),
            });
        } else if order.side() == OrderSide::Buy {
            let ratio = Self::calculate_position_size(action.order(), portfolio, market_data)?
                / total_value;

            if ratio > self.config.max_position_ratio() {
                return Err(Error::PositionSizeExceeded {
                    ratio,
                    max_ratio: self.config.max_position_ratio(),
                });
            }
        }

        self.trade_store
            .create_order_submission(&OrderSubmission::new(order.id()))
            .await?;
        info!(
            monotonic_counter.orders.submitted = 1,
            side = %order.side(),
            contract_id = %order.contract_id(),
            "order submitted",
        );

        let order = order.clone();
        let broker = self.broker.clone();
        let store = self.trade_store.clone();

        spawn(async move {
            let result = broker
                .submit_order(&order)
                .await
                .map_err(|error| error.to_string());

            if let Err(error) = store.update_order_submission(order.id(), &result).await {
                error!(
                    contract_id = %order.contract_id(),
                    %error,
                    "failed to update order submission",
                );
            }

            match result {
                Ok(fulfillment) => info!(
                    monotonic_counter.orders.fulfilled = 1,
                    side = %order.side(),
                    order_type = %order.r#type(),
                    quantity = %order.quantity(),
                    contract_id = %order.contract_id(),
                    price = %fulfillment.price(),
                    "fulfilled order",
                ),
                Err(error) => {
                    warn!(monotonic_counter.orders.failed = 1, contract_id = %order.contract_id(), %error, "order submission failed");
                }
            }
        });

        Ok(())
    }

    fn calculate_position_size(
        order: &OrderValue,
        portfolio: &Portfolio,
        market_data: &HashMap<ContractId, Decimal>,
    ) -> Result<Decimal, Error> {
        Ok(portfolio
            .position(order.contract_id())
            .map(|position| {
                market_data
                    .get(&position.contract_id())
                    .map(|&price| position.market_value(price))
                    .unwrap_or_else(|| position.cost_basis())
            })
            .unwrap_or_default()
            + order.quantity()
                * match order.r#type() {
                    OrderType::Limit { price } => price,
                    OrderType::Market => *market_data
                        .get(&order.contract_id())
                        .ok_or_else(|| Error::MissingMarketData(order.contract_id().to_string()))?,
                })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Decision, OrderType, Portfolio, Position, Tick, TickType, TickValue, TradeAction,
        TradeDecision, ai_client::StubAiClient, broker_client::StubBrokerClient,
        contract_store::FakeContractStore, job_processor::JobProcessor,
        price_tick_store::FakePriceTickStore, size_tick_store::FakeSizeTickStore, timer::StubTimer,
        trade_store::FakeTradeStore,
    };
    use alloc::collections::BTreeMap;
    use chrono::{DateTime, Utc};
    use rust_decimal::Decimal;
    use tokio::{task::yield_now, time::Duration};

    fn sample_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .into()
    }

    fn sample_contract() -> Contract {
        Contract::restore(
            ContractId::new(1),
            "AAPL".into(),
            "USD".into(),
            "SMART".into(),
        )
    }

    fn other_contract() -> Contract {
        Contract::restore(
            ContractId::new(2),
            "MSFT".into(),
            "USD".into(),
            "SMART".into(),
        )
    }

    fn usd_cash(amount: Decimal) -> BTreeMap<String, Decimal> {
        [("USD".into(), amount)].into()
    }

    fn sample_portfolio() -> Portfolio {
        Portfolio::new(
            usd_cash(Decimal::new(100_000_00, 2)),
            vec![Position::new(
                sample_contract().id(),
                Decimal::new(10, 0),
                Decimal::new(15000, 2),
            )],
        )
    }

    fn sample_price_ticks() -> Vec<(ContractId, Tick)> {
        let time = sample_time();
        let id = sample_contract().id();

        vec![
            (
                id,
                Tick::new(
                    TickType::Open,
                    TickValue::Price(Decimal::new(14900, 2)),
                    time,
                ),
            ),
            (
                id,
                Tick::new(
                    TickType::High,
                    TickValue::Price(Decimal::new(15200, 2)),
                    time,
                ),
            ),
            (
                id,
                Tick::new(
                    TickType::Low,
                    TickValue::Price(Decimal::new(14850, 2)),
                    time,
                ),
            ),
            (
                id,
                Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(15100, 2)),
                    time,
                ),
            ),
        ]
    }

    fn sample_size_ticks() -> Vec<(ContractId, Tick)> {
        let time = sample_time();

        vec![(
            sample_contract().id(),
            Tick::new(
                TickType::Volume,
                TickValue::Size(Decimal::new(1_000_000, 0)),
                time,
            ),
        )]
    }

    fn default_config() -> AgentConfig {
        AgentConfig::new(
            vec!["AAPL".into()],
            "USD".into(),
            "SMART".into(),
            Decimal::new(5, 2),
            Decimal::new(5, 2),
            Duration::ZERO,
            Duration::from_secs(300),
            50,
            50,
        )
    }

    fn create_agent(
        decisions: Vec<Result<Decision, crate::AiClientError>>,
    ) -> (
        TradingAgent,
        Arc<StubBrokerClient>,
        Arc<FakeTradeStore>,
        Arc<StubTimer>,
    ) {
        create_agent_with_config(decisions, default_config())
    }

    fn create_agent_with_config(
        decisions: Vec<Result<Decision, crate::AiClientError>>,
        config: AgentConfig,
    ) -> (
        TradingAgent,
        Arc<StubBrokerClient>,
        Arc<FakeTradeStore>,
        Arc<StubTimer>,
    ) {
        let client = Arc::new(StubBrokerClient::new(sample_portfolio(), vec![]));
        let store = Arc::new(FakeTradeStore::new());
        let timer = Arc::new(StubTimer::new(vec![]));

        (
            TradingAgent::new(
                Box::new(StubAiClient::new(decisions)),
                Broker::new(
                    client.clone(),
                    Arc::new(FakeContractStore::new(vec![sample_contract()])),
                    Arc::new(FakePriceTickStore::new(sample_price_ticks())),
                    Arc::new(FakeSizeTickStore::new(sample_size_ticks())),
                    Arc::new(JobProcessor::new()),
                ),
                store.clone(),
                timer.clone(),
                config,
            ),
            client,
            store,
            timer,
        )
    }

    #[tokio::test]
    async fn execute_hold_decision() {
        let (agent, broker, store, timer) = create_agent(vec![Ok(Decision::new(
            TradeDecision::new(
                vec![],
                "Markets stable".into(),
                "Portfolio risk remains low with balanced exposure across all sectors".into(),
            ),
            Duration::from_secs(300),
        ))]);

        agent
            .run_cycle(&[sample_contract()], DateTime::<Utc>::MIN_UTC, Utc::now())
            .await
            .unwrap();

        assert!(broker.submitted_orders().await.is_empty());
        assert!(
            store
                .orders(DateTime::<Utc>::MIN_UTC, DateTime::<Utc>::MAX_UTC)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(store.recorded_decisions().await.len(), 1);
        assert_eq!(timer.sleep_durations().await, [Duration::from_secs(300)]);
    }

    #[tokio::test]
    async fn clamp_cycle_interval_to_minimum() {
        let (agent, _, _, timer) = create_agent_with_config(
            vec![Ok(Decision::new(
                TradeDecision::new(
                    vec![],
                    "Markets stable".into(),
                    "Portfolio risk remains low with balanced exposure across all sectors".into(),
                ),
                Duration::from_secs(30),
            ))],
            AgentConfig::new(
                vec!["AAPL".into()],
                "USD".into(),
                "SMART".into(),
                Decimal::new(5, 2),
                Decimal::new(5, 2),
                Duration::from_secs(120),
                Duration::from_secs(300),
                50,
                50,
            ),
        );

        agent
            .run_cycle(&[sample_contract()], DateTime::<Utc>::MIN_UTC, Utc::now())
            .await
            .unwrap();

        assert_eq!(timer.sleep_durations().await, [Duration::from_secs(120)]);
    }

    #[tokio::test]
    async fn execute_buy_decision() {
        let (agent, broker, store, _) = create_agent(vec![Ok(Decision::new(
            TradeDecision::new(
                vec![TradeAction::new(
                    OrderValue::new(
                        sample_contract().id(),
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(40000, 2),
                        },
                        Decimal::new(5, 0),
                    ),
                    "Strong cloud revenue growth and expanding enterprise adoption drive upside"
                        .into(),
                    Decimal::new(80, 2),
                )],
                "Bullish tech outlook".into(),
                "Moderate portfolio risk with concentrated technology sector exposure".into(),
            ),
            Duration::from_secs(300),
        ))]);

        agent
            .run_cycle(&[sample_contract()], DateTime::<Utc>::MIN_UTC, Utc::now())
            .await
            .unwrap();
        yield_now().await;

        let submitted = broker.submitted_orders().await;

        assert_eq!(submitted.len(), 1);
        assert_eq!(submitted[0].contract_id(), sample_contract().id());
        assert_eq!(submitted[0].side(), OrderSide::Buy);
        assert_eq!(submitted[0].quantity(), Decimal::new(5, 0));

        let stored = store
            .orders(DateTime::<Utc>::MIN_UTC, DateTime::<Utc>::MAX_UTC)
            .await
            .unwrap();

        assert_eq!(stored.len(), 1);

        let submissions = store
            .order_submissions(DateTime::<Utc>::MIN_UTC, DateTime::<Utc>::MAX_UTC)
            .await
            .unwrap();

        assert_eq!(submissions.len(), 1);
        assert!(submissions[0].1.result().unwrap().is_ok());
        assert_eq!(store.recorded_decisions().await.len(), 1);
    }

    #[tokio::test]
    async fn execute_sell_decision() {
        let (agent, broker, store, _) = create_agent(vec![Ok(Decision::new(
            TradeDecision::new(
                vec![TradeAction::new(
                    OrderValue::new(
                        sample_contract().id(),
                        OrderSide::Sell,
                        OrderType::Market,
                        Decimal::new(5, 0),
                    ),
                    "Taking profits after significant appreciation beyond the target price".into(),
                    Decimal::new(70, 2),
                )],
                "Overextended market".into(),
                "Elevated portfolio risk due to high valuations and macro uncertainty".into(),
            ),
            Duration::from_secs(300),
        ))]);

        agent
            .run_cycle(&[sample_contract()], DateTime::<Utc>::MIN_UTC, Utc::now())
            .await
            .unwrap();
        yield_now().await;

        let submitted = broker.submitted_orders().await;

        assert_eq!(submitted.len(), 1);
        assert_eq!(submitted[0].contract_id(), sample_contract().id());
        assert_eq!(submitted[0].side(), OrderSide::Sell);

        let stored = store
            .orders(DateTime::<Utc>::MIN_UTC, DateTime::<Utc>::MAX_UTC)
            .await
            .unwrap();

        assert_eq!(stored.len(), 1);

        let submissions = store
            .order_submissions(DateTime::<Utc>::MIN_UTC, DateTime::<Utc>::MAX_UTC)
            .await
            .unwrap();

        assert_eq!(submissions.len(), 1);
        assert!(submissions[0].1.result().unwrap().is_ok());
    }

    fn create_broker_with(
        portfolio: Portfolio,
        price_ticks: Vec<(ContractId, Tick)>,
        size_ticks: Vec<(ContractId, Tick)>,
    ) -> (Broker, Arc<StubBrokerClient>) {
        let client = Arc::new(StubBrokerClient::new(portfolio, vec![]));

        (
            Broker::new(
                client.clone(),
                Arc::new(FakeContractStore::new(vec![sample_contract()])),
                Arc::new(FakePriceTickStore::new(price_ticks)),
                Arc::new(FakeSizeTickStore::new(size_ticks)),
                Arc::new(JobProcessor::new()),
            ),
            client,
        )
    }

    fn close_price_tick(price: Decimal) -> (ContractId, Tick) {
        (
            sample_contract().id(),
            Tick::new(TickType::Close, TickValue::Price(price), sample_time()),
        )
    }

    #[tokio::test]
    async fn reject_buy_order_exceeding_position_ratio() {
        // Total value: $500 + 5 × $100 = $1,000.
        // Position ratio: (5 × $100 + 2 × $100) / $1,000 = 0.70 > 0.10 maximum.
        let (broker, client) = create_broker_with(
            Portfolio::new(
                usd_cash(Decimal::new(500_00, 2)),
                vec![Position::new(
                    sample_contract().id(),
                    Decimal::new(5, 0),
                    Decimal::new(100_00, 2),
                )],
            ),
            vec![close_price_tick(Decimal::new(100_00, 2))],
            vec![],
        );
        let store = Arc::new(FakeTradeStore::new());
        let agent = TradingAgent::new(
            Box::new(StubAiClient::new(vec![Ok(Decision::new(
                TradeDecision::new(
                    vec![TradeAction::new(
                        OrderValue::new(
                            sample_contract().id(),
                            OrderSide::Buy,
                            OrderType::Limit {
                                price: Decimal::new(100_00, 2),
                            },
                            Decimal::new(2, 0),
                        ),
                        "Doubling down on strong fundamentals despite short-term volatility".into(),
                        Decimal::new(80, 2),
                    )],
                    "Bullish".into(),
                    "Moderate portfolio risk with concentrated technology sector exposure".into(),
                ),
                Duration::from_secs(300),
            ))])),
            broker,
            store.clone(),
            Arc::new(StubTimer::new(vec![])),
            AgentConfig::new(
                vec!["AAPL".into()],
                "USD".into(),
                "SMART".into(),
                Decimal::new(5, 2),
                Decimal::new(10, 2),
                Duration::ZERO,
                Duration::from_secs(300),
                50,
                50,
            ),
        );

        agent
            .run_cycle(&[sample_contract()], DateTime::<Utc>::MIN_UTC, Utc::now())
            .await
            .unwrap();

        assert!(client.submitted_orders().await.is_empty());
        assert_eq!(
            store
                .orders(DateTime::<Utc>::MIN_UTC, DateTime::<Utc>::MAX_UTC)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn submit_buy_order_at_position_ratio_limit() {
        // Total value: $500 + 5 × $100 = $1,000.
        // Position ratio: 1 × $100 / $1,000 = 0.10 = 0.10 maximum.
        let (broker, client) = create_broker_with(
            Portfolio::new(
                usd_cash(Decimal::new(500_00, 2)),
                vec![Position::new(
                    other_contract().id(),
                    Decimal::new(5, 0),
                    Decimal::new(100_00, 2),
                )],
            ),
            vec![close_price_tick(Decimal::new(100_00, 2))],
            vec![],
        );
        let store = Arc::new(FakeTradeStore::new());
        let agent = TradingAgent::new(
            Box::new(StubAiClient::new(vec![Ok(Decision::new(
                TradeDecision::new(
                    vec![TradeAction::new(
                        OrderValue::new(
                            sample_contract().id(),
                            OrderSide::Buy,
                            OrderType::Limit {
                                price: Decimal::new(100_00, 2),
                            },
                            Decimal::new(1, 0),
                        ),
                        "Initiating a small position to gain exposure to favorable trends".into(),
                        Decimal::new(70, 2),
                    )],
                    "Cautious".into(),
                    "Portfolio risk remains low with balanced exposure across all sectors".into(),
                ),
                Duration::from_secs(300),
            ))])),
            broker,
            store.clone(),
            Arc::new(StubTimer::new(vec![])),
            AgentConfig::new(
                vec!["AAPL".into()],
                "USD".into(),
                "SMART".into(),
                Decimal::new(5, 2),
                Decimal::new(10, 2),
                Duration::ZERO,
                Duration::from_secs(300),
                50,
                50,
            ),
        );

        agent
            .run_cycle(&[sample_contract()], DateTime::<Utc>::MIN_UTC, Utc::now())
            .await
            .unwrap();
        yield_now().await;

        assert_eq!(client.submitted_orders().await.len(), 1);
        assert_eq!(
            store
                .orders(DateTime::<Utc>::MIN_UTC, DateTime::<Utc>::MAX_UTC)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn reject_cycle_with_low_cash_reserve_ratio() {
        // Cash reserve ratio: $100 / ($100 + 3 × $100) = 0.25 < 0.50 minimum.
        let (broker, _) = create_broker_with(
            Portfolio::new(
                usd_cash(Decimal::new(100_00, 2)),
                vec![Position::new(
                    ContractId::new(0),
                    Decimal::new(3, 0),
                    Decimal::new(100_00, 2),
                )],
            ),
            vec![close_price_tick(Decimal::new(100_00, 2))],
            vec![],
        );
        let agent = TradingAgent::new(
            Box::new(StubAiClient::new(vec![Ok(Decision::new(
                TradeDecision::new(
                    vec![],
                    "Hold".into(),
                    "Portfolio risk remains low with balanced exposure across all sectors".into(),
                ),
                Duration::from_secs(300),
            ))])),
            broker,
            Arc::new(FakeTradeStore::new()),
            Arc::new(StubTimer::new(vec![])),
            AgentConfig::new(
                vec!["AAPL".into()],
                "USD".into(),
                "SMART".into(),
                Decimal::new(50, 2),
                Decimal::new(50, 2),
                Duration::ZERO,
                Duration::from_secs(300),
                50,
                50,
            ),
        );

        assert_eq!(
            agent
                .run_cycle(&[sample_contract()], DateTime::<Utc>::MIN_UTC, Utc::now())
                .await
                .unwrap_err(),
            Error::InsufficientCashReserve {
                ratio: Decimal::new(25, 2),
                min_ratio: Decimal::new(50, 2),
            }
        );
    }

    mod position_size {
        use super::*;

        fn market_data(entries: &[(ContractId, Decimal)]) -> HashMap<ContractId, Decimal> {
            entries.iter().copied().collect()
        }

        #[test]
        fn calculate_for_limit_order_without_existing_position() {
            assert_eq!(
                TradingAgent::calculate_position_size(
                    &OrderValue::new(
                        ContractId::new(0),
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(400_00, 2),
                        },
                        Decimal::new(5, 0),
                    ),
                    &Portfolio::new(usd_cash(Decimal::new(10_000_00, 2)), vec![]),
                    &market_data(&[]),
                )
                .unwrap(),
                Decimal::new(2_000_00, 2),
            );
        }

        #[test]
        fn calculate_for_market_order_without_existing_position() {
            assert_eq!(
                TradingAgent::calculate_position_size(
                    &OrderValue::new(
                        ContractId::new(0),
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(3, 0),
                    ),
                    &Portfolio::new(usd_cash(Decimal::new(10_000_00, 2)), vec![]),
                    &market_data(&[(ContractId::new(0), Decimal::new(150_00, 2))]),
                )
                .unwrap(),
                Decimal::new(450_00, 2),
            );
        }

        #[test]
        fn include_existing_position_with_market_data() {
            assert_eq!(
                TradingAgent::calculate_position_size(
                    &OrderValue::new(
                        ContractId::new(0),
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(150_00, 2),
                        },
                        Decimal::new(2, 0),
                    ),
                    &Portfolio::new(
                        usd_cash(Decimal::new(10_000_00, 2)),
                        vec![Position::new(
                            ContractId::new(0),
                            Decimal::new(5, 0),
                            Decimal::new(140_00, 2),
                        )],
                    ),
                    &market_data(&[(ContractId::new(0), Decimal::new(150_00, 2))]),
                )
                .unwrap(),
                // 5 × $150 (existing at market price) + 2 × $150 (order) = $1,050.
                Decimal::new(1_050_00, 2),
            );
        }

        #[test]
        fn fall_back_to_cost_basis_without_market_data() {
            assert_eq!(
                TradingAgent::calculate_position_size(
                    &OrderValue::new(
                        ContractId::new(0),
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(150_00, 2),
                        },
                        Decimal::new(2, 0),
                    ),
                    &Portfolio::new(
                        usd_cash(Decimal::new(10_000_00, 2)),
                        vec![Position::new(
                            ContractId::new(0),
                            Decimal::new(5, 0),
                            Decimal::new(140_00, 2),
                        )],
                    ),
                    &market_data(&[]),
                )
                .unwrap(),
                // 5 × $140 (existing at cost basis) + 2 × $150 (order) = $1,000.
                Decimal::new(1_000_00, 2),
            );
        }

        #[test]
        fn fail_for_market_order_without_market_data() {
            assert_eq!(
                TradingAgent::calculate_position_size(
                    &OrderValue::new(
                        ContractId::new(0),
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(1, 0),
                    ),
                    &Portfolio::new(usd_cash(Decimal::new(10_000_00, 2)), vec![]),
                    &market_data(&[]),
                )
                .unwrap_err(),
                Error::MissingMarketData(ContractId::new(0).to_string()),
            );
        }
    }

    #[tokio::test]
    async fn reject_cycle_with_short_risk_assessment() {
        let (agent, _, _, _) = create_agent(vec![Ok(Decision::new(
            TradeDecision::new(vec![], "Markets stable".into(), "Low risk".into()),
            Duration::from_secs(300),
        ))]);

        assert_eq!(
            agent
                .run_cycle(&[sample_contract()], DateTime::<Utc>::MIN_UTC, Utc::now())
                .await
                .unwrap_err(),
            Error::RiskAssessmentTooShort {
                length: "Low risk".len(),
                min_length: default_config().min_risk_assessment_length(),
            }
        );
    }

    #[tokio::test]
    async fn skip_action_with_short_rationale() {
        let (agent, broker, _, _) = create_agent(vec![Ok(Decision::new(
            TradeDecision::new(
                vec![TradeAction::new(
                    OrderValue::new(
                        ContractId::new(0),
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(40000, 2),
                        },
                        Decimal::new(5, 0),
                    ),
                    "Buy now".into(),
                    Decimal::new(80, 2),
                )],
                "Bullish tech outlook".into(),
                "Moderate portfolio risk with concentrated technology sector exposure".into(),
            ),
            Duration::from_secs(300),
        ))]);

        agent
            .run_cycle(&[sample_contract()], DateTime::<Utc>::MIN_UTC, Utc::now())
            .await
            .unwrap();

        assert!(broker.submitted_orders().await.is_empty());
    }

    #[tokio::test]
    async fn accept_cycle_with_empty_portfolio() {
        let (broker, _) =
            create_broker_with(Portfolio::new(Default::default(), vec![]), vec![], vec![]);
        let agent = TradingAgent::new(
            Box::new(StubAiClient::new(vec![Ok(Decision::new(
                TradeDecision::new(
                    vec![],
                    "Hold".into(),
                    "Portfolio risk remains low with balanced exposure across all sectors".into(),
                ),
                Duration::from_secs(300),
            ))])),
            broker,
            Arc::new(FakeTradeStore::new()),
            Arc::new(StubTimer::new(vec![])),
            default_config(),
        );

        agent
            .run_cycle(&[sample_contract()], DateTime::<Utc>::MIN_UTC, Utc::now())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn accept_cycle_with_cash_in_different_currency() {
        let (broker, _) = create_broker_with(
            Portfolio::new([("EUR".into(), Decimal::new(100_000_00, 2))].into(), vec![]),
            vec![],
            vec![],
        );
        let agent = TradingAgent::new(
            Box::new(StubAiClient::new(vec![Ok(Decision::new(
                TradeDecision::new(
                    vec![],
                    "Hold".into(),
                    "Portfolio risk remains low with balanced exposure across all sectors".into(),
                ),
                Duration::from_secs(300),
            ))])),
            broker,
            Arc::new(FakeTradeStore::new()),
            Arc::new(StubTimer::new(vec![])),
            default_config(),
        );

        agent
            .run_cycle(&[sample_contract()], DateTime::<Utc>::MIN_UTC, Utc::now())
            .await
            .unwrap();
    }
}
