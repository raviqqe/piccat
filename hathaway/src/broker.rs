//! A broker.

mod error;

pub use self::error::BrokerError;
use crate::{
    MarketData, Order, OrderFulfillment, Portfolio, Tick, TickType, TickValue,
    broker_client::BrokerClient, price_tick_store::PriceTickStore, size_tick_store::SizeTickStore,
};
use alloc::sync::Arc;
use chrono::Utc;
use futures::StreamExt;
use tokio::{spawn, try_join};
use tracing::{info, warn};

/// A broker.
#[derive(Clone)]
pub struct Broker {
    client: Arc<dyn BrokerClient + Send + Sync>,
    price_tick_store: Arc<dyn PriceTickStore + Send + Sync>,
    size_tick_store: Arc<dyn SizeTickStore + Send + Sync>,
}

impl Broker {
    /// Creates a broker.
    pub fn new(
        client: Arc<dyn BrokerClient + Send + Sync>,
        price_tick_store: Arc<dyn PriceTickStore + Send + Sync>,
        size_tick_store: Arc<dyn SizeTickStore + Send + Sync>,
    ) -> Self {
        Self {
            client,
            price_tick_store,
            size_tick_store,
        }
    }

    /// Subscribes to market data for given symbols.
    pub async fn subscribe(&self, symbols: &[String]) -> Result<(), BrokerError> {
        for symbol in symbols {
            let mut stream = self.client.subscribe_market_data(symbol).await?;
            let price_tick_store = self.price_tick_store.clone();
            let size_tick_store = self.size_tick_store.clone();
            let symbol = symbol.clone();

            // TODO Use a job processor.
            spawn(async move {
                while let Some(result) = stream.next().await {
                    let tick = match result {
                        Ok(tick) => tick,
                        Err(error) => {
                            warn!(
                                %error,
                                symbol = symbol.as_str(),
                                "market data tick error",
                            );
                            continue;
                        }
                    };

                    let result = match tick.value() {
                        TickValue::Price(_) => price_tick_store.create(&symbol, &tick).await,
                        TickValue::Size(_) => size_tick_store.create(&symbol, &tick).await,
                    };

                    if let Err(error) = result {
                        warn!(
                            %error,
                            symbol = symbol.as_str(),
                            "failed to persist tick",
                        );
                    }
                }

                info!(symbol = symbol.as_str(), "market data subscription ended");
            });
        }

        Ok(())
    }

    /// Returns a portfolio.
    pub async fn portfolio(&self) -> Result<Portfolio, BrokerError> {
        Ok(self.client.portfolio().await?)
    }

    /// Returns market data.
    pub async fn market_data(&self, symbols: &[String]) -> Result<Vec<MarketData>, BrokerError> {
        let (price_ticks_map, size_ticks_map) = try_join!(
            self.price_tick_store.latest(symbols),
            self.size_tick_store.latest(symbols),
        )?;

        Ok(symbols
            .iter()
            .map(|symbol| {
                let price_ticks = price_ticks_map.get(symbol);
                let size_ticks = size_ticks_map.get(symbol);

                let mut data = MarketData::new(
                    symbol.clone(),
                    price_ticks
                        .into_iter()
                        .flatten()
                        .chain(size_ticks.into_iter().flatten())
                        .map(Tick::time)
                        .max()
                        .unwrap_or_else(Utc::now),
                );

                for tick in price_ticks.into_iter().flatten() {
                    data = apply_price_tick(data, tick);
                }

                for tick in size_ticks.into_iter().flatten() {
                    data = apply_size_tick(data, tick);
                }

                data
            })
            .collect())
    }

    /// Submits an order.
    pub async fn submit_order(&self, order: &Order) -> Result<OrderFulfillment, BrokerError> {
        // TODO Wait for the order's fulfillment or cancellation.
        Ok(self.client.submit_order(order).await?)
    }
}

fn apply_price_tick(data: MarketData, tick: &Tick) -> MarketData {
    let value = Some(tick.value().decimal());

    match tick.r#type() {
        TickType::Ask => data.with_ask(value),
        TickType::Bid => data.with_bid(value),
        TickType::Close => data.with_close(value),
        TickType::FiftyTwoWeekHigh => data.with_fifty_two_week_high(value),
        TickType::FiftyTwoWeekLow => data.with_fifty_two_week_low(value),
        TickType::High => data.with_high(value),
        TickType::HistoricalVolatility => data.with_historical_volatility(value),
        TickType::ImpliedVolatility => data.with_implied_volatility(value),
        TickType::Last => data.with_last(value),
        TickType::Low => data.with_low(value),
        TickType::Open => data.with_open(value),
        TickType::ThirteenWeekHigh => data.with_thirteen_week_high(value),
        TickType::ThirteenWeekLow => data.with_thirteen_week_low(value),
        TickType::TwentySixWeekHigh => data.with_twenty_six_week_high(value),
        TickType::TwentySixWeekLow => data.with_twenty_six_week_low(value),
        _ => {
            warn!(r#type = %tick.r#type(), "skipped price tick");
            data
        }
    }
}

fn apply_size_tick(data: MarketData, tick: &Tick) -> MarketData {
    let value = tick
        .value()
        .decimal()
        .try_into()
        .ok()
        .filter(|&value: &u64| value > 0);

    match tick.r#type() {
        TickType::Ask => data.with_ask_size(value),
        TickType::AverageVolume => data.with_average_volume(value),
        TickType::Bid => data.with_bid_size(value),
        TickType::FiveMinuteVolume => data.with_five_minute_volume(value),
        TickType::Last => data.with_last_size(value),
        TickType::TenMinuteVolume => data.with_ten_minute_volume(value),
        TickType::ThreeMinuteVolume => data.with_three_minute_volume(value),
        TickType::Volume => data.with_volume(value),
        _ => {
            warn!(r#type = %tick.r#type(), "skipped size tick");
            data
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        OrderSide, OrderType, Position, broker_client::StubBrokerClient,
        price_tick_store::FakePriceTickStore, size_tick_store::FakeSizeTickStore,
    };
    use rust_decimal::Decimal;

    fn sample_time() -> chrono::DateTime<Utc> {
        chrono::DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .into()
    }

    fn sample_price_ticks() -> Vec<(String, Tick)> {
        let time = sample_time();

        vec![
            (
                "AAPL".into(),
                Tick::new(
                    TickType::Open,
                    TickValue::Price(Decimal::new(14900, 2)),
                    time,
                ),
            ),
            (
                "AAPL".into(),
                Tick::new(
                    TickType::High,
                    TickValue::Price(Decimal::new(15200, 2)),
                    time,
                ),
            ),
            (
                "AAPL".into(),
                Tick::new(
                    TickType::Low,
                    TickValue::Price(Decimal::new(14850, 2)),
                    time,
                ),
            ),
            (
                "AAPL".into(),
                Tick::new(
                    TickType::Close,
                    TickValue::Price(Decimal::new(15100, 2)),
                    time,
                ),
            ),
        ]
    }

    fn sample_size_ticks() -> Vec<(String, Tick)> {
        let time = sample_time();

        vec![
            (
                "AAPL".into(),
                Tick::new(
                    TickType::Volume,
                    TickValue::Size(Decimal::new(1_000_000, 0)),
                    time,
                ),
            ),
            (
                "AAPL".into(),
                Tick::new(TickType::Last, TickValue::Size(Decimal::new(100, 0)), time),
            ),
        ]
    }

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

    fn create_broker() -> (Broker, Arc<StubBrokerClient>) {
        let client = Arc::new(StubBrokerClient::new(sample_portfolio(), vec![]));

        (
            Broker::new(
                client.clone(),
                Arc::new(FakePriceTickStore::new(sample_price_ticks())),
                Arc::new(FakeSizeTickStore::new(sample_size_ticks())),
            ),
            client,
        )
    }

    #[tokio::test]
    async fn delegate_portfolio() {
        let (broker, _) = create_broker();
        let portfolio = broker.portfolio().await.unwrap();

        assert_eq!(portfolio.cash(), Decimal::new(100_000_00, 2));
        assert_eq!(portfolio.positions().len(), 1);
    }

    #[tokio::test]
    async fn read_market_data_from_ticks() {
        let (broker, _) = create_broker();
        let data = broker.market_data(&["AAPL".into()]).await.unwrap();

        assert_eq!(data.len(), 1);
        assert_eq!(data[0].symbol(), "AAPL");
        assert_eq!(data[0].open(), Some(Decimal::new(14900, 2)));
        assert_eq!(data[0].high(), Some(Decimal::new(15200, 2)));
        assert_eq!(data[0].low(), Some(Decimal::new(14850, 2)));
        assert_eq!(data[0].close(), Some(Decimal::new(15100, 2)));
        assert_eq!(data[0].volume(), Some(1_000_000));
        assert_eq!(data[0].last_size(), Some(100));
    }

    #[tokio::test]
    async fn return_empty_market_data_for_unknown_symbol() {
        let (broker, _) = create_broker();
        let data = broker.market_data(&["UNKNOWN".into()]).await.unwrap();

        assert_eq!(data.len(), 1);
        assert_eq!(data[0].symbol(), "UNKNOWN");
        assert!(data[0].close().is_none());
    }

    #[tokio::test]
    async fn delegate_submit_order() {
        let (broker, client) = create_broker();

        broker
            .submit_order(&Order::new(
                "AAPL".into(),
                OrderSide::Buy,
                OrderType::Market,
                Decimal::new(5, 0),
            ))
            .await
            .unwrap();

        assert_eq!(client.submitted_orders().await.len(), 1);
    }

    #[tokio::test]
    async fn subscribe_persists_ticks() {
        let price_store = Arc::new(FakePriceTickStore::new(vec![]));
        let size_store = Arc::new(FakeSizeTickStore::new(vec![]));

        let ticks = vec![
            Tick::new(
                TickType::Close,
                TickValue::Price(Decimal::new(15100, 2)),
                sample_time(),
            ),
            Tick::new(
                TickType::Volume,
                TickValue::Size(Decimal::new(500_000, 0)),
                sample_time(),
            ),
        ];

        let broker = Broker::new(
            Arc::new(StubBrokerClient::new(sample_portfolio(), ticks)),
            price_store.clone(),
            size_store.clone(),
        );

        broker.subscribe(&["AAPL".into()]).await.unwrap();
        tokio::task::yield_now().await;

        let symbols = vec!["AAPL".into()];

        let price_ticks = price_store.latest(&symbols).await.unwrap();
        let price_ticks = &price_ticks["AAPL"];

        assert_eq!(price_ticks.len(), 1);
        assert_eq!(price_ticks[0].r#type(), TickType::Close);

        let size_ticks = size_store.latest(&symbols).await.unwrap();
        let size_ticks = &size_ticks["AAPL"];

        assert_eq!(size_ticks.len(), 1);
        assert_eq!(size_ticks[0].r#type(), TickType::Volume);
    }
}
