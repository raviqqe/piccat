//! A trader.

mod config;

pub use self::config::TraderConfig;
use crate::{Algorithm, AlgorithmInput, AlgorithmOutput, Error, TargetPosition};
use alloc::sync::Arc;
use core::{
    future::{pending, ready},
    time::Duration,
};
use futures::{FutureExt, TryStreamExt, stream::BoxStream};
use jiff::Timestamp;
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Gauge, Histogram, Meter},
};
use piccat::{BrokerClient, ClientError};
use piccat_core::{
    Bar, Contract, ContractId, Currency, OrderEvent, OrderSide, OrderStatus, OrderType, OrderValue,
    Portfolio, Position, TimeInForce, Timer,
};
use rust_decimal::Decimal;
use std::{collections::HashMap, time::Instant};
use tokio::{select, task::spawn_blocking, try_join};
use tonic::Code;
use tracing::{error, info, warn};
use uuid::Uuid;

type BarStream = BoxStream<'static, Result<Bar, ClientError>>;
type OrderEventStream = BoxStream<'static, Result<OrderEvent, ClientError>>;

struct Metrics {
    algorithms: Counter<u64>,
    algorithms_failed: Counter<u64>,
    algorithm_duration: Histogram<f64>,
    orders: Counter<u64>,
    orders_timed_out: Counter<u64>,
    target_position: Gauge<f64>,
    trades_failed: Counter<u64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            algorithms: meter.u64_counter("algorithms").build(),
            algorithms_failed: meter.u64_counter("algorithms.failed").build(),
            algorithm_duration: meter
                .f64_histogram("algorithm.duration")
                .with_unit("s")
                .build(),
            orders: meter.u64_counter("orders").build(),
            orders_timed_out: meter.u64_counter("orders.timed_out").build(),
            target_position: meter.f64_gauge("target_position").build(),
            trades_failed: meter.u64_counter("trades.failed").build(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct PendingOrder {
    id: Uuid,
    submitted_at: Timestamp,
    cancellation: Option<Cancellation>,
}

#[derive(Clone, Copy, Debug)]
struct Cancellation {
    requested_at: Timestamp,
    failed: bool,
}

#[derive(Clone, Copy, Debug)]
struct SubmissionFailure {
    count: u32,
    failed_at: Timestamp,
}

/// A trader.
pub struct Trader {
    broker: Arc<dyn BrokerClient + Send + Sync>,
    algorithm: Arc<dyn Algorithm + Send + Sync>,
    timer: Arc<dyn Timer + Send + Sync>,
    contract: Contract,
    config: TraderConfig,
    metrics: Metrics,
    bar_stream: Option<BarStream>,
    latest_bar: Option<Bar>,
    bar_time: Option<Timestamp>,
    order_event_stream: Option<OrderEventStream>,
    pending_order: Option<PendingOrder>,
    submission_failure: Option<SubmissionFailure>,
    settling: bool,
}

impl Trader {
    /// Creates a trader.
    pub fn new(
        broker: Arc<dyn BrokerClient + Send + Sync>,
        algorithm: Arc<dyn Algorithm + Send + Sync>,
        timer: Arc<dyn Timer + Send + Sync>,
        contract: Contract,
        config: TraderConfig,
        meter: &Meter,
    ) -> Self {
        Self {
            broker,
            algorithm,
            timer,
            contract,
            config,
            metrics: Metrics::new(meter),
            bar_stream: None,
            latest_bar: None,
            bar_time: None,
            order_event_stream: None,
            pending_order: None,
            submission_failure: None,
            settling: false,
        }
    }

    /// Runs a loop.
    pub async fn run(&mut self) {
        info!(
            algorithm = self.algorithm.name(),
            contract_id = %self.contract.id(),
            symbol = self.contract.symbol(),
            "starting trader",
        );

        loop {
            if let Err(error) = self.trade().await {
                self.metrics.trades_failed.add(1, &[]);
                error!(%error, "trade failed");
            }

            self.wait().await;
        }
    }

    async fn wait(&mut self) {
        let timer = self.timer.clone();
        let mut sleep = timer.sleep(self.config.poll_interval());

        if self.settling {
            sleep.await;
            self.settling = false;
            return;
        }

        select! {
            () = &mut sleep => {}
            result = self.receive() => {
                if let Err(error) = result {
                    self.metrics.trades_failed.add(1, &[]);
                    error!(%error, "stream failed");
                    sleep.await;
                }
            }
        }
    }

    async fn trade(&mut self) -> Result<(), Error> {
        let now = self.timer.now().await;
        let contract_id = self.contract.id();
        let interval = self.config.bar_interval();

        self.update_pending_order(now).await?;

        self.broker
            .subscribe_market_data(&[contract_id].into())
            .await?;

        if self.order_event_stream.is_none() {
            self.order_event_stream = Some(self.broker.stream_order_events(None).await?);
        }

        if self.settling || self.pending_order.is_some() || self.is_cooling_down(now) {
            return Ok(());
        }

        if self.bar_stream.is_none() {
            self.bar_stream = Some(
                self.broker
                    .stream_bars(
                        contract_id,
                        interval,
                        self.broker
                            .latest_bar(contract_id, interval)
                            .await?
                            .map_or(Timestamp::UNIX_EPOCH, |bar| bar.opened_at()),
                    )
                    .await?,
            );
        }

        while let Some(result) = self.receive().now_or_never() {
            result?;
        }

        let Some(bar) = self.latest_bar else {
            return Ok(());
        };

        if self.bar_time == Some(bar.opened_at()) || bar.trade_count() == 0 {
            return Ok(());
        }

        let (bars, portfolio) = try_join!(
            self.broker
                .bars(contract_id, interval, self.look_back(bar.opened_at())?),
            self.broker.portfolio(),
        )?;

        // A newer bar can still be on its way through the stream.
        if bars.last().map(Bar::opened_at) != Some(bar.opened_at()) {
            return Ok(());
        }

        let contracts = self
            .broker
            .contracts(&portfolio.positions().keys().copied().collect::<Vec<_>>())
            .await?;
        let portfolio = self.combine_positions(&portfolio, &contracts);

        self.bar_time = Some(bar.opened_at());

        let output = self
            .run_algorithm(AlgorithmInput::new(
                interval,
                bars,
                portfolio
                    .position(contract_id)
                    .map(|position| Position::new(position.quantity(), position.average_cost()))
                    .unwrap_or_else(|| Position::new(Decimal::ZERO, Decimal::ZERO)),
                portfolio
                    .cash()
                    .get(&self.contract.currency())
                    .copied()
                    .unwrap_or_default(),
            ))
            .await?;

        let Some(target) = output.target_position() else {
            return Ok(());
        };

        self.execute(
            &portfolio,
            &contracts
                .iter()
                .map(|contract| (contract.id(), contract.currency()))
                .chain([(contract_id, self.contract.currency())])
                .collect(),
            bar.close(),
            target,
        )
        .await
    }

    async fn receive(&mut self) -> Result<(), Error> {
        select! {
            result = Self::receive_bar(self.bar_stream.as_mut(), &mut self.latest_bar) => result,
            result = Self::receive_order_event(
                self.order_event_stream.as_mut(),
                self.pending_order.map(|order| order.id),
            ) => result,
        }
        // The other stream likely broke too, and its failure would cost another poll interval.
        .inspect_err(|_| {
            self.bar_stream = None;
            self.latest_bar = None;
            self.order_event_stream = None;
        })
    }

    async fn receive_bar(
        stream: Option<&mut BarStream>,
        latest_bar: &mut Option<Bar>,
    ) -> Result<(), Error> {
        let Some(stream) = stream else {
            return pending().await;
        };

        *latest_bar = Some(stream.try_next().await?.ok_or(Error::BarStreamEnded)?);

        Ok(())
    }

    async fn receive_order_event(
        stream: Option<&mut OrderEventStream>,
        order_id: Option<Uuid>,
    ) -> Result<(), Error> {
        let Some(stream) = stream else {
            return pending().await;
        };

        stream
            .try_filter(|event| ready(Some(event.order_id()) == order_id))
            .try_next()
            .await?
            .map(drop)
            .ok_or(Error::OrderEventStreamEnded)
    }

    fn combine_positions(&self, portfolio: &Portfolio, contracts: &[Contract]) -> Portfolio {
        let (positions, other_positions) = portfolio
            .positions()
            .iter()
            .map(|(id, position)| {
                (
                    *id,
                    Position::new(position.quantity(), position.average_cost()),
                )
            })
            .partition::<Vec<_>, _>(|(id, _)| {
                *id == self.contract.id()
                    || contracts.iter().any(|contract| {
                        contract.id() == *id
                            && contract.symbol() == self.contract.symbol()
                            && contract.currency() == self.contract.currency()
                    })
            });

        Portfolio::new(
            portfolio.cash().clone(),
            other_positions
                .into_iter()
                .chain(
                    positions
                        .into_iter()
                        .map(|(_, position)| position)
                        .reduce(|one, other| {
                            let quantity = one.quantity() + other.quantity();

                            Position::new(
                                quantity,
                                if quantity.is_zero() {
                                    Decimal::ZERO
                                } else {
                                    (one.cost_basis() + other.cost_basis()) / quantity
                                },
                            )
                        })
                        .map(|position| (self.contract.id(), position)),
                )
                .collect(),
            portfolio.buying_power(),
        )
    }

    async fn update_pending_order(&mut self, now: Timestamp) -> Result<(), Error> {
        let Some(order) = self.pending_order else {
            return Ok(());
        };
        let order_id = order.id;

        match (
            self.broker.order_outcome(order_id).await?,
            order.cancellation,
        ) {
            (Some((_, outcome, _)), _) if outcome.status().is_final() => {
                if let Some(fulfillment) = outcome.fulfillment() {
                    info!(
                        %order_id,
                        price = %fulfillment.price(),
                        quantity = %fulfillment.quantity(),
                        "order executed",
                    );
                }

                if outcome.status() != OrderStatus::Filled {
                    error!(%order_id, reason = outcome.reason(), "order failed");
                }
            }
            (_, None) if has_elapsed(self.config.order_timeout(), order.submitted_at, now) => {
                self.metrics.orders_timed_out.add(1, &[]);
                error!(%order_id, "order timed out");
                self.fail_submission(now);
                self.cancel_order(order, now).await;
                return Ok(());
            }
            (_, Some(cancellation))
                if has_elapsed(self.config.order_timeout(), cancellation.requested_at, now) =>
            {
                error!(%order_id, "order cancellation timed out");
            }
            (_, Some(cancellation)) if cancellation.failed => {
                self.cancel_order(order, cancellation.requested_at).await;
                return Ok(());
            }
            (Some(_), _) => {
                info!(%order_id, "waiting for order");
                return Ok(());
            }
            (None, _) => return Err(Error::OrderNotFound(order_id)),
        }

        if order.cancellation.is_none() {
            self.submission_failure = None;
        }

        self.pending_order = None;
        self.settling = true;

        Ok(())
    }

    async fn cancel_order(&mut self, order: PendingOrder, requested_at: Timestamp) {
        self.pending_order = Some(PendingOrder {
            cancellation: Some(Cancellation {
                requested_at,
                failed: match self.broker.cancel_order(order.id).await {
                    Ok(()) => false,
                    Err(ClientError::Status(status))
                        if matches!(status.code(), Code::NotFound | Code::FailedPrecondition) =>
                    {
                        false
                    }
                    Err(error) => {
                        warn!(order_id = %order.id, %error, "order cancellation failed");
                        true
                    }
                },
            }),
            ..order
        });
    }

    fn is_cooling_down(&self, now: Timestamp) -> bool {
        let Some(failure) = self.submission_failure else {
            return false;
        };

        if has_elapsed(
            self.submission_cooldown(failure.count),
            failure.failed_at,
            now,
        ) {
            return false;
        }

        info!(
            failure_count = failure.count,
            "cooling down after order submission failure or timeout"
        );

        true
    }

    fn fail_submission(&mut self, time: Timestamp) {
        self.submission_failure = Some(SubmissionFailure {
            count: self
                .submission_failure
                .map_or(1, |failure| failure.count.saturating_add(1)),
            failed_at: time,
        });
    }

    fn submission_cooldown(&self, failure_count: u32) -> Duration {
        2u32.checked_pow(failure_count - 1)
            .and_then(|factor| self.config.submission_cooldown().checked_mul(factor))
            .map_or(self.config.max_submission_cooldown(), |cooldown| {
                cooldown.min(self.config.max_submission_cooldown())
            })
    }

    async fn run_algorithm(&self, input: AlgorithmInput) -> Result<AlgorithmOutput, Error> {
        let algorithm = self.algorithm.clone();
        let attributes = [KeyValue::new("algorithm", self.algorithm.name().to_owned())];
        let start_time = Instant::now();

        let result = spawn_blocking(move || algorithm.run(&input)).await?;

        self.metrics.algorithms.add(1, &attributes);
        self.metrics
            .algorithm_duration
            .record(start_time.elapsed().as_secs_f64(), &attributes);

        let output = result.inspect_err(|_| self.metrics.algorithms_failed.add(1, &attributes))?;

        for log in output.logs() {
            info!(algorithm = self.algorithm.name(), log, "algorithm log");
        }

        Ok(output)
    }

    async fn execute(
        &mut self,
        portfolio: &Portfolio,
        currencies: &HashMap<ContractId, Currency>,
        price: Decimal,
        target: &TargetPosition,
    ) -> Result<(), Error> {
        let contract_id = self.contract.id();
        let quantity = target.quantity();

        if quantity < Decimal::ZERO || !quantity.fract().is_zero() {
            return Err(Error::InvalidTargetPosition(quantity));
        }

        self.metrics.target_position.record(
            quantity.try_into()?,
            &[
                KeyValue::new("contract_id", i64::from(contract_id.value())),
                KeyValue::new("symbol", self.contract.symbol().to_owned()),
            ],
        );

        let difference = quantity
            - portfolio
                .position(contract_id)
                .map(Position::quantity)
                .unwrap_or_default();

        if difference.is_zero() {
            return Ok(());
        } else if !difference.fract().is_zero() {
            return Err(Error::FractionalOrderQuantity(difference.abs()));
        }

        let order = OrderValue::new(
            contract_id,
            if difference > Decimal::ZERO {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            // TODO Support limit orders.
            OrderType::Market,
            difference.abs(),
            TimeInForce::Day,
        );

        if order.side() == OrderSide::Buy {
            self.config.risk_limit().validate_buy(
                &order,
                self.contract.currency(),
                portfolio,
                currencies,
                &[(contract_id, price)].into(),
            )?;
        }

        info!(
            %contract_id,
            side = %order.side(),
            quantity = %order.quantity(),
            rationale = target.rationale(),
            "submitting order",
        );

        let result = self
            .broker
            .submit_order(
                &order,
                &format!("{}: {}", self.algorithm.name(), target.rationale()),
            )
            .await;
        let now = self.timer.now().await;
        let order = result.inspect_err(|_| {
            self.fail_submission(now);
            self.settling = true;
        })?;

        self.metrics
            .orders
            .add(1, &[KeyValue::new("side", order.side().to_string())]);
        self.pending_order = Some(PendingOrder {
            id: order.id(),
            submitted_at: now,
            cancellation: None,
        });

        Ok(())
    }

    fn look_back(&self, time: Timestamp) -> Result<Timestamp, Error> {
        self.config
            .bar_interval()
            .checked_mul(self.config.bar_count().get() - 1)
            .and_then(|duration| time.checked_sub(duration).ok())
            .ok_or(Error::LookBackOverflow)
    }
}

fn has_elapsed(duration: Duration, start: Timestamp, now: Timestamp) -> bool {
    start
        .checked_add(duration)
        .is_ok_and(|deadline| now >= deadline)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AlgorithmError, static_algorithm,
        test::{bar, carry_forward_bar, contract},
    };
    use alloc::collections::BTreeMap;
    use async_trait::async_trait;
    use core::num::NonZeroU32;
    use futures::{StreamExt, stream};
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    };
    use piccat::StubBrokerClient;
    use piccat_core::{
        Bar, Money, Order, OrderEventValue, OrderFulfillment, OrderOutcome, RiskLimit,
        RiskLimitError, StubTimer,
    };
    use pretty_assertions::assert_eq;
    use std::sync::Mutex;
    use tokio::time::{Instant, sleep, timeout};
    use tonic::Status;

    const AAPL_ID: ContractId = ContractId::new(1);
    const AAPL_NASDAQ_ID: ContractId = ContractId::new(2);
    const AAPL_IBIS_ID: ContractId = ContractId::new(3);
    const MSFT_ID: ContractId = ContractId::new(4);

    struct TokioTimer {
        start: Instant,
    }

    impl TokioTimer {
        fn new() -> Self {
            Self {
                start: Instant::now(),
            }
        }
    }

    #[async_trait]
    impl Timer for TokioTimer {
        async fn now(&self) -> Timestamp {
            time(0) + self.start.elapsed()
        }

        async fn sleep(&self, duration: Duration) {
            sleep(duration).await;
        }
    }

    struct StubAlgorithm {
        output: Option<AlgorithmOutput>,
        inputs: Mutex<Vec<AlgorithmInput>>,
    }

    impl StubAlgorithm {
        fn new(output: Option<AlgorithmOutput>) -> Arc<Self> {
            Self {
                output,
                inputs: Default::default(),
            }
            .into()
        }

        fn inputs(&self) -> Vec<AlgorithmInput> {
            self.inputs.lock().unwrap().clone()
        }
    }

    impl Algorithm for StubAlgorithm {
        fn name(&self) -> &str {
            "stub"
        }

        fn run(&self, input: &AlgorithmInput) -> Result<AlgorithmOutput, AlgorithmError> {
            self.inputs.lock().unwrap().push(input.clone());

            self.output
                .clone()
                .ok_or_else(|| AlgorithmError::Engine("stub".into()))
        }
    }

    fn aapl_contract() -> Contract {
        contract(AAPL_ID, "AAPL", Currency::Usd, "SMART")
    }

    fn aapl_nasdaq_contract() -> Contract {
        contract(AAPL_NASDAQ_ID, "AAPL", Currency::Usd, "NASDAQ")
    }

    fn aapl_ibis_contract() -> Contract {
        contract(AAPL_IBIS_ID, "AAPL", Currency::Eur, "IBIS")
    }

    fn msft_contract() -> Contract {
        contract(MSFT_ID, "MSFT", Currency::Usd, "SMART")
    }

    fn traded_bar(minute: u64) -> Bar {
        bar(minute, Decimal::new(100, 0))
    }

    fn bars() -> Vec<Bar> {
        (0..5).map(traded_bar).collect()
    }

    fn cash() -> Portfolio {
        positions(Default::default())
    }

    fn position(quantity: Decimal) -> Portfolio {
        positions([(AAPL_ID, Position::new(quantity, Decimal::new(90, 0)))].into())
    }

    fn positions(positions: BTreeMap<ContractId, Position>) -> Portfolio {
        Portfolio::new(
            [(Currency::Usd, Decimal::new(10_000, 0))].into(),
            positions,
            Money::new(Decimal::ZERO, Currency::Usd),
        )
    }

    fn order(side: OrderSide, quantity: Decimal) -> Order {
        Order::new(
            Uuid::now_v7(),
            AAPL_ID,
            side,
            OrderType::Market,
            quantity,
            TimeInForce::Day,
            Timestamp::now(),
        )
    }

    fn order_value(side: OrderSide, quantity: Decimal) -> OrderValue {
        OrderValue::new(AAPL_ID, side, OrderType::Market, quantity, TimeInForce::Day)
    }

    fn partial_fulfillment() -> OrderFulfillment {
        OrderFulfillment::new(
            Decimal::new(100, 0),
            Decimal::new(5, 0),
            Decimal::ONE,
            Currency::Usd,
        )
    }

    fn filled() -> OrderOutcome {
        OrderOutcome::new(
            OrderStatus::Filled,
            Some(OrderFulfillment::new(
                Decimal::new(100, 0),
                Decimal::new(10, 0),
                Decimal::ONE,
                Currency::Usd,
            )),
            None,
        )
    }

    fn cancelled() -> OrderOutcome {
        OrderOutcome::new(OrderStatus::Cancelled, None, Some("cancelled".into()))
    }

    fn rejected() -> OrderOutcome {
        OrderOutcome::new(OrderStatus::Rejected, None, Some("rejected".into()))
    }

    fn cancellation_event(order: &Order) -> OrderEvent {
        OrderEvent::new(
            1,
            order.id(),
            OrderEventValue::Cancellation {
                reason: "cancelled".into(),
            },
            Timestamp::now(),
        )
    }

    fn rejection_event(order: &Order) -> OrderEvent {
        OrderEvent::new(
            1,
            order.id(),
            OrderEventValue::Rejection {
                reason: "rejected".into(),
            },
            Timestamp::now(),
        )
    }

    fn target(quantity: Decimal) -> Option<AlgorithmOutput> {
        Some(AlgorithmOutput::new(
            Some(TargetPosition::new(quantity, "reason".into())),
            vec![],
        ))
    }

    fn default_stub() -> StubBrokerClient {
        StubBrokerClient::new()
            .with_contracts(vec![aapl_contract()])
            .with_bars(AAPL_ID, bars())
            .with_portfolio(cash())
    }

    fn stub_with_bar(minute: u64) -> StubBrokerClient {
        default_stub().with_bars(AAPL_ID, vec![traded_bar(minute)])
    }

    fn time(seconds: u64) -> Timestamp {
        "2026-10-15T15:00:00Z".parse::<Timestamp>().unwrap() + Duration::from_secs(seconds)
    }

    fn test_config(bar_count: u32, risk_limit: RiskLimit) -> TraderConfig {
        TraderConfig::new(
            Duration::from_mins(1),
            NonZeroU32::new(bar_count).unwrap(),
            Duration::from_secs(10),
            Duration::from_mins(5),
            Duration::from_mins(1),
            Duration::from_mins(4),
            risk_limit,
        )
    }

    fn default_config() -> TraderConfig {
        test_config(3, RiskLimit::new(Decimal::ONE, Decimal::ZERO).unwrap())
    }

    fn create_trader(
        stub: StubBrokerClient,
        algorithm: Arc<dyn Algorithm + Send + Sync>,
        config: TraderConfig,
    ) -> Trader {
        create_trader_with_timer(stub, algorithm, config, StubTimer::new(vec![]))
    }

    fn create_trader_with_timer(
        stub: StubBrokerClient,
        algorithm: Arc<dyn Algorithm + Send + Sync>,
        config: TraderConfig,
        timer: impl Timer + Send + Sync + 'static,
    ) -> Trader {
        Trader::new(
            Arc::new(stub),
            algorithm,
            Arc::new(timer),
            aapl_contract(),
            config,
            &opentelemetry::global::meter("piccat-droid"),
        )
    }

    fn replace_broker(trader: &mut Trader, stub: StubBrokerClient) {
        trader.broker = Arc::new(stub);
        trader.bar_stream = None;
        trader.latest_bar = None;
        trader.order_event_stream = None;
    }

    fn last_input_times(algorithm: &StubAlgorithm) -> Vec<Timestamp> {
        algorithm
            .inputs()
            .iter()
            .map(|input| input.bars().last().unwrap().opened_at())
            .collect()
    }

    fn delayed_stream<T: Send + 'static>(
        items: Vec<(u64, Result<T, ClientError>)>,
    ) -> BoxStream<'static, Result<T, ClientError>> {
        stream::iter(items)
            .then(|(seconds, result)| async move {
                sleep(Duration::from_secs(seconds)).await;
                result
            })
            .chain(stream::pending())
            .boxed()
    }

    async fn run_for(trader: &mut Trader, seconds: u64) {
        assert!(
            timeout(Duration::from_secs(seconds), trader.run())
                .await
                .is_err()
        );
    }

    async fn count_failed_trades(stub: StubBrokerClient) -> Vec<u64> {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporter.clone()).build())
            .build();
        let mut trader = create_trader_with_timer(
            stub,
            StubAlgorithm::new(Some(Default::default())),
            default_config(),
            TokioTimer::new(),
        );
        trader.metrics = Metrics::new(&provider.meter("piccat-droid"));

        run_for(&mut trader, 19).await;
        provider.force_flush().unwrap();

        exporter
            .get_finished_metrics()
            .unwrap()
            .iter()
            .flat_map(|resource| resource.scope_metrics())
            .flat_map(|scope| scope.metrics())
            .filter(|metric| metric.name() == "trades.failed")
            .map(|metric| match metric.data() {
                AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                    sum.data_points().map(|point| point.value()).sum()
                }
                _ => 0,
            })
            .collect()
    }

    mod has_elapsed {
        use super::*;

        #[test]
        fn reach_deadline_at_maximum_timestamp() {
            let duration = Duration::from_nanos(1);

            assert!(has_elapsed(
                duration,
                Timestamp::MAX - duration,
                Timestamp::MAX
            ));
            assert!(!has_elapsed(duration, Timestamp::MAX, Timestamp::MAX));
        }

        #[test]
        fn handle_clock_going_backwards() {
            assert!(!has_elapsed(Duration::ZERO, time(1), time(0)));
        }
    }

    mod input {
        use super::*;
        use pretty_assertions::assert_eq;

        #[tokio::test]
        async fn subscribe_market_data() {
            let stub = default_stub();
            let requests = stub.subscribe_market_data_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(Some(Default::default())),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(*requests.lock().await, [[AAPL_ID].into()]);
        }

        #[tokio::test]
        async fn skip_without_bars() {
            let algorithm = StubAlgorithm::new(target(Decimal::ONE));
            let mut trader = create_trader(
                StubBrokerClient::new().with_portfolio(cash()),
                algorithm.clone(),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs(), []);
        }

        #[tokio::test]
        async fn run_algorithm_with_latest_bars() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader(default_stub(), algorithm.clone(), default_config());

            trader.trade().await.unwrap();

            assert_eq!(
                algorithm.inputs(),
                [AlgorithmInput::new(
                    Duration::from_mins(1),
                    bars()[2..].to_vec(),
                    Position::new(Decimal::ZERO, Decimal::ZERO),
                    Decimal::new(10_000, 0),
                )],
            );
        }

        #[test]
        fn reject_look_back_before_minimum_timestamp() {
            let trader = create_trader(default_stub(), StubAlgorithm::new(None), default_config());

            assert!(matches!(
                trader.look_back(Timestamp::MIN),
                Err(Error::LookBackOverflow)
            ));
        }

        #[tokio::test]
        async fn pass_position() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader(
                default_stub().with_portfolio(position(Decimal::new(5, 0))),
                algorithm.clone(),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(
                algorithm.inputs()[0].position(),
                &Position::new(Decimal::new(5, 0), Decimal::new(90, 0)),
            );
        }

        #[tokio::test]
        async fn pass_cash_in_contract_currency() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader(
                default_stub().with_portfolio(Portfolio::new(
                    [
                        (Currency::Jpy, Decimal::new(1_000_000, 0)),
                        (Currency::Usd, Decimal::new(42, 0)),
                    ]
                    .into(),
                    Default::default(),
                    Money::new(Decimal::ZERO, Currency::Usd),
                )),
                algorithm.clone(),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs()[0].cash(), Decimal::new(42, 0));
        }

        #[tokio::test]
        async fn skip_evaluated_bar() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader(default_stub(), algorithm.clone(), default_config());

            trader.trade().await.unwrap();
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 1);
        }

        #[tokio::test]
        async fn skip_carry_forward_bar() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader(
                default_stub().with_bars(
                    AAPL_ID,
                    bars()
                        .into_iter()
                        .chain([carry_forward_bar(5, Decimal::new(100, 0))])
                        .collect(),
                ),
                algorithm.clone(),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs(), []);
        }
    }

    mod bar_stream {
        use super::*;
        use futures::channel::mpsc::unbounded;
        use pretty_assertions::assert_eq;
        use tokio::join;

        #[tokio::test]
        async fn open_from_latest_bar() {
            let stub = default_stub();
            let requests = stub.stream_bars_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(Some(Default::default())),
                default_config(),
            );

            trader.trade().await.unwrap();
            trader.trade().await.unwrap();

            assert_eq!(
                *requests.lock().await,
                [(AAPL_ID, Duration::from_mins(1), traded_bar(4).opened_at())]
            );
        }

        #[tokio::test]
        async fn open_without_bars() {
            let stub = StubBrokerClient::new();
            let requests = stub.stream_bars_requests();
            let mut trader = create_trader(stub, StubAlgorithm::new(None), default_config());

            trader.trade().await.unwrap();

            assert_eq!(
                *requests.lock().await,
                [(AAPL_ID, Duration::from_mins(1), Timestamp::UNIX_EPOCH)]
            );
        }

        #[tokio::test(start_paused = true)]
        async fn run_algorithm_before_next_poll() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader_with_timer(
                default_stub()
                    .with_bar_streams(vec![Ok(delayed_stream(vec![(15, Ok(traded_bar(4)))]))]),
                algorithm.clone(),
                default_config(),
                TokioTimer::new(),
            );

            run_for(&mut trader, 16).await;

            assert_eq!(last_input_times(&algorithm), [traded_bar(4).opened_at()]);
        }

        #[tokio::test]
        async fn collapse_ready_bars() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader(
                default_stub().with_bar_streams(vec![Ok(stream::iter(bars())
                    .map(Ok)
                    .chain(stream::pending())
                    .boxed())]),
                algorithm.clone(),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(last_input_times(&algorithm), [traded_bar(4).opened_at()]);
        }

        #[tokio::test(start_paused = true)]
        async fn skip_backlog_arriving_one_by_one() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader_with_timer(
                default_stub().with_bar_streams(vec![Ok(delayed_stream(
                    bars().into_iter().map(|bar| (1, Ok(bar))).collect(),
                ))]),
                algorithm.clone(),
                default_config(),
                TokioTimer::new(),
            );

            run_for(&mut trader, 60).await;

            assert_eq!(last_input_times(&algorithm), [traded_bar(4).opened_at()]);
        }

        #[tokio::test(start_paused = true)]
        async fn skip_bar_before_carry_forward_bar() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let carry_forward_bar = carry_forward_bar(5, Decimal::new(100, 0));
            let mut trader = create_trader_with_timer(
                default_stub()
                    .with_bars(
                        AAPL_ID,
                        bars().into_iter().chain([carry_forward_bar]).collect(),
                    )
                    .with_bar_streams(vec![Ok(delayed_stream(vec![
                        (1, Ok(traded_bar(4))),
                        (1, Ok(carry_forward_bar)),
                    ]))]),
                algorithm.clone(),
                default_config(),
                TokioTimer::new(),
            );

            run_for(&mut trader, 60).await;

            assert_eq!(algorithm.inputs(), []);
        }

        #[tokio::test]
        async fn run_algorithm_with_latest_bar_after_pending_order() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let (sender, receiver) = unbounded();
            let mut trader = create_trader(
                default_stub()
                    .with_bar_streams(vec![Ok(receiver.boxed())])
                    .with_pending_orders(vec![order.clone()])
                    .with_submitted_order(order.clone()),
                algorithm.clone(),
                default_config(),
            );

            sender.unbounded_send(Ok(traded_bar(4))).unwrap();
            trader.trade().await.unwrap();
            sender.unbounded_send(Ok(traded_bar(5))).unwrap();
            trader.trade().await.unwrap();
            sender.unbounded_send(Ok(traded_bar(6))).unwrap();
            trader.broker = Arc::new(
                default_stub()
                    .with_bars(AAPL_ID, (0..7).map(traded_bar).collect())
                    .with_order_outcomes(vec![(order.clone(), rejected())])
                    .with_submitted_order(order),
            );
            trader.trade().await.unwrap();
            trader.wait().await;
            trader.trade().await.unwrap();

            assert_eq!(
                last_input_times(&algorithm),
                [4, 6].map(|minute| traded_bar(minute).opened_at())
            );
        }

        #[tokio::test]
        async fn run_algorithm_with_latest_bar_after_cooldown() {
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let (sender, receiver) = unbounded();
            let mut trader = create_trader_with_timer(
                default_stub().with_bar_streams(vec![Ok(receiver.boxed())]),
                algorithm.clone(),
                default_config(),
                StubTimer::new(vec![time(0), time(0), time(30), time(60)]),
            );

            sender.unbounded_send(Ok(traded_bar(4))).unwrap();
            assert!(trader.trade().await.is_err());
            trader.wait().await;
            trader.broker = Arc::new(
                default_stub()
                    .with_bars(AAPL_ID, (0..7).map(traded_bar).collect())
                    .with_submitted_order(order(OrderSide::Buy, Decimal::new(10, 0))),
            );
            sender.unbounded_send(Ok(traded_bar(5))).unwrap();
            trader.trade().await.unwrap();
            sender.unbounded_send(Ok(traded_bar(6))).unwrap();

            assert_eq!(algorithm.inputs().len(), 1);

            trader.trade().await.unwrap();

            assert_eq!(
                last_input_times(&algorithm),
                [4, 6].map(|minute| traded_bar(minute).opened_at())
            );
        }

        #[tokio::test]
        async fn retry_bar_after_portfolio_failure() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader(
                StubBrokerClient::new().with_bars(AAPL_ID, bars()),
                algorithm.clone(),
                default_config(),
            );

            assert!(matches!(trader.trade().await, Err(Error::Broker(_))));
            trader.broker = Arc::new(default_stub());
            trader.trade().await.unwrap();

            assert_eq!(last_input_times(&algorithm), [traded_bar(4).opened_at()]);
        }

        #[tokio::test(start_paused = true)]
        async fn reopen_broken_stream_on_next_poll() {
            for broken_stream in [
                stream::iter([Ok(traded_bar(4))]).boxed(),
                delayed_stream(vec![
                    (0, Ok(traded_bar(4))),
                    (5, Err(Status::not_found("not subscribed").into())),
                ]),
            ] {
                let stub = default_stub().with_bar_streams(vec![
                    Ok(broken_stream),
                    Ok(delayed_stream(vec![(0, Ok(traded_bar(4)))])),
                ]);
                let requests = stub.stream_bars_requests();
                let subscriptions = stub.subscribe_market_data_requests();
                let algorithm = StubAlgorithm::new(Some(Default::default()));
                let mut trader = create_trader_with_timer(
                    stub,
                    algorithm.clone(),
                    default_config(),
                    TokioTimer::new(),
                );

                join!(run_for(&mut trader, 60), async {
                    sleep(Duration::from_secs(9)).await;
                    assert_eq!(requests.lock().await.len(), 1);
                    sleep(Duration::from_secs(2)).await;
                    assert_eq!(requests.lock().await.len(), 2);
                });

                assert_eq!(
                    *requests.lock().await,
                    [(AAPL_ID, Duration::from_mins(1), traded_bar(4).opened_at()); 2]
                );
                assert!(subscriptions.lock().await.len() > 1);
                assert_eq!(last_input_times(&algorithm), [traded_bar(4).opened_at()]);
            }
        }

        #[tokio::test(start_paused = true)]
        async fn retry_opening_stream_once_per_poll() {
            let stub = default_stub().with_bar_streams(
                (0..3)
                    .map(|_| Err(Status::unavailable("disconnected")))
                    .collect(),
            );
            let requests = stub.stream_bars_requests();
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader_with_timer(
                stub,
                algorithm.clone(),
                default_config(),
                TokioTimer::new(),
            );

            run_for(&mut trader, 25).await;

            assert_eq!(requests.lock().await.len(), 3);
            assert_eq!(algorithm.inputs(), []);

            run_for(&mut trader, 5).await;

            assert_eq!(requests.lock().await.len(), 4);
            assert_eq!(last_input_times(&algorithm), [traded_bar(4).opened_at()]);
        }

        #[tokio::test(start_paused = true)]
        async fn count_broken_stream_as_failed_trade() {
            for broken_stream in [
                stream::iter([Err(Status::unavailable("shutdown").into())]).boxed(),
                delayed_stream(vec![(5, Err(Status::unavailable("shutdown").into()))]),
            ] {
                assert_eq!(
                    count_failed_trades(default_stub().with_bar_streams(vec![Ok(broken_stream)]))
                        .await,
                    [1]
                );
            }
        }

        #[tokio::test]
        async fn fail_on_ended_stream() {
            let mut trader = create_trader(
                default_stub().with_bar_streams(vec![Ok(stream::empty().boxed())]),
                StubAlgorithm::new(None),
                default_config(),
            );

            assert!(matches!(trader.trade().await, Err(Error::BarStreamEnded)));
            assert!(trader.bar_stream.is_none());
        }

        #[tokio::test]
        async fn fail_on_stream_error() {
            let mut trader = create_trader(
                default_stub().with_bar_streams(vec![Ok(stream::iter([Err(
                    Status::unavailable("shutdown").into(),
                )])
                .boxed())]),
                StubAlgorithm::new(None),
                default_config(),
            );

            assert!(matches!(
                trader.trade().await,
                Err(Error::Broker(ClientError::Status(status)))
                    if status.code() == Code::Unavailable
            ));
            assert!(trader.bar_stream.is_none());
        }
    }

    mod position {
        use super::*;
        use pretty_assertions::assert_eq;

        #[test]
        fn keep_buying_power() {
            let portfolio = Portfolio::new(
                Default::default(),
                Default::default(),
                Money::new(Decimal::new(320, 0), Currency::Usd),
            );

            assert_eq!(
                create_trader(default_stub(), StubAlgorithm::new(None), default_config())
                    .combine_positions(&portfolio, &[])
                    .buying_power(),
                portfolio.buying_power(),
            );
        }

        #[tokio::test]
        async fn pass_other_contract() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader(
                default_stub()
                    .with_contracts(vec![aapl_contract(), aapl_nasdaq_contract()])
                    .with_portfolio(positions(
                        [(
                            AAPL_NASDAQ_ID,
                            Position::new(Decimal::new(5, 0), Decimal::new(90, 0)),
                        )]
                        .into(),
                    )),
                algorithm.clone(),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(
                algorithm.inputs()[0].position(),
                &Position::new(Decimal::new(5, 0), Decimal::new(90, 0)),
            );
        }

        #[tokio::test]
        async fn combine_same_security() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader(
                default_stub()
                    .with_contracts(vec![aapl_contract(), aapl_nasdaq_contract()])
                    .with_portfolio(positions(
                        [
                            (
                                AAPL_ID,
                                Position::new(Decimal::new(5, 0), Decimal::new(90, 0)),
                            ),
                            (
                                AAPL_NASDAQ_ID,
                                Position::new(Decimal::new(15, 0), Decimal::new(110, 0)),
                            ),
                        ]
                        .into(),
                    )),
                algorithm.clone(),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(
                algorithm.inputs()[0].position(),
                &Position::new(Decimal::new(20, 0), Decimal::new(105, 0)),
            );
        }

        #[tokio::test]
        async fn ignore_other_securities() {
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader(
                default_stub()
                    .with_contracts(vec![aapl_contract(), aapl_ibis_contract(), msft_contract()])
                    .with_portfolio(positions(
                        [
                            (
                                AAPL_IBIS_ID,
                                Position::new(Decimal::new(5, 0), Decimal::new(90, 0)),
                            ),
                            (
                                MSFT_ID,
                                Position::new(Decimal::new(5, 0), Decimal::new(90, 0)),
                            ),
                        ]
                        .into(),
                    )),
                algorithm.clone(),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(
                algorithm.inputs()[0].position(),
                &Position::new(Decimal::ZERO, Decimal::ZERO),
            );
        }

        #[tokio::test]
        async fn sell_other_contract() {
            let stub = default_stub()
                .with_contracts(vec![aapl_contract(), aapl_nasdaq_contract()])
                .with_portfolio(positions(
                    [(
                        AAPL_NASDAQ_ID,
                        Position::new(Decimal::new(10, 0), Decimal::new(90, 0)),
                    )]
                    .into(),
                ))
                .with_submitted_order(order(OrderSide::Sell, Decimal::new(10, 0)));
            let requests = stub.submit_order_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(target(Decimal::ZERO)),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(
                *requests.lock().await,
                [(
                    order_value(OrderSide::Sell, Decimal::new(10, 0)),
                    "stub: reason".into()
                )],
            );
        }

        #[tokio::test]
        async fn keep_other_contract() {
            let stub = default_stub()
                .with_contracts(vec![aapl_contract(), aapl_nasdaq_contract()])
                .with_portfolio(positions(
                    [(
                        AAPL_NASDAQ_ID,
                        Position::new(Decimal::new(10, 0), Decimal::new(90, 0)),
                    )]
                    .into(),
                ));
            let requests = stub.submit_order_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(*requests.lock().await, []);
        }
    }

    mod target_position {
        use super::*;
        use pretty_assertions::assert_eq;

        #[tokio::test]
        async fn buy() {
            let stub =
                default_stub().with_submitted_order(order(OrderSide::Buy, Decimal::new(10, 0)));
            let requests = stub.submit_order_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(
                *requests.lock().await,
                [(
                    order_value(OrderSide::Buy, Decimal::new(10, 0)),
                    "stub: reason".into()
                )],
            );
        }

        #[tokio::test]
        async fn sell() {
            let stub = default_stub()
                .with_portfolio(position(Decimal::new(10, 0)))
                .with_submitted_order(order(OrderSide::Sell, Decimal::new(6, 0)));
            let requests = stub.submit_order_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(target(Decimal::new(4, 0))),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(
                *requests.lock().await,
                [(
                    order_value(OrderSide::Sell, Decimal::new(6, 0)),
                    "stub: reason".into()
                )],
            );
        }

        #[tokio::test]
        async fn keep() {
            let stub = default_stub().with_portfolio(position(Decimal::new(10, 0)));
            let requests = stub.submit_order_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(*requests.lock().await, []);
        }

        #[tokio::test]
        async fn hold_if_unset() {
            let stub = default_stub();
            let requests = stub.submit_order_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(Some(Default::default())),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert_eq!(*requests.lock().await, []);
        }

        #[tokio::test]
        async fn reject_negative() {
            let mut trader = create_trader(
                default_stub(),
                StubAlgorithm::new(target(Decimal::new(-1, 0))),
                default_config(),
            );

            assert!(matches!(
                trader.trade().await,
                Err(Error::InvalidTargetPosition(quantity)) if quantity == Decimal::new(-1, 0)
            ));
        }

        #[tokio::test]
        async fn reject_fractional() {
            let mut trader = create_trader(
                default_stub(),
                StubAlgorithm::new(target(Decimal::new(15, 1))),
                default_config(),
            );

            assert!(matches!(
                trader.trade().await,
                Err(Error::InvalidTargetPosition(quantity)) if quantity == Decimal::new(15, 1)
            ));
        }

        #[tokio::test]
        async fn reject_fractional_buy() {
            let stub = default_stub().with_portfolio(position(Decimal::new(5, 1)));
            let requests = stub.submit_order_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(target(Decimal::ONE)),
                default_config(),
            );

            assert!(matches!(
                trader.trade().await,
                Err(Error::FractionalOrderQuantity(quantity)) if quantity == Decimal::new(5, 1)
            ));
            assert!(requests.lock().await.is_empty());
        }

        #[tokio::test]
        async fn reject_fractional_sell_with_other_contract() {
            let stub = default_stub()
                .with_contracts(vec![aapl_contract(), aapl_nasdaq_contract()])
                .with_portfolio(positions(
                    [
                        (AAPL_ID, Position::new(Decimal::ONE, Decimal::new(100, 0))),
                        (
                            AAPL_NASDAQ_ID,
                            Position::new(Decimal::new(5, 1), Decimal::new(100, 0)),
                        ),
                    ]
                    .into(),
                ));
            let requests = stub.submit_order_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(target(Decimal::ZERO)),
                default_config(),
            );

            assert!(matches!(
                trader.trade().await,
                Err(Error::FractionalOrderQuantity(quantity)) if quantity == Decimal::new(15, 1)
            ));
            assert!(requests.lock().await.is_empty());
        }
    }

    mod risk_limit {
        use super::*;
        use pretty_assertions::assert_eq;

        #[tokio::test]
        async fn allow_sell() {
            let stub = default_stub()
                .with_portfolio(position(Decimal::new(100, 0)))
                .with_submitted_order(order(OrderSide::Sell, Decimal::new(100, 0)));
            let requests = stub.submit_order_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(target(Decimal::ZERO)),
                test_config(3, RiskLimit::new(Decimal::ZERO, Decimal::ONE).unwrap()),
            );

            trader.trade().await.unwrap();

            assert_eq!(requests.lock().await.len(), 1);
        }

        #[tokio::test]
        async fn reject_buy() {
            let stub =
                default_stub().with_submitted_order(order(OrderSide::Buy, Decimal::new(60, 0)));
            let requests = stub.submit_order_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(target(Decimal::new(60, 0))),
                test_config(
                    3,
                    RiskLimit::new(Decimal::new(5, 1), Decimal::ZERO).unwrap(),
                ),
            );

            assert!(matches!(
                trader.trade().await,
                Err(Error::RiskLimit(
                    RiskLimitError::PositionSizeExceeded { .. }
                ))
            ));
            assert_eq!(*requests.lock().await, []);
        }

        #[tokio::test]
        async fn reject_buy_with_other_contract() {
            let stub = default_stub()
                .with_contracts(vec![aapl_contract(), aapl_nasdaq_contract()])
                .with_portfolio(positions(
                    [(
                        AAPL_NASDAQ_ID,
                        Position::new(Decimal::new(50, 0), Decimal::new(200, 0)),
                    )]
                    .into(),
                ))
                .with_submitted_order(order(OrderSide::Buy, Decimal::new(10, 0)));
            let requests = stub.submit_order_requests();
            let mut trader = create_trader(
                stub,
                StubAlgorithm::new(target(Decimal::new(60, 0))),
                test_config(
                    3,
                    RiskLimit::new(Decimal::new(35, 2), Decimal::ZERO).unwrap(),
                ),
            );

            assert!(matches!(
                trader.trade().await,
                Err(Error::RiskLimit(
                    RiskLimitError::PositionSizeExceeded { ratio, .. }
                )) if ratio == Decimal::new(4, 1)
            ));
            assert_eq!(*requests.lock().await, []);
        }
    }

    mod pending_order {
        use super::*;
        use futures::channel::mpsc::unbounded;
        use pretty_assertions::assert_eq;
        use tokio::join;

        #[tokio::test]
        async fn wait() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let stub = stub_with_bar(5).with_pending_orders(vec![order.clone()]);
            let requests = stub.cancel_order_requests();
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader_with_timer(
                default_stub().with_submitted_order(order),
                algorithm.clone(),
                default_config(),
                StubTimer::new(vec![time(0), time(0), time(299)]),
            );

            trader.trade().await.unwrap();
            replace_broker(&mut trader, stub);
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 1);
            assert!(requests.lock().await.is_empty());
        }

        #[tokio::test]
        async fn record_submission_time() {
            let mut trader = create_trader_with_timer(
                default_stub().with_submitted_order(order(OrderSide::Buy, Decimal::new(10, 0))),
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
                StubTimer::new(vec![time(0), time(30)]),
            );

            trader.trade().await.unwrap();

            assert_eq!(
                trader.pending_order.map(|order| order.submitted_at),
                Some(time(30))
            );
        }

        #[tokio::test]
        async fn resume_after_fulfillment() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader(
                default_stub().with_submitted_order(order.clone()),
                algorithm.clone(),
                default_config(),
            );

            trader.trade().await.unwrap();
            replace_broker(
                &mut trader,
                stub_with_bar(5)
                    .with_order_outcomes(vec![(order, filled())])
                    .with_portfolio(position(Decimal::new(10, 0))),
            );
            trader.trade().await.unwrap();
            trader.wait().await;
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 2);
        }

        #[tokio::test]
        async fn resume_after_failure() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader(
                default_stub().with_submitted_order(order.clone()),
                algorithm.clone(),
                default_config(),
            );

            trader.trade().await.unwrap();
            replace_broker(
                &mut trader,
                stub_with_bar(5)
                    .with_order_outcomes(vec![(order.clone(), rejected())])
                    .with_submitted_order(order),
            );
            trader.trade().await.unwrap();
            trader.wait().await;
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 2);
        }

        #[tokio::test]
        async fn wait_for_working_order() {
            for outcome in [
                OrderOutcome::new(OrderStatus::Accepted, None, None),
                OrderOutcome::new(
                    OrderStatus::PartiallyFilled,
                    Some(partial_fulfillment()),
                    None,
                ),
            ] {
                let order = order(OrderSide::Buy, Decimal::new(10, 0));
                let stub = stub_with_bar(5).with_order_outcomes(vec![(order.clone(), outcome)]);
                let requests = stub.cancel_order_requests();
                let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
                let mut trader = create_trader_with_timer(
                    default_stub().with_submitted_order(order),
                    algorithm.clone(),
                    default_config(),
                    StubTimer::new(vec![time(0), time(0), time(299)]),
                );

                trader.trade().await.unwrap();
                replace_broker(&mut trader, stub);
                trader.trade().await.unwrap();

                assert!(trader.pending_order.is_some());
                assert_eq!(algorithm.inputs().len(), 1);
                assert!(requests.lock().await.is_empty());
            }
        }

        #[tokio::test]
        async fn resume_after_cancellation_with_partial_fill() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader(
                default_stub().with_submitted_order(order.clone()),
                algorithm.clone(),
                default_config(),
            );

            trader.trade().await.unwrap();
            replace_broker(
                &mut trader,
                stub_with_bar(5)
                    .with_order_outcomes(vec![(
                        order.clone(),
                        OrderOutcome::new(
                            OrderStatus::Cancelled,
                            Some(partial_fulfillment()),
                            Some("cancelled".into()),
                        ),
                    )])
                    .with_portfolio(position(Decimal::new(5, 0)))
                    .with_submitted_order(order),
            );
            trader.trade().await.unwrap();
            trader.wait().await;
            trader.trade().await.unwrap();

            assert_eq!(
                algorithm
                    .inputs()
                    .iter()
                    .map(|input| input.position().quantity())
                    .collect::<Vec<_>>(),
                [Decimal::ZERO, Decimal::new(5, 0)],
            );
        }

        #[tokio::test]
        async fn cancel_on_timeout() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let stub = default_stub()
                .with_pending_orders(vec![order.clone()])
                .with_submitted_order(order.clone());
            let requests = stub.cancel_order_requests();
            let subscriptions = stub.subscribe_market_data_requests();
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader_with_timer(
                stub,
                algorithm.clone(),
                default_config(),
                StubTimer::new(vec![time(0), time(0), time(300)]),
            );

            trader.trade().await.unwrap();
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 1);
            assert_eq!(*requests.lock().await, [order.id()]);
            assert_eq!(subscriptions.lock().await.len(), 2);
        }

        #[tokio::test]
        async fn cancel_without_trades() {
            for bars in [vec![], vec![carry_forward_bar(5, Decimal::new(100, 0))]] {
                let order = order(OrderSide::Buy, Decimal::new(10, 0));
                let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
                let mut trader = create_trader_with_timer(
                    default_stub().with_submitted_order(order.clone()),
                    algorithm.clone(),
                    default_config(),
                    StubTimer::new(vec![time(0), time(0), time(300)]),
                );
                let stub = default_stub()
                    .with_bars(AAPL_ID, bars)
                    .with_pending_orders(vec![order.clone()]);
                let requests = stub.cancel_order_requests();

                trader.trade().await.unwrap();
                replace_broker(&mut trader, stub);
                trader.trade().await.unwrap();

                assert_eq!(algorithm.inputs().len(), 1);
                assert_eq!(*requests.lock().await, [order.id()]);
            }
        }

        #[tokio::test]
        async fn resume_after_cancellation() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader_with_timer(
                default_stub()
                    .with_pending_orders(vec![order.clone()])
                    .with_submitted_order(order.clone()),
                algorithm.clone(),
                default_config(),
                StubTimer::new(vec![
                    time(0),
                    time(0),
                    time(300),
                    time(310),
                    time(360),
                    time(370),
                ]),
            );

            trader.trade().await.unwrap();
            trader.trade().await.unwrap();
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 1);

            replace_broker(
                &mut trader,
                stub_with_bar(5)
                    .with_order_outcomes(vec![(order.clone(), cancelled())])
                    .with_submitted_order(order),
            );
            trader.trade().await.unwrap();
            trader.wait().await;
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 2);
        }

        #[tokio::test]
        async fn resume_after_cancellation_timeout() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let stub = default_stub()
                .with_pending_orders(vec![order.clone()])
                .with_submitted_order(order.clone());
            let requests = stub.cancel_order_requests();
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader_with_timer(
                stub,
                algorithm.clone(),
                default_config(),
                StubTimer::new(vec![
                    time(0),
                    time(0),
                    time(300),
                    time(599),
                    time(600),
                    time(610),
                ]),
            );

            trader.trade().await.unwrap();
            trader.trade().await.unwrap();
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 1);

            replace_broker(
                &mut trader,
                stub_with_bar(5)
                    .with_pending_orders(vec![order.clone()])
                    .with_submitted_order(order.clone()),
            );
            trader.trade().await.unwrap();
            trader.wait().await;
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 2);
            assert_eq!(*requests.lock().await, [order.id()]);
        }

        #[tokio::test]
        async fn retry_failed_cancellation() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let stub = default_stub()
                .with_pending_orders(vec![order.clone()])
                .with_cancel_order_error(Status::unavailable("disconnected"))
                .with_submitted_order(order.clone());
            let requests = stub.cancel_order_requests();
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader_with_timer(
                stub,
                algorithm.clone(),
                default_config(),
                StubTimer::new(vec![time(0), time(0), time(300), time(310)]),
            );

            trader.trade().await.unwrap();
            trader.trade().await.unwrap();
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 1);
            assert_eq!(*requests.lock().await, [order.id(), order.id()]);
        }

        #[tokio::test]
        async fn skip_cancellation_retry_for_completed_order() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let stub = default_stub()
                .with_pending_orders(vec![order.clone()])
                .with_cancel_order_error(Status::failed_precondition("completed"))
                .with_submitted_order(order.clone());
            let requests = stub.cancel_order_requests();
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader_with_timer(
                stub,
                algorithm.clone(),
                default_config(),
                StubTimer::new(vec![time(0), time(0), time(300), time(310)]),
            );

            trader.trade().await.unwrap();
            trader.trade().await.unwrap();
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 1);
            assert_eq!(*requests.lock().await, [order.id()]);
        }

        #[tokio::test]
        async fn time_out_not_found() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let stub = default_stub().with_submitted_order(order.clone());
            let requests = stub.cancel_order_requests();
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader_with_timer(
                stub,
                algorithm.clone(),
                default_config(),
                StubTimer::new(vec![
                    time(0),
                    time(0),
                    time(300),
                    time(310),
                    time(600),
                    time(610),
                ]),
            );

            trader.trade().await.unwrap();
            trader.trade().await.unwrap();

            assert!(matches!(trader.trade().await, Err(Error::OrderNotFound(_))));
            assert_eq!(algorithm.inputs().len(), 1);

            replace_broker(
                &mut trader,
                stub_with_bar(5).with_submitted_order(order.clone()),
            );
            trader.trade().await.unwrap();
            trader.wait().await;
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 2);
            assert_eq!(*requests.lock().await, [order.id()]);
        }

        #[tokio::test]
        async fn keep_not_found() {
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader(
                default_stub().with_submitted_order(order(OrderSide::Buy, Decimal::new(10, 0))),
                algorithm.clone(),
                default_config(),
            );

            trader.trade().await.unwrap();

            assert!(matches!(trader.trade().await, Err(Error::OrderNotFound(_))));
            assert!(matches!(trader.trade().await, Err(Error::OrderNotFound(_))));
            assert_eq!(algorithm.inputs().len(), 1);
        }

        #[tokio::test(start_paused = true)]
        async fn poll_pending_order_with_silent_stream() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let stub = default_stub()
                .with_pending_orders(vec![order.clone()])
                .with_submitted_order(order.clone());
            let requests = stub.cancel_order_requests();
            let subscriptions = stub.subscribe_market_data_requests();
            let mut trader = create_trader_with_timer(
                stub,
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
                TokioTimer::new(),
            );

            join!(run_for(&mut trader, 305), async {
                sleep(Duration::from_secs(299)).await;
                assert!(requests.lock().await.is_empty());
            });

            assert_eq!(*requests.lock().await, [order.id()]);
            assert_eq!(subscriptions.lock().await.len(), 31);
        }

        #[tokio::test(start_paused = true)]
        async fn run_algorithm_one_poll_after_order_conclusion() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));

            for (outcomes, submitted_at, cancellation) in [
                (vec![(order.clone(), filled())], time(0), None),
                (vec![(order.clone(), rejected())], time(0), None),
                (
                    vec![(order.clone(), cancelled())],
                    time(0),
                    Some(Cancellation {
                        requested_at: time(0),
                        failed: false,
                    }),
                ),
                (
                    vec![],
                    time(0) - Duration::from_mins(10),
                    Some(Cancellation {
                        requested_at: time(0) - Duration::from_mins(5),
                        failed: false,
                    }),
                ),
            ] {
                let algorithm = StubAlgorithm::new(Some(Default::default()));
                let mut trader = create_trader_with_timer(
                    default_stub().with_order_outcomes(outcomes),
                    algorithm.clone(),
                    default_config(),
                    TokioTimer::new(),
                );
                trader.pending_order = Some(PendingOrder {
                    id: order.id(),
                    submitted_at,
                    cancellation,
                });

                join!(run_for(&mut trader, 60), async {
                    sleep(Duration::from_secs(9)).await;
                    assert_eq!(algorithm.inputs(), []);
                    sleep(Duration::from_secs(2)).await;
                    assert_eq!(algorithm.inputs().len(), 1);
                });
            }
        }

        #[tokio::test(start_paused = true)]
        async fn wait_for_poll_with_buffered_bar_after_order_conclusion() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let (sender, receiver) = unbounded();
            let mut trader = create_trader_with_timer(
                default_stub()
                    .with_bar_streams(vec![Ok(receiver.boxed())])
                    .with_submitted_order(order.clone()),
                algorithm.clone(),
                default_config(),
                TokioTimer::new(),
            );

            sender.unbounded_send(Ok(traded_bar(4))).unwrap();
            trader.trade().await.unwrap();
            trader.broker = Arc::new(
                default_stub()
                    .with_bars(AAPL_ID, (0..7).map(traded_bar).collect())
                    .with_order_outcomes(vec![(order.clone(), rejected())])
                    .with_submitted_order(order),
            );
            sender.unbounded_send(Ok(traded_bar(5))).unwrap();
            trader.trade().await.unwrap();
            sender.unbounded_send(Ok(traded_bar(6))).unwrap();

            let start = Instant::now();
            trader.wait().await;

            assert_eq!(start.elapsed(), Duration::from_secs(10));
            assert_eq!(algorithm.inputs().len(), 1);

            trader.trade().await.unwrap();

            assert_eq!(
                last_input_times(&algorithm),
                [4, 6].map(|minute| traded_bar(minute).opened_at())
            );
        }
    }

    mod order_event_stream {
        use super::*;
        use futures::channel::mpsc::unbounded;
        use pretty_assertions::assert_eq;
        use tokio::join;

        #[tokio::test]
        async fn open_from_latest_event() {
            let stub = default_stub();
            let requests = stub.stream_order_events_requests();
            let mut trader = create_trader_with_timer(
                stub,
                StubAlgorithm::new(Some(Default::default())),
                default_config(),
                StubTimer::new(vec![time(0), time(10)]),
            );

            trader.trade().await.unwrap();
            trader.trade().await.unwrap();

            assert_eq!(*requests.lock().await, [None]);
        }

        #[tokio::test]
        async fn open_before_order_submission() {
            let stub =
                default_stub().with_submitted_order(order(OrderSide::Buy, Decimal::new(10, 0)));
            let requests = stub.stream_order_events_requests();
            let mut trader = create_trader_with_timer(
                stub,
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
                StubTimer::new(vec![time(0), time(0)]),
            );

            trader.trade().await.unwrap();

            assert!(trader.pending_order.is_some());
            assert_eq!(*requests.lock().await, [None]);
        }

        #[tokio::test]
        async fn reopen_stream_for_pending_order() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let stub = default_stub().with_pending_orders(vec![order.clone()]);
            let requests = stub.stream_order_events_requests();
            let mut trader = create_trader_with_timer(
                default_stub().with_submitted_order(order),
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
                StubTimer::new(vec![time(0), time(0), time(10)]),
            );

            trader.trade().await.unwrap();
            replace_broker(&mut trader, stub);
            trader.trade().await.unwrap();

            assert!(trader.pending_order.is_some());
            assert_eq!(*requests.lock().await, [None]);
        }

        #[tokio::test(start_paused = true)]
        async fn wake_on_event_of_pending_order() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let mut trader = create_trader_with_timer(
                default_stub()
                    .with_order_event_streams(vec![Ok(delayed_stream(vec![(
                        3,
                        Ok(rejection_event(&order)),
                    )]))])
                    .with_submitted_order(order),
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
                TokioTimer::new(),
            );

            trader.trade().await.unwrap();

            let start = Instant::now();
            trader.wait().await;

            assert_eq!(start.elapsed(), Duration::from_secs(3));
        }

        #[tokio::test(start_paused = true)]
        async fn wake_on_event_of_cancelled_order() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let (sender, receiver) = unbounded();
            let stub = default_stub()
                .with_pending_orders(vec![order.clone()])
                .with_order_event_streams(vec![Ok(receiver.boxed())])
                .with_submitted_order(order.clone());
            let requests = stub.cancel_order_requests();
            let mut trader = create_trader_with_timer(
                stub,
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
                TokioTimer::new(),
            );

            trader.trade().await.unwrap();
            sleep(Duration::from_mins(5)).await;
            trader.trade().await.unwrap();
            sender
                .unbounded_send(Ok(cancellation_event(&order)))
                .unwrap();

            let start = Instant::now();
            trader.wait().await;

            assert_eq!(start.elapsed(), Duration::ZERO);
            assert_eq!(*requests.lock().await, [order.id()]);
        }

        #[tokio::test(start_paused = true)]
        async fn skip_event_of_other_order() {
            let mut trader = create_trader_with_timer(
                default_stub()
                    .with_order_event_streams(vec![Ok(delayed_stream(vec![(
                        3,
                        Ok(rejection_event(&order(OrderSide::Sell, Decimal::ONE))),
                    )]))])
                    .with_submitted_order(order(OrderSide::Buy, Decimal::new(10, 0))),
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
                TokioTimer::new(),
            );

            trader.trade().await.unwrap();

            let start = Instant::now();
            trader.wait().await;

            assert!(trader.pending_order.is_some());
            assert_eq!(start.elapsed(), Duration::from_secs(10));
        }

        #[tokio::test(start_paused = true)]
        async fn skip_event_without_pending_order() {
            let mut trader = create_trader_with_timer(
                default_stub().with_order_event_streams(vec![Ok(delayed_stream(vec![(
                    3,
                    Ok(rejection_event(&order(OrderSide::Buy, Decimal::new(10, 0)))),
                )]))]),
                StubAlgorithm::new(Some(Default::default())),
                default_config(),
                TokioTimer::new(),
            );

            trader.trade().await.unwrap();

            let start = Instant::now();
            trader.wait().await;

            assert_eq!(start.elapsed(), Duration::from_secs(10));
        }

        #[tokio::test(start_paused = true)]
        async fn conclude_order_before_next_poll() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let stub = default_stub()
                .with_order_outcomes(vec![(order.clone(), rejected())])
                .with_order_event_streams(vec![Ok(delayed_stream(vec![(
                    3,
                    Ok(rejection_event(&order)),
                )]))])
                .with_submitted_order(order);
            let requests = stub.submit_order_requests();
            let subscriptions = stub.subscribe_market_data_requests();
            let mut trader = create_trader_with_timer(
                stub,
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
                TokioTimer::new(),
            );

            join!(run_for(&mut trader, 5), async {
                sleep(Duration::from_secs(2)).await;
                assert_eq!(subscriptions.lock().await.len(), 1);
                sleep(Duration::from_secs(2)).await;
                assert_eq!(subscriptions.lock().await.len(), 2);
            });

            assert_eq!(requests.lock().await.len(), 1);
            assert!(trader.pending_order.is_none());
        }

        #[tokio::test(start_paused = true)]
        async fn conclude_order_on_poll_with_silent_stream() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let stub = default_stub()
                .with_order_outcomes(vec![(order.clone(), rejected())])
                .with_order_event_streams(vec![Ok(stream::pending().boxed())])
                .with_submitted_order(order);
            let subscriptions = stub.subscribe_market_data_requests();
            let mut trader = create_trader_with_timer(
                stub,
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
                TokioTimer::new(),
            );

            join!(run_for(&mut trader, 11), async {
                sleep(Duration::from_secs(9)).await;
                assert_eq!(subscriptions.lock().await.len(), 1);
            });

            assert!(trader.pending_order.is_none());
        }

        #[tokio::test(start_paused = true)]
        async fn reopen_broken_stream_on_next_poll() {
            for broken_stream in [
                stream::empty().boxed(),
                delayed_stream(vec![(5, Err(Status::unavailable("shutdown").into()))]),
            ] {
                let stub = default_stub().with_order_event_streams(vec![Ok(broken_stream)]);
                let requests = stub.stream_order_events_requests();
                let mut trader = create_trader_with_timer(
                    stub,
                    StubAlgorithm::new(Some(Default::default())),
                    default_config(),
                    TokioTimer::new(),
                );

                join!(run_for(&mut trader, 60), async {
                    sleep(Duration::from_secs(9)).await;
                    assert_eq!(requests.lock().await.len(), 1);
                    sleep(Duration::from_secs(2)).await;
                    assert_eq!(requests.lock().await.len(), 2);
                });

                assert_eq!(*requests.lock().await, [None, None]);
            }
        }

        #[tokio::test(start_paused = true)]
        async fn reopen_streams_broken_together_on_next_poll() {
            let stub = default_stub()
                .with_bar_streams(vec![
                    Ok(delayed_stream(vec![(
                        5,
                        Err(Status::unavailable("shutdown").into()),
                    )])),
                    Ok(delayed_stream(vec![(1, Ok(traded_bar(4)))])),
                ])
                .with_order_event_streams(vec![Ok(delayed_stream(vec![(
                    5,
                    Err(Status::unavailable("shutdown").into()),
                )]))]);
            let requests = stub.stream_order_events_requests();
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader_with_timer(
                stub,
                algorithm.clone(),
                default_config(),
                TokioTimer::new(),
            );

            run_for(&mut trader, 12).await;

            assert_eq!(*requests.lock().await, [None, None]);
            assert_eq!(last_input_times(&algorithm), [traded_bar(4).opened_at()]);
        }

        #[tokio::test(start_paused = true)]
        async fn retry_opening_stream_once_per_poll() {
            let stub = default_stub().with_order_event_streams(
                (0..3)
                    .map(|_| Err(Status::unavailable("disconnected")))
                    .collect(),
            );
            let requests = stub.stream_order_events_requests();
            let algorithm = StubAlgorithm::new(Some(Default::default()));
            let mut trader = create_trader_with_timer(
                stub,
                algorithm.clone(),
                default_config(),
                TokioTimer::new(),
            );

            run_for(&mut trader, 25).await;

            assert_eq!(requests.lock().await.len(), 3);
            assert_eq!(algorithm.inputs(), []);

            run_for(&mut trader, 5).await;

            assert_eq!(requests.lock().await.len(), 4);
            assert_eq!(last_input_times(&algorithm), [traded_bar(4).opened_at()]);
        }

        #[tokio::test(start_paused = true)]
        async fn count_broken_stream_as_failed_trade() {
            for broken_stream in [
                stream::empty().boxed(),
                stream::iter([Err(Status::unavailable("shutdown").into())]).boxed(),
                delayed_stream(vec![(5, Err(Status::unavailable("shutdown").into()))]),
            ] {
                assert_eq!(
                    count_failed_trades(
                        default_stub().with_order_event_streams(vec![Ok(broken_stream)])
                    )
                    .await,
                    [1]
                );
            }
        }

        #[tokio::test(start_paused = true)]
        async fn count_streams_broken_together_as_failed_trade() {
            for (bar_stream, order_event_stream) in [
                (stream::empty().boxed(), stream::empty().boxed()),
                (
                    delayed_stream(vec![(5, Err(Status::unavailable("shutdown").into()))]),
                    delayed_stream(vec![(5, Err(Status::unavailable("shutdown").into()))]),
                ),
            ] {
                assert_eq!(
                    count_failed_trades(
                        default_stub()
                            .with_bar_streams(vec![Ok(bar_stream)])
                            .with_order_event_streams(vec![Ok(order_event_stream)])
                    )
                    .await,
                    [1]
                );
            }
        }

        #[tokio::test]
        async fn fail_to_open_stream() {
            let stub = default_stub()
                .with_order_event_streams(vec![Err(Status::unavailable("disconnected"))])
                .with_submitted_order(order(OrderSide::Buy, Decimal::new(10, 0)));
            let requests = stub.submit_order_requests();
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader(stub, algorithm.clone(), default_config());

            assert!(matches!(
                trader.trade().await,
                Err(Error::Broker(ClientError::Status(status)))
                    if status.code() == Code::Unavailable
            ));
            assert_eq!(algorithm.inputs(), []);
            assert!(requests.lock().await.is_empty());
        }

        #[tokio::test]
        async fn conclude_order_before_opening_stream() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let mut trader = create_trader(
                default_stub().with_submitted_order(order.clone()),
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
            );

            trader.trade().await.unwrap();
            replace_broker(
                &mut trader,
                default_stub()
                    .with_order_outcomes(vec![(order, rejected())])
                    .with_order_event_streams(vec![Err(Status::unavailable("disconnected"))]),
            );

            assert!(matches!(trader.trade().await, Err(Error::Broker(_))));
            assert!(trader.pending_order.is_none());
        }

        #[tokio::test]
        async fn fail_on_ended_stream() {
            let mut trader = create_trader(
                default_stub().with_order_event_streams(vec![Ok(stream::empty().boxed())]),
                StubAlgorithm::new(None),
                default_config(),
            );

            assert!(matches!(
                trader.trade().await,
                Err(Error::OrderEventStreamEnded)
            ));
            assert!(trader.order_event_stream.is_none());
        }

        #[tokio::test]
        async fn fail_on_stream_error() {
            let mut trader = create_trader(
                default_stub().with_order_event_streams(vec![Ok(stream::iter([Err(
                    Status::unavailable("shutdown").into(),
                )])
                .boxed())]),
                StubAlgorithm::new(None),
                default_config(),
            );

            assert!(matches!(
                trader.trade().await,
                Err(Error::Broker(ClientError::Status(status)))
                    if status.code() == Code::Unavailable
            ));
            assert!(trader.order_event_stream.is_none());
        }
    }

    mod submission_cooldown {
        use super::*;
        use futures::channel::mpsc::unbounded;
        use pretty_assertions::assert_eq;

        #[tokio::test]
        async fn cool_down_after_failure() {
            let stub = stub_with_bar(5);
            let requests = stub.submit_order_requests();
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader_with_timer(
                default_stub(),
                algorithm.clone(),
                default_config(),
                StubTimer::new(vec![time(0), time(0), time(30), time(60)]),
            );

            assert!(matches!(trader.trade().await, Err(Error::Broker(_))));
            trader.wait().await;
            replace_broker(&mut trader, stub);
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 1);

            assert!(matches!(trader.trade().await, Err(Error::Broker(_))));

            assert_eq!(algorithm.inputs().len(), 2);
            assert_eq!(requests.lock().await.len(), 1);
        }

        #[tokio::test]
        async fn double_on_consecutive_failure() {
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader_with_timer(
                default_stub(),
                algorithm.clone(),
                default_config(),
                StubTimer::new(vec![
                    time(0),
                    time(0),
                    time(60),
                    time(60),
                    time(120),
                    time(180),
                ]),
            );

            assert!(trader.trade().await.is_err());
            trader.wait().await;
            replace_broker(&mut trader, stub_with_bar(5));
            assert!(trader.trade().await.is_err());
            trader.wait().await;
            replace_broker(&mut trader, stub_with_bar(6));
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 2);

            assert!(trader.trade().await.is_err());

            assert_eq!(algorithm.inputs().len(), 3);
        }

        #[tokio::test]
        async fn record_failure_time() {
            let mut trader = create_trader_with_timer(
                default_stub(),
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
                StubTimer::new(vec![time(0), time(30)]),
            );

            assert!(trader.trade().await.is_err());

            assert_eq!(
                trader.submission_failure.map(|failure| failure.failed_at),
                Some(time(30))
            );
        }

        #[tokio::test]
        async fn cool_down_after_timeout() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let mut trader = create_trader_with_timer(
                default_stub()
                    .with_pending_orders(vec![order.clone()])
                    .with_submitted_order(order.clone()),
                algorithm.clone(),
                default_config(),
                StubTimer::new(vec![time(0), time(0), time(300), time(330), time(360)]),
            );

            trader.trade().await.unwrap();
            trader.trade().await.unwrap();
            replace_broker(
                &mut trader,
                stub_with_bar(5)
                    .with_order_outcomes(vec![(order.clone(), cancelled())])
                    .with_submitted_order(order),
            );
            trader.trade().await.unwrap();

            assert!(trader.pending_order.is_none());
            assert_eq!(algorithm.inputs().len(), 1);

            trader.wait().await;
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 2);
        }

        #[tokio::test]
        async fn double_on_consecutive_timeout() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let mut trader = create_trader_with_timer(
                default_stub()
                    .with_pending_orders(vec![order.clone()])
                    .with_submitted_order(order),
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
                StubTimer::new(vec![time(3600), time(3600), time(3900)]),
            );
            trader.submission_failure = Some(SubmissionFailure {
                count: 1,
                failed_at: time(0),
            });

            trader.trade().await.unwrap();
            trader.trade().await.unwrap();

            assert_eq!(
                trader
                    .submission_failure
                    .map(|failure| (failure.count, failure.failed_at)),
                Some((2, time(3900)))
            );
        }

        #[test]
        fn cap() {
            let trader = create_trader(default_stub(), StubAlgorithm::new(None), default_config());

            assert_eq!(
                [1, 2, 3, 4, 100].map(|count| trader.submission_cooldown(count)),
                [1, 2, 4, 4, 4].map(Duration::from_mins),
            );
        }

        #[tokio::test]
        async fn reset_after_fulfillment() {
            let order = order(OrderSide::Buy, Decimal::new(10, 0));
            let mut trader = create_trader_with_timer(
                default_stub()
                    .with_order_outcomes(vec![(order.clone(), filled())])
                    .with_submitted_order(order),
                StubAlgorithm::new(target(Decimal::new(10, 0))),
                default_config(),
                StubTimer::new(vec![time(3600), time(3600), time(3610)]),
            );
            trader.submission_failure = Some(SubmissionFailure {
                count: 3,
                failed_at: time(0),
            });

            trader.trade().await.unwrap();
            trader.trade().await.unwrap();

            assert!(trader.submission_failure.is_none());
        }

        #[tokio::test(start_paused = true)]
        async fn wait_for_poll_after_submission_failure_with_short_cooldown() {
            let algorithm = StubAlgorithm::new(target(Decimal::new(10, 0)));
            let (sender, receiver) = unbounded();
            let mut trader = create_trader_with_timer(
                default_stub().with_bar_streams(vec![Ok(receiver.boxed())]),
                algorithm.clone(),
                TraderConfig::new(
                    Duration::from_mins(1),
                    NonZeroU32::new(3).unwrap(),
                    Duration::from_secs(10),
                    Duration::from_mins(5),
                    Duration::from_secs(1),
                    Duration::from_secs(1),
                    RiskLimit::new(Decimal::ONE, Decimal::ZERO).unwrap(),
                ),
                TokioTimer::new(),
            );

            sender.unbounded_send(Ok(traded_bar(4))).unwrap();
            assert!(trader.trade().await.is_err());
            trader.broker = Arc::new(
                default_stub()
                    .with_bars(AAPL_ID, (0..6).map(traded_bar).collect())
                    .with_submitted_order(order(OrderSide::Buy, Decimal::new(10, 0))),
            );
            sender.unbounded_send(Ok(traded_bar(5))).unwrap();

            let start = Instant::now();
            trader.wait().await;

            assert_eq!(start.elapsed(), Duration::from_secs(10));

            trader.trade().await.unwrap();

            assert_eq!(
                last_input_times(&algorithm),
                [4, 5].map(|minute| traded_bar(minute).opened_at())
            );
        }
    }

    mod algorithm {
        use super::*;
        use pretty_assertions::assert_eq;

        #[tokio::test]
        async fn propagate_failure() {
            let mut trader =
                create_trader(default_stub(), StubAlgorithm::new(None), default_config());

            assert!(matches!(
                trader.trade().await,
                Err(Error::Algorithm(AlgorithmError::Engine(_)))
            ));
        }

        #[tokio::test]
        async fn skip_bar_after_failure() {
            let algorithm = StubAlgorithm::new(None);
            let mut trader = create_trader(default_stub(), algorithm.clone(), default_config());

            assert!(trader.trade().await.is_err());
            trader.trade().await.unwrap();

            assert_eq!(algorithm.inputs().len(), 1);
        }
    }

    #[tokio::test]
    async fn trade_with_static_algorithm() {
        let stub = default_stub()
            .with_bars(
                AAPL_ID,
                (0..30)
                    .map(|minute| bar(minute, Decimal::from(100 + minute)))
                    .collect(),
            )
            .with_submitted_order(order(OrderSide::Buy, Decimal::ONE));
        let requests = stub.submit_order_requests();
        let mut trader = create_trader(
            stub,
            Arc::new(static_algorithm("moving_average_crossover").unwrap()),
            test_config(30, RiskLimit::new(Decimal::ONE, Decimal::ZERO).unwrap()),
        );

        trader.trade().await.unwrap();

        assert_eq!(
            *requests.lock().await,
            [(
                order_value(OrderSide::Buy, Decimal::ONE),
                "moving_average_crossover: fast moving average above slow one".into()
            )],
        );
    }
}
