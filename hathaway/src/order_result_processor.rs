//! An order result processor.

use crate::{broker::Broker, tool::ToolError, trade_store::TradeStore};
use alloc::sync::Arc;
use futures::{StreamExt, pin_mut};
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Meter},
};
use tracing::{info, warn};

struct Metrics {
    orders_fulfilled: Counter<u64>,
    orders_cancelled: Counter<u64>,
    order_quantity_fulfilled: Counter<f64>,
    order_quantity_cancelled: Counter<f64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            orders_fulfilled: meter.u64_counter("orders.fulfilled").build(),
            orders_cancelled: meter.u64_counter("orders.cancelled").build(),
            order_quantity_fulfilled: meter.f64_counter("order_quantity.fulfilled").build(),
            order_quantity_cancelled: meter.f64_counter("order_quantity.cancelled").build(),
        }
    }
}

/// An order result processor.
pub struct OrderResultProcessor {
    broker: Arc<Broker>,
    trade_store: Arc<dyn TradeStore + Send + Sync>,
    metrics: Metrics,
}

impl OrderResultProcessor {
    /// Creates a processor.
    pub fn new(
        broker: Arc<Broker>,
        trade_store: Arc<dyn TradeStore + Send + Sync>,
        meter: &Meter,
    ) -> Self {
        Self {
            broker,
            trade_store,
            metrics: Metrics::new(meter),
        }
    }

    /// Runs.
    pub async fn run(self) -> Result<(), ToolError> {
        let stream = self.broker.order_results().await?;

        pin_mut!(stream);

        while let Some((order_id, result)) = stream.next().await.transpose()? {
            if !self
                .trade_store
                .update_order_result(order_id, &result)
                .await?
            {
                continue;
            }

            let (order, _) = self
                .trade_store
                .order_result(order_id)
                .await?
                .ok_or(ToolError::UnknownOrder(order_id))?;
            let contract = self.broker.get_contract(order.contract_id()).await?;
            let attributes = [
                KeyValue::new("symbol", contract.symbol().to_owned()),
                KeyValue::new("exchange", contract.exchange().to_owned()),
                KeyValue::new("side", order.side().to_string()),
            ];

            match &result {
                Ok(fulfillment) => {
                    self.metrics.orders_fulfilled.add(1, &attributes);
                    self.metrics
                        .order_quantity_fulfilled
                        .add(fulfillment.quantity().try_into()?, &attributes);

                    info!(
                        order_id = %order.id(),
                        price = %fulfillment.price(),
                        quantity = %fulfillment.quantity(),
                        commission = %fulfillment.commission(),
                        commission_currency = %fulfillment.commission_currency(),
                        "order fulfillment succeeded",
                    );
                }
                Err(error) => {
                    self.metrics.orders_cancelled.add(1, &attributes);
                    self.metrics
                        .order_quantity_cancelled
                        .add(order.quantity().try_into()?, &attributes);

                    warn!(
                        order_id = %order.id(),
                        %error,
                        "order fulfillment failed",
                    );
                }
            }
        }

        Ok(())
    }
}
