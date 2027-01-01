//! An order ledger.

mod error;
mod transition;

pub use self::{error::OrderLedgerError, transition::OrderTransition};
use crate::{AccountId, trade_store::TradeStore};
use alloc::sync::Arc;
use futures::{
    Stream, StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use piccat_core::{OrderEvent, OrderEventKind, OrderEventValue, OrderOutcome};
use tokio::{
    spawn,
    sync::{Mutex, watch},
};
use uuid::Uuid;

const PAGE_SIZE: usize = 100;

/// An order ledger.
pub struct OrderLedger {
    trade_store: Arc<dyn TradeStore + Send + Sync>,
    // The lock orders insertions and publications of sequence numbers.
    sender: Arc<Mutex<watch::Sender<u64>>>,
    receiver: watch::Receiver<u64>,
}

impl OrderLedger {
    /// Creates an order ledger.
    pub async fn new(
        trade_store: Arc<dyn TradeStore + Send + Sync>,
    ) -> Result<Self, OrderLedgerError> {
        let (sender, receiver) = watch::channel(
            trade_store
                .latest_order_event_sequence()
                .await?
                .unwrap_or_default(),
        );

        Ok(Self {
            trade_store,
            sender: Mutex::new(sender).into(),
            receiver,
        })
    }

    /// Appends an event unless the ledger already holds it.
    pub async fn append(
        &self,
        order_id: Uuid,
        account: AccountId,
        event: OrderEventValue,
    ) -> Result<Option<OrderTransition>, OrderLedgerError> {
        let trade_store = self.trade_store.clone();
        let sender = self.sender.clone();

        // Dropping an append during an insertion must not release the lock, or a later
        // insertion could become visible before it.
        spawn(async move {
            let sender = sender.lock().await;
            let (order, mut events) = trade_store
                .order_ledger(order_id, account)
                .await?
                .ok_or(OrderLedgerError::OrderNotFound(order_id))?;

            if events.iter().any(|other| key(other.value()) == key(&event)) {
                return Ok(None);
            }

            if let OrderEventValue::Commission(commission) = &event
                && events.iter().any(|other| {
                    matches!(
                        other.value(),
                        OrderEventValue::Commission(other)
                            if other.commission().currency() != commission.commission().currency(),
                    )
                })
            {
                return Err(OrderLedgerError::CommissionCurrencyMismatch {
                    order_id,
                    currency: commission.commission().currency(),
                });
            }

            let before = OrderOutcome::from_events(&order, &events);
            let event = match trade_store.create_order_event(order_id, &event).await {
                Ok(event) => event,
                Err(error) => {
                    // An insertion can fail on the client but commit on the server. Readers
                    // skip one that commits after a later insertion.
                    if let Ok(Some(sequence)) = trade_store.latest_order_event_sequence().await
                        && sequence > *sender.borrow()
                    {
                        sender.send_replace(sequence);
                    }

                    return Err(error.into());
                }
            };

            sender.send_replace(event.sequence());
            events.push(event);
            let after = OrderOutcome::from_events(&order, &events);

            Ok(events
                .pop()
                .map(|event| OrderTransition::new(order, event, before, after)))
        })
        .await?
    }

    /// Streams the events of an account.
    pub fn stream(
        &self,
        after: Option<u64>,
        account: AccountId,
    ) -> BoxStream<'static, Result<OrderEvent, OrderLedgerError>> {
        let trade_store = self.trade_store.clone();
        let receiver = self.receiver.clone();
        let latest = *receiver.borrow();

        stream::once(async move {
            let sequence = after.unwrap_or(latest);

            // A client can read an event from the store before its publication.
            if sequence > latest
                && sequence
                    > trade_store
                        .latest_order_event_sequence()
                        .await?
                        .unwrap_or_default()
            {
                return Err(OrderLedgerError::InvalidSequence(sequence));
            }

            Ok(stream_events(trade_store, receiver, sequence, account))
        })
        .try_flatten()
        .boxed()
    }
}

fn stream_events(
    trade_store: Arc<dyn TradeStore + Send + Sync>,
    receiver: watch::Receiver<u64>,
    sequence: u64,
    account: AccountId,
) -> impl Stream<Item = Result<OrderEvent, OrderLedgerError>> {
    stream::try_unfold((receiver, sequence), move |(mut receiver, mut sequence)| {
        let trade_store = trade_store.clone();

        async move {
            loop {
                let latest = *receiver.borrow_and_update();

                if latest > sequence {
                    let events = trade_store
                        .order_events_after(sequence, account, PAGE_SIZE)
                        .await?;

                    // A page not full holds every event up to the latest published sequence.
                    sequence = events
                        .last()
                        .map(OrderEvent::sequence)
                        .unwrap_or_default()
                        .max(if events.len() < PAGE_SIZE {
                            latest
                        } else {
                            sequence
                        });

                    if !events.is_empty() {
                        return Ok::<_, OrderLedgerError>(Some((
                            stream::iter(events.into_iter().map(Ok)),
                            (receiver, sequence),
                        )));
                    }
                }

                if receiver.changed().await.is_err() {
                    return Ok(None);
                }
            }
        }
    })
    .try_flatten()
}

fn key(event: &OrderEventValue) -> (OrderEventKind, Option<(&str, u32)>) {
    (
        event.kind(),
        match event {
            OrderEventValue::Execution(execution) => Some((execution.id(), execution.revision())),
            OrderEventValue::Commission(commission) => {
                Some((commission.execution_id(), commission.revision()))
            }
            OrderEventValue::Acceptance
            | OrderEventValue::Cancellation { .. }
            | OrderEventValue::Rejection { .. } => None,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoTradeStore,
        store::turso::create_test_database,
        test::{LIVE_ACCOUNT, PAPER_ACCOUNT, sample_order_value, sample_time},
    };
    use async_trait::async_trait;
    use core::{future::ready, time::Duration};
    use futures::{FutureExt, future::BoxFuture, join, poll};
    use jiff::Timestamp;
    use piccat_core::{
        ClockTimer, Currency, Execution, ExecutionCommission, Money, Order, OrderFulfillment,
        OrderStatus, OrderValue, StoreError,
    };
    use rust_decimal::Decimal;
    use tokio::{sync::oneshot, task::yield_now, time::timeout};

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    type Hook = Mutex<Option<BoxFuture<'static, Result<(), StoreError>>>>;

    struct HookedTradeStore {
        store: TursoTradeStore,
        before_insertion: Hook,
        after_insertion: Hook,
        after_ledger_read: Hook,
        after_event_read: Hook,
        after_sequence_read: Hook,
        event_reads: Mutex<Vec<(u64, usize)>>,
    }

    #[async_trait]
    impl TradeStore for HookedTradeStore {
        async fn update_order_outcome(
            &self,
            order_id: Uuid,
            outcome: &Result<OrderFulfillment, String>,
        ) -> Result<bool, StoreError> {
            self.store.update_order_outcome(order_id, outcome).await
        }

        async fn orders(
            &self,
            from: Timestamp,
            to: Timestamp,
            account: AccountId,
        ) -> Result<Vec<Order>, StoreError> {
            self.store.orders(from, to, account).await
        }

        async fn order_outcomes(
            &self,
            from: Timestamp,
            to: Timestamp,
            account: AccountId,
        ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, StoreError> {
            self.store.order_outcomes(from, to, account).await
        }

        async fn order_outcome(
            &self,
            order_id: Uuid,
            account: AccountId,
        ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, StoreError> {
            self.store.order_outcome(order_id, account).await
        }

        async fn create_order(
            &self,
            order: &OrderValue,
            rationale: &str,
            account: AccountId,
        ) -> Result<Order, StoreError> {
            self.store.create_order(order, rationale, account).await
        }

        async fn create_order_event(
            &self,
            order_id: Uuid,
            event: &OrderEventValue,
        ) -> Result<OrderEvent, StoreError> {
            run_hook(&self.before_insertion).await?;

            let event = self.store.create_order_event(order_id, event).await?;

            run_hook(&self.after_insertion).await?;

            Ok(event)
        }

        async fn order_ledger(
            &self,
            order_id: Uuid,
            account: AccountId,
        ) -> Result<Option<(Order, Vec<OrderEvent>)>, StoreError> {
            let ledger = self.store.order_ledger(order_id, account).await?;

            run_hook(&self.after_ledger_read).await?;

            Ok(ledger)
        }

        async fn order_ledgers(
            &self,
            from: Timestamp,
            to: Timestamp,
            account: AccountId,
        ) -> Result<Vec<(Order, Vec<OrderEvent>)>, StoreError> {
            self.store.order_ledgers(from, to, account).await
        }

        async fn order_events_after(
            &self,
            sequence: u64,
            account: AccountId,
            limit: usize,
        ) -> Result<Vec<OrderEvent>, StoreError> {
            self.event_reads.lock().await.push((sequence, limit));

            let events = self
                .store
                .order_events_after(sequence, account, limit)
                .await?;

            run_hook(&self.after_event_read).await?;

            Ok(events)
        }

        async fn latest_order_event_sequence(&self) -> Result<Option<u64>, StoreError> {
            let sequence = self.store.latest_order_event_sequence().await?;

            run_hook(&self.after_sequence_read).await?;

            Ok(sequence)
        }
    }

    async fn run_hook(hook: &Hook) -> Result<(), StoreError> {
        if let Some(hook) = hook.lock().await.take() {
            hook.await?;
        }

        Ok(())
    }

    fn create_gate() -> (
        BoxFuture<'static, Result<(), StoreError>>,
        oneshot::Receiver<()>,
        oneshot::Sender<()>,
    ) {
        let (entrance_sender, entrance_receiver) = oneshot::channel();
        let (release_sender, release_receiver) = oneshot::channel();

        (
            async move {
                entrance_sender.send(()).unwrap();
                release_receiver.await.unwrap();

                Ok(())
            }
            .boxed(),
            entrance_receiver,
            release_sender,
        )
    }

    fn execution(id: &str, revision: u32) -> OrderEventValue {
        OrderEventValue::Execution(Execution::new(
            id.into(),
            revision,
            Decimal::new(150, 0),
            Decimal::new(4, 0),
            sample_time(),
        ))
    }

    fn commission(execution_id: &str, revision: u32, currency: Currency) -> OrderEventValue {
        OrderEventValue::Commission(ExecutionCommission::new(
            execution_id.into(),
            revision,
            Money::new(Decimal::new(125, 2), currency),
        ))
    }

    async fn create_store() -> Arc<HookedTradeStore> {
        HookedTradeStore {
            store: TursoTradeStore::new(create_test_database().await, Arc::new(ClockTimer::new())),
            before_insertion: Default::default(),
            after_insertion: Default::default(),
            after_ledger_read: Default::default(),
            after_event_read: Default::default(),
            after_sequence_read: Default::default(),
            event_reads: Default::default(),
        }
        .into()
    }

    async fn create_ledger() -> (OrderLedger, Arc<HookedTradeStore>) {
        let store = create_store().await;

        (OrderLedger::new(store.clone()).await.unwrap(), store)
    }

    async fn create_order(store: &HookedTradeStore, account: AccountId) -> Order {
        store
            .create_order(&sample_order_value(), "appending", account)
            .await
            .unwrap()
    }

    async fn append_event(
        ledger: &OrderLedger,
        order_id: Uuid,
        account: AccountId,
        event: OrderEventValue,
    ) -> OrderEvent {
        ledger
            .append(order_id, account, event)
            .await
            .unwrap()
            .unwrap()
            .event()
            .clone()
    }

    async fn stored_values(store: &HookedTradeStore, order_id: Uuid) -> Vec<OrderEventValue> {
        store
            .order_ledger(order_id, LIVE_ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .1
            .iter()
            .map(|event| event.value().clone())
            .collect()
    }

    async fn next(
        stream: &mut BoxStream<'static, Result<OrderEvent, OrderLedgerError>>,
    ) -> Option<Result<OrderEvent, OrderLedgerError>> {
        timeout(TEST_TIMEOUT, stream.next()).await.unwrap()
    }

    mod new {
        use super::*;

        #[tokio::test]
        async fn fail_on_store_failure() {
            let store = create_store().await;

            *store.after_sequence_read.lock().await =
                Some(ready(Err(StoreError::new("connection lost"))).boxed());

            assert_eq!(
                OrderLedger::new(store).await.err(),
                Some(OrderLedgerError::Store(StoreError::new("connection lost"))),
            );
        }
    }

    mod append {
        use super::*;

        #[tokio::test]
        async fn store_event() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;

            let transition = ledger
                .append(order.id(), LIVE_ACCOUNT, OrderEventValue::Acceptance)
                .await
                .unwrap()
                .unwrap();
            let (order, events) = store
                .order_ledger(order.id(), LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(transition.order(), &order);
            assert_eq!(transition.event().order_id(), order.id());
            assert_eq!(transition.event().value(), &OrderEventValue::Acceptance);
            assert_eq!(
                transition.before(),
                &OrderOutcome::new(OrderStatus::Pending, None, None),
            );
            assert_eq!(
                transition.after(),
                &OrderOutcome::new(OrderStatus::Accepted, None, None),
            );
            assert_eq!(events, [transition.event().clone()]);
        }

        #[tokio::test]
        async fn return_outcomes_before_and_after_event() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;

            append_event(
                &ledger,
                order.id(),
                LIVE_ACCOUNT,
                OrderEventValue::Acceptance,
            )
            .await;

            let transition = ledger
                .append(order.id(), LIVE_ACCOUNT, execution("foo", 0))
                .await
                .unwrap()
                .unwrap();

            assert_eq!(
                transition.before(),
                &OrderOutcome::new(OrderStatus::Accepted, None, None),
            );
            assert_eq!(
                transition.after(),
                &OrderOutcome::new(
                    OrderStatus::PartiallyFilled,
                    Some(OrderFulfillment::new(
                        Decimal::new(150, 0),
                        Decimal::new(4, 0),
                        Decimal::ZERO,
                        Currency::default(),
                    )),
                    None,
                ),
            );
        }

        #[tokio::test]
        async fn compute_outcomes_from_events_in_sequence_order() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;

            // The ledger itself refuses a second cancellation.
            for reason in ["foo", "bar"] {
                store
                    .create_order_event(
                        order.id(),
                        &OrderEventValue::Cancellation {
                            reason: reason.into(),
                        },
                    )
                    .await
                    .unwrap();
            }

            let transition = ledger
                .append(order.id(), LIVE_ACCOUNT, OrderEventValue::Acceptance)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(
                transition.before(),
                &OrderOutcome::new(OrderStatus::Cancelled, None, Some("foo".into())),
            );
            assert_eq!(
                transition.after(),
                &OrderOutcome::new(OrderStatus::Cancelled, None, Some("foo".into())),
            );
        }

        #[tokio::test]
        async fn skip_duplicate_events() {
            for (event, duplicate) in [
                (OrderEventValue::Acceptance, OrderEventValue::Acceptance),
                (
                    execution("foo", 0),
                    OrderEventValue::Execution(Execution::new(
                        "foo".into(),
                        0,
                        Decimal::new(151, 0),
                        Decimal::new(5, 0),
                        sample_time(),
                    )),
                ),
                (
                    commission("foo", 0, Currency::Usd),
                    OrderEventValue::Commission(ExecutionCommission::new(
                        "foo".into(),
                        0,
                        Money::new(Decimal::new(2, 0), Currency::Jpy),
                    )),
                ),
                (
                    OrderEventValue::Cancellation {
                        reason: "foo".into(),
                    },
                    OrderEventValue::Cancellation {
                        reason: "bar".into(),
                    },
                ),
                (
                    OrderEventValue::Rejection {
                        reason: "foo".into(),
                    },
                    OrderEventValue::Rejection {
                        reason: "bar".into(),
                    },
                ),
            ] {
                let (ledger, store) = create_ledger().await;
                let order = create_order(&store, LIVE_ACCOUNT).await;

                append_event(&ledger, order.id(), LIVE_ACCOUNT, event.clone()).await;

                assert_eq!(
                    ledger.append(order.id(), LIVE_ACCOUNT, duplicate).await,
                    Ok(None),
                );
                assert_eq!(stored_values(&store, order.id()).await, [event]);
            }
        }

        #[tokio::test]
        async fn store_event_once_on_concurrent_appends() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;

            *store.before_insertion.lock().await = Some(yield_now().map(Ok).boxed());

            let (first, second) = join!(
                ledger.append(order.id(), LIVE_ACCOUNT, OrderEventValue::Acceptance),
                ledger.append(order.id(), LIVE_ACCOUNT, OrderEventValue::Acceptance),
            );

            assert!(first.unwrap().is_some());
            assert_eq!(second, Ok(None));
            assert_eq!(
                stored_values(&store, order.id()).await,
                [OrderEventValue::Acceptance],
            );
        }

        #[tokio::test]
        async fn finish_append_dropped_during_insertion() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let mut stream = ledger.stream(None, LIVE_ACCOUNT);
            let (gate, entrance, release) = create_gate();
            let cancellation = OrderEventValue::Cancellation {
                reason: "foo".into(),
            };

            *store.before_insertion.lock().await = Some(gate);

            let mut append = ledger
                .append(order.id(), LIVE_ACCOUNT, OrderEventValue::Acceptance)
                .boxed();

            assert!(poll!(&mut append).is_pending());

            drop(append);
            entrance.await.unwrap();

            let (transition, ()) = join!(
                ledger.append(order.id(), LIVE_ACCOUNT, cancellation.clone()),
                async { release.send(()).unwrap() },
            );

            assert_eq!(
                transition.unwrap().unwrap().before(),
                &OrderOutcome::new(OrderStatus::Accepted, None, None),
            );
            assert_eq!(
                next(&mut stream).await.unwrap().unwrap().value(),
                &OrderEventValue::Acceptance,
            );
            assert_eq!(
                next(&mut stream).await.unwrap().unwrap().value(),
                &cancellation,
            );
        }

        #[tokio::test]
        async fn append_revisions_of_executions_and_commissions() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let events = [
                execution("foo", 0),
                execution("foo", 1),
                execution("bar", 0),
                commission("foo", 0, Currency::Usd),
                commission("foo", 1, Currency::Usd),
                commission("bar", 0, Currency::Usd),
            ];

            for event in events.clone() {
                append_event(&ledger, order.id(), LIVE_ACCOUNT, event).await;
            }

            assert_eq!(stored_values(&store, order.id()).await, events);
        }

        #[tokio::test]
        async fn reject_commission_in_other_currency() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let events = [
                execution("foo", 0),
                execution("bar", 0),
                commission("foo", 0, Currency::Usd),
            ];

            for event in events.clone() {
                append_event(&ledger, order.id(), LIVE_ACCOUNT, event).await;
            }

            assert_eq!(
                ledger
                    .append(
                        order.id(),
                        LIVE_ACCOUNT,
                        commission("bar", 0, Currency::Jpy),
                    )
                    .await,
                Err(OrderLedgerError::CommissionCurrencyMismatch {
                    order_id: order.id(),
                    currency: Currency::Jpy,
                }),
            );
            assert_eq!(stored_values(&store, order.id()).await, events);
        }

        #[tokio::test]
        async fn reject_commission_in_other_currency_than_superseded_revision() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;

            for event in [execution("foo", 0), commission("foo", 0, Currency::Usd)] {
                append_event(&ledger, order.id(), LIVE_ACCOUNT, event).await;
            }

            assert_eq!(
                ledger
                    .append(
                        order.id(),
                        LIVE_ACCOUNT,
                        commission("foo", 1, Currency::Jpy),
                    )
                    .await,
                Err(OrderLedgerError::CommissionCurrencyMismatch {
                    order_id: order.id(),
                    currency: Currency::Jpy,
                }),
            );
        }

        #[tokio::test]
        async fn reject_commission_in_other_currency_than_commission_without_execution() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;

            append_event(
                &ledger,
                order.id(),
                LIVE_ACCOUNT,
                commission("foo", 0, Currency::Usd),
            )
            .await;

            assert_eq!(
                ledger
                    .append(
                        order.id(),
                        LIVE_ACCOUNT,
                        commission("bar", 0, Currency::Jpy),
                    )
                    .await,
                Err(OrderLedgerError::CommissionCurrencyMismatch {
                    order_id: order.id(),
                    currency: Currency::Jpy,
                }),
            );
        }

        #[tokio::test]
        async fn fail_for_unknown_order() {
            let (ledger, _) = create_ledger().await;
            let order_id = Uuid::now_v7();

            assert_eq!(
                ledger
                    .append(order_id, LIVE_ACCOUNT, OrderEventValue::Acceptance)
                    .await,
                Err(OrderLedgerError::OrderNotFound(order_id)),
            );
        }

        #[tokio::test]
        async fn fail_for_order_of_other_account() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;

            assert_eq!(
                ledger
                    .append(order.id(), PAPER_ACCOUNT, OrderEventValue::Acceptance)
                    .await,
                Err(OrderLedgerError::OrderNotFound(order.id())),
            );
            assert!(stored_values(&store, order.id()).await.is_empty());
        }

        #[tokio::test]
        async fn propagate_store_failure_on_ledger_read() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;

            *store.after_ledger_read.lock().await =
                Some(ready(Err(StoreError::new("connection lost"))).boxed());

            assert_eq!(
                ledger
                    .append(order.id(), LIVE_ACCOUNT, OrderEventValue::Acceptance)
                    .await,
                Err(OrderLedgerError::Store(StoreError::new("connection lost"))),
            );

            timeout(
                TEST_TIMEOUT,
                append_event(
                    &ledger,
                    order.id(),
                    LIVE_ACCOUNT,
                    OrderEventValue::Acceptance,
                ),
            )
            .await
            .unwrap();
        }

        #[tokio::test]
        async fn propagate_store_failure_on_insertion() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;

            *store.before_insertion.lock().await =
                Some(ready(Err(StoreError::new("connection lost"))).boxed());

            assert_eq!(
                ledger
                    .append(order.id(), LIVE_ACCOUNT, OrderEventValue::Acceptance)
                    .await,
                Err(OrderLedgerError::Store(StoreError::new("connection lost"))),
            );

            timeout(
                TEST_TIMEOUT,
                append_event(
                    &ledger,
                    order.id(),
                    LIVE_ACCOUNT,
                    OrderEventValue::Acceptance,
                ),
            )
            .await
            .unwrap();

            assert_eq!(
                stored_values(&store, order.id()).await,
                [OrderEventValue::Acceptance],
            );
        }

        #[tokio::test]
        async fn publish_event_stored_on_insertion_failure() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let mut stream = ledger.stream(None, LIVE_ACCOUNT);

            *store.after_insertion.lock().await =
                Some(ready(Err(StoreError::new("connection lost"))).boxed());

            assert_eq!(
                ledger
                    .append(order.id(), LIVE_ACCOUNT, OrderEventValue::Acceptance)
                    .await,
                Err(OrderLedgerError::Store(StoreError::new("connection lost"))),
            );
            assert_eq!(
                next(&mut stream).await.unwrap().unwrap().value(),
                &OrderEventValue::Acceptance,
            );
        }

        #[tokio::test]
        async fn propagate_insertion_failure_on_sequence_read_failure() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;

            *store.after_insertion.lock().await =
                Some(ready(Err(StoreError::new("insertion failed"))).boxed());
            *store.after_sequence_read.lock().await =
                Some(ready(Err(StoreError::new("read failed"))).boxed());

            assert_eq!(
                ledger
                    .append(order.id(), LIVE_ACCOUNT, OrderEventValue::Acceptance)
                    .await,
                Err(OrderLedgerError::Store(StoreError::new("insertion failed"))),
            );
        }

        #[tokio::test]
        async fn fail_on_store_panic() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;

            *store.before_insertion.lock().await = Some(async { panic!("store panic") }.boxed());

            assert!(matches!(
                ledger
                    .append(order.id(), LIVE_ACCOUNT, OrderEventValue::Acceptance)
                    .await,
                Err(OrderLedgerError::Join(_)),
            ));

            timeout(
                TEST_TIMEOUT,
                append_event(
                    &ledger,
                    order.id(),
                    LIVE_ACCOUNT,
                    OrderEventValue::Acceptance,
                ),
            )
            .await
            .unwrap();
        }
    }

    mod stream {
        use super::*;
        use futures::future::try_join_all;

        #[tokio::test]
        async fn yield_appended_events() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let mut stream = ledger.stream(None, LIVE_ACCOUNT);
            let events = [
                append_event(
                    &ledger,
                    order.id(),
                    LIVE_ACCOUNT,
                    OrderEventValue::Acceptance,
                )
                .await,
                append_event(&ledger, order.id(), LIVE_ACCOUNT, execution("foo", 0)).await,
            ];

            for event in events {
                assert_eq!(next(&mut stream).await, Some(Ok(event)));
            }

            assert!(poll!(stream.next()).is_pending());
        }

        #[tokio::test]
        async fn start_after_latest_event_on_call() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;

            append_event(
                &ledger,
                order.id(),
                LIVE_ACCOUNT,
                OrderEventValue::Acceptance,
            )
            .await;

            let mut stream = ledger.stream(None, LIVE_ACCOUNT);
            let event = append_event(&ledger, order.id(), LIVE_ACCOUNT, execution("foo", 0)).await;

            assert_eq!(next(&mut stream).await, Some(Ok(event)));
            assert!(poll!(stream.next()).is_pending());
        }

        #[tokio::test]
        async fn start_after_latest_stored_event_on_creation() {
            let store = create_store().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let acceptance = store
                .create_order_event(order.id(), &OrderEventValue::Acceptance)
                .await
                .unwrap();
            let ledger = OrderLedger::new(store.clone()).await.unwrap();
            let mut stream = ledger.stream(None, LIVE_ACCOUNT);
            let event = append_event(&ledger, order.id(), LIVE_ACCOUNT, execution("foo", 0)).await;

            assert_eq!(next(&mut stream).await, Some(Ok(event)));
            assert_eq!(
                next(&mut ledger.stream(Some(0), LIVE_ACCOUNT)).await,
                Some(Ok(acceptance)),
            );
        }

        #[tokio::test]
        async fn yield_event_to_readers_opened_before_and_after_append() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let stream = ledger.stream(None, LIVE_ACCOUNT);
            let event = append_event(
                &ledger,
                order.id(),
                LIVE_ACCOUNT,
                OrderEventValue::Acceptance,
            )
            .await;

            for mut stream in [stream, ledger.stream(Some(0), LIVE_ACCOUNT)] {
                assert_eq!(next(&mut stream).await, Some(Ok(event.clone())));
                assert!(poll!(stream.next()).is_pending());
            }
        }

        #[tokio::test]
        async fn resume_after_given_sequence() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let acceptance = append_event(
                &ledger,
                order.id(),
                LIVE_ACCOUNT,
                OrderEventValue::Acceptance,
            )
            .await;
            let event = append_event(&ledger, order.id(), LIVE_ACCOUNT, execution("foo", 0)).await;
            let mut stream = ledger.stream(Some(acceptance.sequence()), LIVE_ACCOUNT);

            assert_eq!(next(&mut stream).await, Some(Ok(event)));
            assert!(poll!(stream.next()).is_pending());
        }

        #[tokio::test]
        async fn resume_after_latest_sequence() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let acceptance = append_event(
                &ledger,
                order.id(),
                LIVE_ACCOUNT,
                OrderEventValue::Acceptance,
            )
            .await;
            let mut stream = ledger.stream(Some(acceptance.sequence()), LIVE_ACCOUNT);

            assert!(poll!(stream.next()).is_pending());

            let event = append_event(&ledger, order.id(), LIVE_ACCOUNT, execution("foo", 0)).await;

            assert_eq!(next(&mut stream).await, Some(Ok(event)));
        }

        #[tokio::test]
        async fn resume_after_sequence_stored_before_publication() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let (gate, entrance, release) = create_gate();

            *store.after_insertion.lock().await = Some(gate);

            let mut append = ledger
                .append(order.id(), LIVE_ACCOUNT, OrderEventValue::Acceptance)
                .boxed();

            assert!(poll!(&mut append).is_pending());

            entrance.await.unwrap();

            let mut stream = ledger.stream(
                store.latest_order_event_sequence().await.unwrap(),
                LIVE_ACCOUNT,
            );

            assert!(poll!(stream.next()).is_pending());

            release.send(()).unwrap();
            append.await.unwrap();

            let event = append_event(&ledger, order.id(), LIVE_ACCOUNT, execution("foo", 0)).await;

            assert_eq!(next(&mut stream).await, Some(Ok(event)));
        }

        #[tokio::test]
        async fn yield_event_appended_during_read() {
            let (ledger, store) = create_ledger().await;
            let ledger = Arc::new(ledger);
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let other = create_order(&store, PAPER_ACCOUNT).await;
            let mut stream = ledger.stream(None, LIVE_ACCOUNT);

            *store.after_event_read.lock().await = Some({
                let ledger = ledger.clone();
                let order_id = order.id();

                async move {
                    ledger
                        .append(order_id, LIVE_ACCOUNT, OrderEventValue::Acceptance)
                        .await
                        .unwrap();

                    Ok(())
                }
                .boxed()
            });

            append_event(
                &ledger,
                other.id(),
                PAPER_ACCOUNT,
                OrderEventValue::Acceptance,
            )
            .await;

            let event = next(&mut stream).await.unwrap().unwrap();

            assert_eq!(
                store
                    .order_ledger(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                [event],
            );
        }

        #[tokio::test]
        async fn read_events_in_pages() {
            let store = create_store().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let events = futures::stream::iter(0..=PAGE_SIZE)
                .then(|index| {
                    let store = &store;
                    let order = &order;

                    async move {
                        store
                            .create_order_event(order.id(), &execution(&index.to_string(), 0))
                            .await
                            .unwrap()
                    }
                })
                .collect::<Vec<_>>()
                .await;
            let ledger = OrderLedger::new(store.clone()).await.unwrap();
            let mut stream = ledger.stream(Some(0), LIVE_ACCOUNT);

            assert_eq!(
                timeout(
                    TEST_TIMEOUT,
                    stream.by_ref().take(events.len()).try_collect::<Vec<_>>(),
                )
                .await
                .unwrap()
                .unwrap(),
                events,
            );
            assert!(poll!(stream.next()).is_pending());
            assert_eq!(
                *store.event_reads.lock().await,
                [
                    (0, PAGE_SIZE),
                    (events[PAGE_SIZE - 1].sequence(), PAGE_SIZE),
                ],
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn yield_concurrent_appends_once_in_order() {
            let (ledger, store) = create_ledger().await;
            let ledger = Arc::new(ledger);
            let accounts = [LIVE_ACCOUNT, PAPER_ACCOUNT];
            let order_count = 2;
            let event_count = 20;
            let orders = futures::stream::iter(accounts)
                .flat_map(|account| futures::stream::repeat(account).take(order_count))
                .then(|account| create_order(&store, account).map(move |order| (order, account)))
                .collect::<Vec<_>>()
                .await;
            let readers = accounts.map(|account| {
                spawn(timeout(
                    TEST_TIMEOUT,
                    ledger
                        .stream(None, account)
                        .take(order_count * event_count)
                        .try_collect::<Vec<_>>(),
                ))
            });

            try_join_all(orders.into_iter().map(|(order, account)| {
                let ledger = ledger.clone();

                spawn(async move {
                    for index in 0..event_count {
                        ledger
                            .append(order.id(), account, execution(&index.to_string(), 0))
                            .await
                            .unwrap();
                    }
                })
            }))
            .await
            .unwrap();

            for (reader, account) in readers.into_iter().zip(accounts) {
                assert_eq!(
                    reader.await.unwrap().unwrap().unwrap(),
                    store
                        .order_events_after(0, account, accounts.len() * order_count * event_count)
                        .await
                        .unwrap(),
                );
            }
        }

        #[tokio::test]
        async fn skip_events_of_other_account() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let other = create_order(&store, PAPER_ACCOUNT).await;
            let mut stream = ledger.stream(None, LIVE_ACCOUNT);
            let (read_sender, read_receiver) = oneshot::channel();

            *store.after_event_read.lock().await = Some(
                async move {
                    read_sender.send(()).unwrap();

                    Ok(())
                }
                .boxed(),
            );

            let (event, (other_event, expected_event)) = join!(next(&mut stream), async {
                let other_event = append_event(
                    &ledger,
                    other.id(),
                    PAPER_ACCOUNT,
                    OrderEventValue::Acceptance,
                )
                .await;

                read_receiver.await.unwrap();

                (
                    other_event,
                    append_event(
                        &ledger,
                        order.id(),
                        LIVE_ACCOUNT,
                        OrderEventValue::Acceptance,
                    )
                    .await,
                )
            });

            assert_eq!(event, Some(Ok(expected_event)));
            assert_eq!(
                *store.event_reads.lock().await,
                [(0, PAGE_SIZE), (other_event.sequence(), PAGE_SIZE)],
            );
        }

        #[tokio::test]
        async fn skip_read_after_short_page() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let other = create_order(&store, PAPER_ACCOUNT).await;
            let mut stream = ledger.stream(None, LIVE_ACCOUNT);
            let event = append_event(
                &ledger,
                order.id(),
                LIVE_ACCOUNT,
                OrderEventValue::Acceptance,
            )
            .await;

            append_event(
                &ledger,
                other.id(),
                PAPER_ACCOUNT,
                OrderEventValue::Acceptance,
            )
            .await;

            assert_eq!(next(&mut stream).await, Some(Ok(event)));
            assert!(poll!(stream.next()).is_pending());
            assert_eq!(*store.event_reads.lock().await, [(0, PAGE_SIZE)]);
        }

        #[tokio::test]
        async fn release_store_on_drop() {
            let (ledger, store) = create_ledger().await;
            let count = Arc::strong_count(&store);
            let mut stream = ledger.stream(None, LIVE_ACCOUNT);

            assert!(poll!(stream.next()).is_pending());
            assert!(Arc::strong_count(&store) > count);

            drop(stream);

            assert_eq!(Arc::strong_count(&store), count);
        }

        #[tokio::test]
        async fn reject_sequence_after_latest_stored_event() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let event = append_event(
                &ledger,
                order.id(),
                LIVE_ACCOUNT,
                OrderEventValue::Acceptance,
            )
            .await;
            let mut stream = ledger.stream(Some(event.sequence() + 1), LIVE_ACCOUNT);

            assert_eq!(
                next(&mut stream).await,
                Some(Err(OrderLedgerError::InvalidSequence(event.sequence() + 1))),
            );
            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn end_on_ledger_drop() {
            let (ledger, _) = create_ledger().await;
            let mut stream = ledger.stream(None, LIVE_ACCOUNT);

            assert!(poll!(stream.next()).is_pending());

            drop(ledger);

            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn yield_appended_events_before_end_on_ledger_drop() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let mut stream = ledger.stream(None, LIVE_ACCOUNT);
            let event = append_event(
                &ledger,
                order.id(),
                LIVE_ACCOUNT,
                OrderEventValue::Acceptance,
            )
            .await;

            drop(ledger);

            assert_eq!(next(&mut stream).await, Some(Ok(event)));
            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn yield_event_in_insertion_before_end_on_ledger_drop() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let mut stream = ledger.stream(None, LIVE_ACCOUNT);
            let (gate, entrance, release) = create_gate();

            *store.before_insertion.lock().await = Some(gate);

            let mut append = ledger
                .append(order.id(), LIVE_ACCOUNT, OrderEventValue::Acceptance)
                .boxed();

            assert!(poll!(&mut append).is_pending());

            drop(append);
            entrance.await.unwrap();
            drop(ledger);

            assert!(poll!(stream.next()).is_pending());

            release.send(()).unwrap();

            assert_eq!(
                next(&mut stream).await.unwrap().unwrap().value(),
                &OrderEventValue::Acceptance,
            );
            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn end_with_error_on_store_failure() {
            let (ledger, store) = create_ledger().await;
            let order = create_order(&store, LIVE_ACCOUNT).await;
            let mut stream = ledger.stream(None, LIVE_ACCOUNT);

            *store.after_event_read.lock().await =
                Some(ready(Err(StoreError::new("connection lost"))).boxed());
            append_event(
                &ledger,
                order.id(),
                LIVE_ACCOUNT,
                OrderEventValue::Acceptance,
            )
            .await;

            assert_eq!(
                next(&mut stream).await,
                Some(Err(OrderLedgerError::Store(StoreError::new(
                    "connection lost"
                )))),
            );
            assert_eq!(next(&mut stream).await, None);
        }

        #[tokio::test]
        async fn end_with_error_on_store_failure_in_sequence_check() {
            let (ledger, store) = create_ledger().await;
            let mut stream = ledger.stream(Some(1), LIVE_ACCOUNT);

            *store.after_sequence_read.lock().await =
                Some(ready(Err(StoreError::new("connection lost"))).boxed());

            assert_eq!(
                next(&mut stream).await,
                Some(Err(OrderLedgerError::Store(StoreError::new(
                    "connection lost"
                )))),
            );
            assert_eq!(next(&mut stream).await, None);
        }
    }
}
