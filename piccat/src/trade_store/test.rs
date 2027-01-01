macro_rules! trade_store_tests {
    ($create_stores:expr, $build_stores:expr) => {
        use crate::{
            AccountId,
            contract_store::ContractStore,
            test::{LIVE_ACCOUNT, PAPER_ACCOUNT, sample_time},
            trade_store::TradeStore,
        };
        use alloc::{collections::BTreeSet, sync::Arc};
        use core::time::Duration;
        use futures::{StreamExt, future::try_join_all, stream};
        use jiff::Timestamp;
        use piccat_core::{
            ContractId, ContractValue, Currency, Execution, ExecutionCommission, Money, Order,
            OrderEvent, OrderEventValue, OrderFulfillment, OrderSide, OrderType, OrderValue,
            StubTimer, TimeInForce,
        };
        use rust_decimal::Decimal;
        use uuid::Uuid;

        fn time(hours: u64) -> Timestamp {
            sample_time() + Duration::from_hours(hours)
        }

        fn execution(id: &str, revision: u32) -> OrderEventValue {
            OrderEventValue::Execution(Execution::new(
                id.into(),
                revision,
                Decimal::new(15025, 2),
                Decimal::new(40, 0),
                sample_time(),
            ))
        }

        fn commission(execution_id: &str, revision: u32) -> OrderEventValue {
            OrderEventValue::Commission(ExecutionCommission::new(
                execution_id.into(),
                revision,
                Money::new(Decimal::new(125, 2), Currency::Usd),
            ))
        }

        async fn create_contract(store: &impl ContractStore) -> ContractId {
            store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
        }

        async fn create_order(
            store: &impl TradeStore,
            contract_id: ContractId,
            account: AccountId,
        ) -> Order {
            store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(100, 0),
                        TimeInForce::Day,
                    ),
                    "strong earnings momentum",
                    account,
                )
                .await
                .unwrap()
        }

        async fn create_order_events(
            store: &impl TradeStore,
            events: impl IntoIterator<Item = (Uuid, OrderEventValue)>,
        ) -> Vec<OrderEvent> {
            stream::iter(events)
                .then(async |(order_id, event)| {
                    store.create_order_event(order_id, &event).await.unwrap()
                })
                .collect()
                .await
        }

        #[tokio::test]
        async fn create_and_query_order() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let before = Timestamp::now();
            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert_eq!(order.contract_id(), contract_id);
            assert_eq!(order.side(), OrderSide::Buy);
            assert_eq!(order.quantity(), Decimal::new(10, 0));
            assert_eq!(order.time_in_force(), TimeInForce::FillOrKill);

            let orders = store
                .orders(before, Timestamp::now(), LIVE_ACCOUNT)
                .await
                .unwrap();

            assert!(orders.iter().any(|other| other.id() == order.id()));
        }

        #[tokio::test]
        async fn create_paper_order() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let before = Timestamp::now();
            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    PAPER_ACCOUNT,
                )
                .await
                .unwrap();

            let orders = store
                .orders(before, Timestamp::now(), PAPER_ACCOUNT)
                .await
                .unwrap();

            assert!(orders.iter().any(|other| other.id() == order.id()));
        }

        #[tokio::test]
        async fn filter_orders_by_account() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order_value = OrderValue::new(
                contract_id,
                OrderSide::Buy,
                OrderType::Market,
                Decimal::new(10, 0),
                TimeInForce::FillOrKill,
            );

            let before = Timestamp::now();
            let live_order = store
                .create_order(&order_value, "live momentum", LIVE_ACCOUNT)
                .await
                .unwrap();
            let paper_order = store
                .create_order(&order_value, "paper momentum", PAPER_ACCOUNT)
                .await
                .unwrap();

            let live_orders = store
                .orders(before, Timestamp::now(), LIVE_ACCOUNT)
                .await
                .unwrap();

            assert!(
                live_orders
                    .iter()
                    .any(|order| order.id() == live_order.id())
            );
            assert!(
                !live_orders
                    .iter()
                    .any(|order| order.id() == paper_order.id())
            );
        }

        #[tokio::test]
        async fn query_paper_order_outcome() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    PAPER_ACCOUNT,
                )
                .await
                .unwrap();

            store
                .update_order_outcome(
                    order.id(),
                    &Ok(OrderFulfillment::new(
                        Decimal::new(15050, 2),
                        Decimal::new(10, 0),
                        Decimal::new(125, 2),
                        Currency::Usd,
                    )),
                )
                .await
                .unwrap();

            let (queried, _) = store
                .order_outcome(order.id(), PAPER_ACCOUNT)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(queried.id(), order.id());
        }

        #[tokio::test]
        async fn create_limit_order() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Sell,
                        OrderType::Limit {
                            price: Decimal::new(200, 0),
                        },
                        Decimal::new(5, 0),
                        TimeInForce::Day,
                    ),
                    "valuation stretched beyond fair value",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert_eq!(order.side(), OrderSide::Sell);
            assert_eq!(
                order.r#type(),
                OrderType::Limit {
                    price: Decimal::new(200, 0)
                }
            );
            assert_eq!(order.time_in_force(), TimeInForce::Day);
        }

        #[tokio::test]
        async fn create_and_fulfill_order() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            store
                .update_order_outcome(
                    order.id(),
                    &Ok(OrderFulfillment::new(
                        Decimal::new(15050, 2),
                        Decimal::new(10, 0),
                        Decimal::new(125, 2),
                        Currency::Usd,
                    )),
                )
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn create_and_fail_order() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            store
                .update_order_outcome(order.id(), &Err("broker error".into()))
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn query_order_outcomes_with_fulfillment() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(150, 0),
                        },
                        Decimal::new(10, 0),
                        TimeInForce::ImmediateOrCancel,
                    ),
                    "strong earnings momentum",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            let before = Timestamp::now();

            store
                .update_order_outcome(
                    order.id(),
                    &Ok(OrderFulfillment::new(
                        Decimal::new(15050, 2),
                        Decimal::new(10, 0),
                        Decimal::new(125, 2),
                        Currency::Usd,
                    )),
                )
                .await
                .unwrap();

            let outcomes = store
                .order_outcomes(before, Timestamp::now(), LIVE_ACCOUNT)
                .await
                .unwrap();

            assert!(outcomes.iter().any(|(other, outcome)| {
                other.id() == order.id()
                    && other.time_in_force() == TimeInForce::ImmediateOrCancel
                    && outcome
                        == &Ok(OrderFulfillment::new(
                            Decimal::new(15050, 2),
                            Decimal::new(10, 0),
                            Decimal::new(125, 2),
                            Currency::Usd,
                        ))
            }));
        }

        #[tokio::test]
        async fn query_order_outcomes_with_failure() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            let before = Timestamp::now();

            store
                .update_order_outcome(order.id(), &Err("insufficient funds".into()))
                .await
                .unwrap();

            let outcomes = store
                .order_outcomes(before, Timestamp::now(), LIVE_ACCOUNT)
                .await
                .unwrap();

            assert!(outcomes.iter().any(|(other, outcome)| {
                other.id() == order.id() && outcome == &Err("insufficient funds".into())
            }));
        }

        #[tokio::test]
        async fn query_order_outcomes_until_maximum_time() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            let before = Timestamp::now();

            store
                .update_order_outcome(order.id(), &Err("insufficient funds".into()))
                .await
                .unwrap();

            let outcomes = store
                .order_outcomes(before, Timestamp::MAX, LIVE_ACCOUNT)
                .await
                .unwrap();

            assert!(outcomes.iter().any(|(other, outcome)| {
                other.id() == order.id() && outcome == &Err("insufficient funds".into())
            }));
        }

        #[tokio::test]
        async fn update_order_fulfillment_replaces_existing() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert!(
                store
                    .update_order_outcome(
                        order.id(),
                        &Ok(OrderFulfillment::new(
                            Decimal::new(15050, 2),
                            Decimal::new(10, 0),
                            Decimal::new(125, 2),
                            Currency::Usd,
                        )),
                    )
                    .await
                    .unwrap(),
            );
            assert!(
                !store
                    .update_order_outcome(
                        order.id(),
                        &Ok(OrderFulfillment::new(
                            Decimal::new(15100, 2),
                            Decimal::new(10, 0),
                            Decimal::new(150, 2),
                            Currency::Usd,
                        )),
                    )
                    .await
                    .unwrap(),
            );

            let (_, outcome) = store
                .order_outcome(order.id(), LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(
                outcome,
                Some(Ok(OrderFulfillment::new(
                    Decimal::new(15100, 2),
                    Decimal::new(10, 0),
                    Decimal::new(150, 2),
                    Currency::Usd,
                ))),
            );
        }

        #[tokio::test]
        async fn update_order_failure_replaces_existing() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert!(
                store
                    .update_order_outcome(order.id(), &Err("transient outage".into()))
                    .await
                    .unwrap(),
            );
            assert!(
                !store
                    .update_order_outcome(order.id(), &Err("insufficient funds".into()))
                    .await
                    .unwrap(),
            );

            let (_, outcome) = store
                .order_outcome(order.id(), LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(outcome, Some(Err("insufficient funds".into())));
        }

        #[tokio::test]
        async fn report_fulfillment_and_failure_independently_for_same_order() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(150, 0),
                        },
                        Decimal::new(10, 0),
                        TimeInForce::Day,
                    ),
                    "rebuilding a long-term core position",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert!(
                store
                    .update_order_outcome(
                        order.id(),
                        &Ok(OrderFulfillment::new(
                            Decimal::new(15000, 2),
                            Decimal::new(5, 0),
                            Decimal::new(50, 2),
                            Currency::Usd,
                        )),
                    )
                    .await
                    .unwrap(),
            );
            assert!(
                store
                    .update_order_outcome(order.id(), &Err("cancelled remainder".into()))
                    .await
                    .unwrap(),
            );

            let (_, outcome) = store
                .order_outcome(order.id(), LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(
                outcome,
                Some(Ok(OrderFulfillment::new(
                    Decimal::new(15000, 2),
                    Decimal::new(5, 0),
                    Decimal::new(50, 2),
                    Currency::Usd,
                ))),
            );
        }

        #[tokio::test]
        async fn query_order_outcome_pending() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            let (queried, outcome) = store
                .order_outcome(order.id(), LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(queried.id(), order.id());
            assert_eq!(outcome, None);
        }

        #[tokio::test]
        async fn query_order_outcome_fulfilled() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();
            store
                .update_order_outcome(
                    order.id(),
                    &Ok(OrderFulfillment::new(
                        Decimal::new(15050, 2),
                        Decimal::new(10, 0),
                        Decimal::new(125, 2),
                        Currency::Usd,
                    )),
                )
                .await
                .unwrap();

            let (_, outcome) = store
                .order_outcome(order.id(), LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(
                outcome,
                Some(Ok(OrderFulfillment::new(
                    Decimal::new(15050, 2),
                    Decimal::new(10, 0),
                    Decimal::new(125, 2),
                    Currency::Usd,
                ))),
            );
        }

        #[tokio::test]
        async fn query_order_outcome_not_found() {
            let (_contract_store, store) = $create_stores;

            assert!(
                store
                    .order_outcome(Uuid::now_v7(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn query_order_outcome_by_account() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            assert_eq!(
                store
                    .order_outcome(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .0
                    .id(),
                order.id(),
            );
            assert!(
                store
                    .order_outcome(order.id(), PAPER_ACCOUNT)
                    .await
                    .unwrap()
                    .is_none(),
            );
        }

        #[tokio::test]
        async fn query_orders_includes_sell_side() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let before = Timestamp::now();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Sell,
                        OrderType::Market,
                        Decimal::new(3, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "taking profit after recent rally",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            let orders = store
                .orders(before, Timestamp::now(), LIVE_ACCOUNT)
                .await
                .unwrap();

            assert!(
                orders
                    .iter()
                    .any(|other| other.id() == order.id() && other.side() == OrderSide::Sell)
            );
        }

        #[tokio::test]
        async fn round_trip_day_time_in_force() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Limit {
                            price: Decimal::new(150, 0),
                        },
                        Decimal::new(1, 0),
                        TimeInForce::Day,
                    ),
                    "rebuilding a long-term core position after drawdown",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();

            let (queried, _) = store
                .order_outcome(order.id(), LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(queried.time_in_force(), TimeInForce::Day);
        }

        #[tokio::test]
        async fn create_and_query_order_events() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;

            for value in [
                OrderEventValue::Acceptance,
                execution("foo", 0),
                commission("foo", 0),
                OrderEventValue::Cancellation {
                    reason: "order cancelled".into(),
                },
                OrderEventValue::Rejection {
                    reason: "order rejected".into(),
                },
            ] {
                let event = store.create_order_event(order.id(), &value).await.unwrap();

                assert_eq!(event.order_id(), order.id());
                assert_eq!(event.value(), &value);
                assert_eq!(
                    store
                        .order_ledger(order.id(), LIVE_ACCOUNT)
                        .await
                        .unwrap()
                        .unwrap()
                        .1
                        .last(),
                    Some(&event),
                );
            }
        }

        #[tokio::test]
        async fn create_order_event_at_current_time() {
            let (contract_store, store) =
                ($build_stores)(Arc::new(StubTimer::new(vec![time(1), time(2)]))).await;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;

            assert_eq!(
                store
                    .create_order_event(order.id(), &OrderEventValue::Acceptance)
                    .await
                    .unwrap()
                    .created_at(),
                time(2),
            );
        }

        #[tokio::test]
        async fn assign_increasing_sequences() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;
            let orders = [
                create_order(&store, contract_id, LIVE_ACCOUNT).await,
                create_order(&store, contract_id, PAPER_ACCOUNT).await,
                create_order(&store, contract_id, LIVE_ACCOUNT).await,
            ];

            assert_eq!(
                create_order_events(
                    &store,
                    orders.map(|order| (order.id(), OrderEventValue::Acceptance)),
                )
                .await
                .iter()
                .map(OrderEvent::sequence)
                .collect::<Vec<_>>(),
                [1, 2, 3],
            );
        }

        #[tokio::test]
        async fn create_revisions_of_execution_and_commission() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let events = create_order_events(
                &store,
                (0..2)
                    .flat_map(|revision| [execution("foo", revision), commission("foo", revision)])
                    .map(|value| (order.id(), value)),
            )
            .await;

            assert_eq!(
                store
                    .order_ledger(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                events,
            );
        }

        #[tokio::test]
        async fn create_maximum_revision_of_execution_and_commission() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let events = create_order_events(
                &store,
                [
                    (order.id(), execution("foo", u32::MAX)),
                    (order.id(), commission("foo", u32::MAX)),
                ],
            )
            .await;

            assert_eq!(
                store
                    .order_ledger(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                events,
            );
        }

        #[tokio::test]
        async fn create_negative_commission() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let events = create_order_events(
                &store,
                [(
                    order.id(),
                    OrderEventValue::Commission(ExecutionCommission::new(
                        "foo".into(),
                        0,
                        Money::new(Decimal::new(-125, 2), Currency::Usd),
                    )),
                )],
            )
            .await;

            assert_eq!(
                store
                    .order_ledger(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                events,
            );
        }

        #[tokio::test]
        async fn create_execution_and_commission_of_maximum_scale() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let value = Decimal::new(i64::MAX, 28);
            let events = create_order_events(
                &store,
                [
                    (
                        order.id(),
                        OrderEventValue::Execution(Execution::new(
                            "foo".into(),
                            0,
                            value,
                            value,
                            sample_time(),
                        )),
                    ),
                    (
                        order.id(),
                        OrderEventValue::Commission(ExecutionCommission::new(
                            "foo".into(),
                            0,
                            Money::new(value, Currency::Usd),
                        )),
                    ),
                ],
            )
            .await;

            assert_eq!(
                store
                    .order_ledger(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                events,
            );
        }

        #[tokio::test]
        async fn create_same_execution_and_commission_for_other_order() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            for _ in 0..2 {
                let order = create_order(&store, contract_id, LIVE_ACCOUNT).await;
                let events = create_order_events(
                    &store,
                    [
                        (order.id(), execution("foo", 0)),
                        (order.id(), commission("foo", 0)),
                    ],
                )
                .await;

                assert_eq!(
                    store
                        .order_ledger(order.id(), LIVE_ACCOUNT)
                        .await
                        .unwrap()
                        .unwrap()
                        .1,
                    events,
                );
            }
        }

        #[tokio::test]
        async fn create_duplicate_acceptances_cancellations_and_rejections() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let events = create_order_events(
                &store,
                [
                    OrderEventValue::Acceptance,
                    OrderEventValue::Cancellation {
                        reason: "order cancelled".into(),
                    },
                    OrderEventValue::Rejection {
                        reason: "order rejected".into(),
                    },
                ]
                .into_iter()
                .flat_map(|value| [(order.id(), value.clone()), (order.id(), value)]),
            )
            .await;

            assert_eq!(
                store
                    .order_ledger(order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                events,
            );
        }

        #[tokio::test]
        async fn create_order_events_concurrently() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let values = (0..10)
                .map(|revision| execution("foo", revision))
                .collect::<Vec<_>>();

            assert_eq!(
                try_join_all(
                    values
                        .iter()
                        .map(|value| store.create_order_event(order.id(), value)),
                )
                .await
                .unwrap()
                .iter()
                .map(OrderEvent::sequence)
                .collect::<BTreeSet<_>>(),
                (1..=10).collect(),
            );
        }

        #[tokio::test]
        async fn reject_duplicate_execution() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let event = store
                .create_order_event(order.id(), &execution("foo", 0))
                .await
                .unwrap();

            assert!(
                store
                    .create_order_event(order.id(), &execution("foo", 0))
                    .await
                    .is_err()
            );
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
        async fn reject_duplicate_commission() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let event = store
                .create_order_event(order.id(), &commission("foo", 0))
                .await
                .unwrap();

            assert!(
                store
                    .create_order_event(order.id(), &commission("foo", 0))
                    .await
                    .is_err()
            );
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
        async fn reject_order_event_for_unknown_order() {
            let (_contract_store, store) = $create_stores;

            assert!(
                store
                    .create_order_event(Uuid::now_v7(), &OrderEventValue::Acceptance)
                    .await
                    .is_err()
            );
            assert_eq!(store.latest_order_event_sequence().await.unwrap(), None);
        }

        #[tokio::test]
        async fn query_order_ledger_of_limit_order() {
            let (contract_store, store) = $create_stores;
            let order = store
                .create_order(
                    &OrderValue::new(
                        create_contract(&contract_store).await,
                        OrderSide::Sell,
                        OrderType::Limit {
                            price: Decimal::new(200, 0),
                        },
                        Decimal::new(5, 0),
                        TimeInForce::ImmediateOrCancel,
                    ),
                    "valuation stretched beyond fair value",
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap();
            let events = create_order_events(
                &store,
                [
                    (order.id(), OrderEventValue::Acceptance),
                    (order.id(), execution("foo", 0)),
                ],
            )
            .await;

            let (queried, queried_events) = store
                .order_ledger(order.id(), LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(queried.id(), order.id());
            assert_eq!(queried.side(), OrderSide::Sell);
            assert_eq!(
                queried.r#type(),
                OrderType::Limit {
                    price: Decimal::new(200, 0),
                },
            );
            assert_eq!(queried.quantity(), Decimal::new(5, 0));
            assert_eq!(queried.time_in_force(), TimeInForce::ImmediateOrCancel);
            assert_eq!(queried_events, events);
        }

        #[tokio::test]
        async fn query_order_ledger_without_events() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;

            let (queried, events) = store
                .order_ledger(order.id(), LIVE_ACCOUNT)
                .await
                .unwrap()
                .unwrap();

            assert_eq!(queried.id(), order.id());
            assert!(events.is_empty());
        }

        #[tokio::test]
        async fn query_order_ledger_not_found() {
            let (_contract_store, store) = $create_stores;

            assert!(
                store
                    .order_ledger(Uuid::now_v7(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn query_order_ledger_by_account() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;

            store
                .create_order_event(order.id(), &OrderEventValue::Acceptance)
                .await
                .unwrap();

            assert!(
                store
                    .order_ledger(order.id(), PAPER_ACCOUNT)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn exclude_events_of_other_orders_from_order_ledger() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;
            let first_order = create_order(&store, contract_id, LIVE_ACCOUNT).await;
            let second_order = create_order(&store, contract_id, LIVE_ACCOUNT).await;
            let events = create_order_events(
                &store,
                [
                    (first_order.id(), OrderEventValue::Acceptance),
                    (second_order.id(), OrderEventValue::Acceptance),
                    (first_order.id(), execution("foo", 0)),
                ],
            )
            .await;

            assert_eq!(
                store
                    .order_ledger(first_order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                [events[0].clone(), events[2].clone()],
            );
            assert_eq!(
                store
                    .order_ledger(second_order.id(), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                [events[1].clone()],
            );
        }

        #[tokio::test]
        async fn query_order_ledgers_with_event_in_time_range() {
            let (contract_store, store) = ($build_stores)(Arc::new(StubTimer::new(vec![
                time(1),
                time(2),
                time(3),
                time(4),
            ])))
            .await;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let events = create_order_events(
                &store,
                [
                    (order.id(), OrderEventValue::Acceptance),
                    (order.id(), execution("foo", 0)),
                    (order.id(), commission("foo", 0)),
                ],
            )
            .await;

            assert_eq!(
                store
                    .order_ledgers(time(3), time(3), LIVE_ACCOUNT)
                    .await
                    .unwrap(),
                [(order, events)],
            );
        }

        #[tokio::test]
        async fn query_order_ledgers_until_maximum_time() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;

            let before = Timestamp::now();
            let event = store
                .create_order_event(order.id(), &OrderEventValue::Acceptance)
                .await
                .unwrap();

            let ledgers = store
                .order_ledgers(before, Timestamp::MAX, LIVE_ACCOUNT)
                .await
                .unwrap();

            assert_eq!(ledgers.len(), 1);
            assert_eq!(ledgers[0].0.id(), order.id());
            assert_eq!(ledgers[0].1, [event]);
        }

        #[tokio::test]
        async fn exclude_order_ledgers_without_events_in_time_range() {
            let (contract_store, store) = ($build_stores)(Arc::new(StubTimer::new(vec![
                time(3),
                time(1),
                time(5),
                time(3),
            ])))
            .await;
            let contract_id = create_contract(&contract_store).await;
            let order = create_order(&store, contract_id, LIVE_ACCOUNT).await;

            create_order_events(
                &store,
                [
                    (order.id(), OrderEventValue::Acceptance),
                    (order.id(), execution("foo", 0)),
                ],
            )
            .await;

            create_order(&store, contract_id, LIVE_ACCOUNT).await;

            assert!(
                store
                    .order_ledgers(time(2), time(4), LIVE_ACCOUNT)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn sort_order_ledgers_by_order_creation_time() {
            let (contract_store, store) = ($build_stores)(Arc::new(StubTimer::new(vec![
                time(2),
                time(1),
                time(3),
                time(3),
            ])))
            .await;
            let contract_id = create_contract(&contract_store).await;
            let later_order = create_order(&store, contract_id, LIVE_ACCOUNT).await;
            let earlier_order = create_order(&store, contract_id, LIVE_ACCOUNT).await;
            let later_event = store
                .create_order_event(later_order.id(), &OrderEventValue::Acceptance)
                .await
                .unwrap();
            let earlier_event = store
                .create_order_event(earlier_order.id(), &OrderEventValue::Acceptance)
                .await
                .unwrap();

            assert_eq!(
                store
                    .order_ledgers(time(3), time(3), LIVE_ACCOUNT)
                    .await
                    .unwrap(),
                [
                    (earlier_order, vec![earlier_event]),
                    (later_order, vec![later_event]),
                ],
            );
        }

        #[tokio::test]
        async fn sort_order_ledgers_of_same_creation_time_by_id() {
            let (contract_store, store) = ($build_stores)(Arc::new(StubTimer::new(vec![
                time(1),
                time(1),
                time(2),
                time(2),
                time(2),
            ])))
            .await;
            let contract_id = create_contract(&contract_store).await;
            let first_order = create_order(&store, contract_id, LIVE_ACCOUNT).await;
            let second_order = create_order(&store, contract_id, LIVE_ACCOUNT).await;
            let events = create_order_events(
                &store,
                [
                    (second_order.id(), OrderEventValue::Acceptance),
                    (first_order.id(), OrderEventValue::Acceptance),
                    (second_order.id(), execution("foo", 0)),
                ],
            )
            .await;

            let mut ledgers = [
                (first_order, vec![events[1].clone()]),
                (second_order, vec![events[0].clone(), events[2].clone()]),
            ];

            ledgers.sort_by_key(|(order, _)| order.id());

            assert_eq!(
                store
                    .order_ledgers(time(2), time(2), LIVE_ACCOUNT)
                    .await
                    .unwrap(),
                ledgers,
            );
        }

        #[tokio::test]
        async fn filter_order_ledgers_by_account() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            let before = Timestamp::now();
            let live_order = create_order(&store, contract_id, LIVE_ACCOUNT).await;
            let paper_order = create_order(&store, contract_id, PAPER_ACCOUNT).await;
            let live_event = store
                .create_order_event(live_order.id(), &OrderEventValue::Acceptance)
                .await
                .unwrap();
            let paper_event = store
                .create_order_event(paper_order.id(), &OrderEventValue::Acceptance)
                .await
                .unwrap();

            for (account, order, event) in [
                (LIVE_ACCOUNT, live_order, live_event),
                (PAPER_ACCOUNT, paper_order, paper_event),
            ] {
                let ledgers = store
                    .order_ledgers(before, Timestamp::now(), account)
                    .await
                    .unwrap();

                assert_eq!(ledgers.len(), 1);
                assert_eq!(ledgers[0].0.id(), order.id());
                assert_eq!(ledgers[0].1, [event]);
            }
        }

        #[tokio::test]
        async fn group_interleaved_events_into_order_ledgers() {
            let (contract_store, store) =
                ($build_stores)(Arc::new(StubTimer::new((1..=9).map(time).collect()))).await;
            let contract_id = create_contract(&contract_store).await;
            let first_order = create_order(&store, contract_id, LIVE_ACCOUNT).await;
            let second_order = create_order(&store, contract_id, LIVE_ACCOUNT).await;
            let paper_order = create_order(&store, contract_id, PAPER_ACCOUNT).await;
            let events = create_order_events(
                &store,
                [
                    (second_order.id(), OrderEventValue::Acceptance),
                    (paper_order.id(), OrderEventValue::Acceptance),
                    (first_order.id(), OrderEventValue::Acceptance),
                    (second_order.id(), execution("foo", 0)),
                    (paper_order.id(), execution("foo", 0)),
                    (first_order.id(), execution("foo", 0)),
                ],
            )
            .await;

            assert_eq!(
                store
                    .order_ledgers(time(4), time(9), LIVE_ACCOUNT)
                    .await
                    .unwrap(),
                [
                    (first_order, vec![events[2].clone(), events[5].clone()]),
                    (second_order, vec![events[0].clone(), events[3].clone()]),
                ],
            );
            assert_eq!(
                store
                    .order_ledgers(time(4), time(9), PAPER_ACCOUNT)
                    .await
                    .unwrap(),
                [(paper_order, vec![events[1].clone(), events[4].clone()])],
            );
        }

        #[tokio::test]
        async fn query_order_events_after_sequence() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let events = create_order_events(
                &store,
                [
                    (order.id(), OrderEventValue::Acceptance),
                    (order.id(), execution("foo", 0)),
                    (order.id(), commission("foo", 0)),
                ],
            )
            .await;

            assert_eq!(
                store.order_events_after(0, LIVE_ACCOUNT, 10).await.unwrap(),
                events,
            );
            assert_eq!(
                store
                    .order_events_after(events[0].sequence(), LIVE_ACCOUNT, 10)
                    .await
                    .unwrap(),
                events[1..],
            );
            assert!(
                store
                    .order_events_after(events[2].sequence(), LIVE_ACCOUNT, 10)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn query_no_order_events_after_end() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let events =
                create_order_events(&store, [(order.id(), OrderEventValue::Acceptance)]).await;

            for sequence in [events[0].sequence() + 1, i64::MAX as u64] {
                assert!(
                    store
                        .order_events_after(sequence, LIVE_ACCOUNT, 10)
                        .await
                        .unwrap()
                        .is_empty()
                );
            }
        }

        #[tokio::test]
        async fn limit_order_events() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let events = create_order_events(
                &store,
                [
                    (order.id(), OrderEventValue::Acceptance),
                    (order.id(), execution("foo", 0)),
                    (order.id(), commission("foo", 0)),
                ],
            )
            .await;

            assert_eq!(
                store.order_events_after(0, LIVE_ACCOUNT, 2).await.unwrap(),
                events[..2],
            );
        }

        #[tokio::test]
        async fn limit_order_events_to_zero() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;

            create_order_events(&store, [(order.id(), OrderEventValue::Acceptance)]).await;

            assert!(
                store
                    .order_events_after(0, LIVE_ACCOUNT, 0)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn filter_order_events_by_account() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;
            let live_order = create_order(&store, contract_id, LIVE_ACCOUNT).await;
            let paper_order = create_order(&store, contract_id, PAPER_ACCOUNT).await;
            let events = create_order_events(
                &store,
                [
                    (live_order.id(), OrderEventValue::Acceptance),
                    (paper_order.id(), OrderEventValue::Acceptance),
                    (live_order.id(), execution("foo", 0)),
                ],
            )
            .await;

            assert_eq!(
                store.order_events_after(0, LIVE_ACCOUNT, 10).await.unwrap(),
                [events[0].clone(), events[2].clone()],
            );
            assert_eq!(
                store
                    .order_events_after(0, PAPER_ACCOUNT, 10)
                    .await
                    .unwrap(),
                [events[1].clone()],
            );
        }

        #[tokio::test]
        async fn query_no_order_events_after_out_of_range_sequence() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;

            create_order_events(&store, [(order.id(), OrderEventValue::Acceptance)]).await;

            assert!(
                store
                    .order_events_after(u64::MAX, LIVE_ACCOUNT, 10)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn query_order_events_with_out_of_range_limit() {
            let (contract_store, store) = $create_stores;
            let order =
                create_order(&store, create_contract(&contract_store).await, LIVE_ACCOUNT).await;
            let events = create_order_events(
                &store,
                [
                    (order.id(), OrderEventValue::Acceptance),
                    (order.id(), execution("foo", 0)),
                ],
            )
            .await;

            assert_eq!(
                store
                    .order_events_after(0, LIVE_ACCOUNT, usize::MAX)
                    .await
                    .unwrap(),
                events,
            );
        }

        #[tokio::test]
        async fn query_latest_order_event_sequence() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            for account in [LIVE_ACCOUNT, PAPER_ACCOUNT] {
                let event = store
                    .create_order_event(
                        create_order(&store, contract_id, account).await.id(),
                        &OrderEventValue::Acceptance,
                    )
                    .await
                    .unwrap();

                assert_eq!(
                    store.latest_order_event_sequence().await.unwrap(),
                    Some(event.sequence()),
                );
            }
        }

        #[tokio::test]
        async fn query_latest_order_event_sequence_without_events() {
            let (_contract_store, store) = $create_stores;

            assert_eq!(store.latest_order_event_sequence().await.unwrap(), None);
        }
    };
}

pub(crate) use trade_store_tests;
