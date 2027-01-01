macro_rules! trade_store_tests {
    ($create_stores:expr) => {
        use crate::{
            contract_store::ContractStore,
            test::{LIVE_ACCOUNT, PAPER_ACCOUNT},
            trade_store::TradeStore,
        };
        use jiff::Timestamp;
        use piccat_core::{
            ContractValue, Currency, OrderFulfillment, OrderSide, OrderType, OrderValue,
            TimeInForce,
        };
        use rust_decimal::Decimal;
        use uuid::Uuid;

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
    };
}

pub(crate) use trade_store_tests;
