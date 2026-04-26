macro_rules! trade_store_tests {
    ($create_stores:expr) => {
        use crate::{
            BrokerKind, ContractStore, ContractValue, Currency, ExternalOrder, OrderFulfillment,
            OrderSide, OrderType, OrderValue, TimeInForce, TradeStore,
        };
        use chrono::Utc;
        use rust_decimal::Decimal;
        use serde_json::json;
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
                .unwrap()
                .id();

            let before = Utc::now();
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
                    false,
                )
                .await
                .unwrap();

            assert_eq!(order.contract_id(), contract_id);
            assert_eq!(order.side(), OrderSide::Buy);
            assert_eq!(order.quantity(), Decimal::new(10, 0));
            assert_eq!(order.time_in_force(), TimeInForce::FillOrKill);
            assert!(!order.paper());

            let orders = store.orders(before, Utc::now()).await.unwrap();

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
                .unwrap()
                .id();

            let before = Utc::now();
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
                    true,
                )
                .await
                .unwrap();

            assert!(order.paper());

            let orders = store.orders(before, Utc::now()).await.unwrap();

            assert!(
                orders
                    .iter()
                    .any(|other| other.id() == order.id() && other.paper())
            );
        }

        #[tokio::test]
        async fn query_paper_order_result() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .id();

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
                    true,
                )
                .await
                .unwrap();

            store
                .update_order_result(
                    order.id(),
                    &Ok(OrderFulfillment::new(Decimal::new(15050, 2))),
                )
                .await
                .unwrap();

            let (queried, _) = store.order_result(order.id()).await.unwrap().unwrap();

            assert!(queried.paper());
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
                .unwrap()
                .id();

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
                    false,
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
                .unwrap()
                .id();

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
                    false,
                )
                .await
                .unwrap();

            store
                .update_order_result(
                    order.id(),
                    &Ok(OrderFulfillment::new(Decimal::new(15050, 2))),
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
                .unwrap()
                .id();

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
                    false,
                )
                .await
                .unwrap();

            store
                .update_order_result(order.id(), &Err("broker error".into()))
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn query_order_results_with_fulfillment() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .id();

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
                    false,
                )
                .await
                .unwrap();

            let before = Utc::now();

            store
                .update_order_result(
                    order.id(),
                    &Ok(OrderFulfillment::new(Decimal::new(15050, 2))),
                )
                .await
                .unwrap();

            let results = store.order_results(before, Utc::now()).await.unwrap();

            assert!(results.iter().any(|(other, result)| {
                other.id() == order.id()
                    && other.time_in_force() == TimeInForce::ImmediateOrCancel
                    && result == &Ok(OrderFulfillment::new(Decimal::new(15050, 2)))
            }));
        }

        #[tokio::test]
        async fn query_order_results_with_failure() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .id();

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
                    false,
                )
                .await
                .unwrap();

            let before = Utc::now();

            store
                .update_order_result(order.id(), &Err("insufficient funds".into()))
                .await
                .unwrap();

            let results = store.order_results(before, Utc::now()).await.unwrap();

            assert!(results.iter().any(|(other, result)| {
                other.id() == order.id() && result == &Err("insufficient funds".into())
            }));
        }

        #[tokio::test]
        async fn query_order_result_pending() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .id();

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
                    false,
                )
                .await
                .unwrap();

            let (queried, result) = store.order_result(order.id()).await.unwrap().unwrap();

            assert_eq!(queried.id(), order.id());
            assert_eq!(result, None);
        }

        #[tokio::test]
        async fn query_order_result_fulfilled() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .id();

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
                    false,
                )
                .await
                .unwrap();
            store
                .update_order_result(
                    order.id(),
                    &Ok(OrderFulfillment::new(Decimal::new(15050, 2))),
                )
                .await
                .unwrap();

            let (_, result) = store.order_result(order.id()).await.unwrap().unwrap();

            assert_eq!(
                result,
                Some(Ok(OrderFulfillment::new(Decimal::new(15050, 2)))),
            );
        }

        #[tokio::test]
        async fn query_order_result_not_found() {
            let (_contract_store, store) = $create_stores;

            assert!(store.order_result(Uuid::now_v7()).await.unwrap().is_none());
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
                .unwrap()
                .id();

            let before = Utc::now();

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
                    false,
                )
                .await
                .unwrap();

            let orders = store.orders(before, Utc::now()).await.unwrap();

            assert!(
                orders
                    .iter()
                    .any(|other| other.id() == order.id() && other.side() == OrderSide::Sell)
            );
        }

        #[tokio::test]
        async fn record_and_query_external_order() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .id();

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
                    false,
                )
                .await
                .unwrap();

            let external_order =
                ExternalOrder::new("ext-1".into(), json!({ "perm_id": 7 }));

            store
                .create_external_order(
                    order.id(),
                    BrokerKind::InteractiveBrokers,
                    &external_order,
                )
                .await
                .unwrap();

            assert_eq!(
                store.external_order(order.id()).await.unwrap(),
                Some((BrokerKind::InteractiveBrokers, external_order)),
            );
        }

        #[tokio::test]
        async fn query_missing_external_order() {
            let (_contract_store, store) = $create_stores;

            assert_eq!(store.external_order(Uuid::now_v7()).await.unwrap(), None);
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
                .unwrap()
                .id();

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
                    false,
                )
                .await
                .unwrap();

            let (queried, _) = store.order_result(order.id()).await.unwrap().unwrap();

            assert_eq!(queried.time_in_force(), TimeInForce::Day);
        }
    };
}

pub(crate) use trade_store_tests;
