macro_rules! external_order_store_tests {
    ($create_stores:expr) => {
        use crate::{contract_store::ContractStore, external_broker_client::ExternalOrder, external_order_store::ExternalOrderStore, test::{LIVE_ACCOUNT, PAPER_ACCOUNT, client_for_account}, trade_store::TradeStore};
        use piccat_core::{BrokerKind, ContractValue, Currency, OrderSide, OrderType, OrderValue, TimeInForce};
        use rust_decimal::Decimal;
        use serde_json::json;
        use uuid::Uuid;

        #[tokio::test]
        async fn record_and_query_external_order() {
            let (contract_store, trade_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = trade_store
                .create_order(
                    Uuid::now_v7(),
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "strong earnings momentum",
                    client_for_account(LIVE_ACCOUNT).id(),
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap()
                .unwrap();

            let external_order = ExternalOrder::new(
                "ext-1".into(),
                BrokerKind::InteractiveBrokers,
                json!({ "perm_id": 7 }),
            );

            store.create(order.id(), &external_order).await.unwrap();

            assert_eq!(store.get(order.id()).await.unwrap(), Some(external_order));
        }

        #[tokio::test]
        async fn query_missing_external_order() {
            let (_contract_store, _trade_store, store) = $create_stores;

            assert_eq!(store.get(Uuid::now_v7()).await.unwrap(), None);
        }

        #[tokio::test]
        async fn resolve_internal_id_by_external_id() {
            let (contract_store, trade_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = trade_store
                .create_order(
                    Uuid::now_v7(),
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "intraday momentum",
                    client_for_account(LIVE_ACCOUNT).id(),
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap()
                .unwrap();

            store
                .create(
                    order.id(),
                    &ExternalOrder::new(
                        "ext-2".into(),
                        BrokerKind::InteractiveBrokers,
                        json!({}),
                    ),
                )
                .await
                .unwrap();

            assert_eq!(
                store.resolve_id("ext-2", LIVE_ACCOUNT).await.unwrap(),
                Some(order.id()),
            );
        }

        #[tokio::test]
        async fn return_none_when_resolving_unknown_external_id() {
            let (_contract_store, _trade_store, store) = $create_stores;

            assert!(store.resolve_id("missing", LIVE_ACCOUNT).await.unwrap().is_none());
        }

        #[tokio::test]
        async fn disambiguate_resolution_by_account() {
            let (contract_store, trade_store, store) = $create_stores;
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

            let live_order = trade_store
                .create_order(
                    Uuid::now_v7(),
                    &order_value,
                    "live momentum",
                    client_for_account(LIVE_ACCOUNT).id(),
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap()
                .unwrap();
            let paper_order = trade_store
                .create_order(
                    Uuid::now_v7(),
                    &order_value,
                    "paper momentum",
                    client_for_account(PAPER_ACCOUNT).id(),
                    PAPER_ACCOUNT,
                )
                .await
                .unwrap()
                .unwrap();

            for order_id in [live_order.id(), paper_order.id()] {
                store
                    .create(
                        order_id,
                        &ExternalOrder::new(
                            "42".into(),
                            BrokerKind::InteractiveBrokers,
                            json!({}),
                        ),
                    )
                    .await
                    .unwrap();
            }

            assert_eq!(
                store.resolve_id("42", LIVE_ACCOUNT).await.unwrap(),
                Some(live_order.id()),
            );
            assert_eq!(
                store.resolve_id("42", PAPER_ACCOUNT).await.unwrap(),
                Some(paper_order.id()),
            );
        }

        #[tokio::test]
        async fn return_none_when_account_mismatches() {
            let (contract_store, trade_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            let order = trade_store
                .create_order(
                    Uuid::now_v7(),
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "live only",
                    client_for_account(LIVE_ACCOUNT).id(),
                    LIVE_ACCOUNT,
                )
                .await
                .unwrap()
                .unwrap();

            store
                .create(
                    order.id(),
                    &ExternalOrder::new("7".into(), BrokerKind::InteractiveBrokers, json!({})),
                )
                .await
                .unwrap();

            assert!(store.resolve_id("7", PAPER_ACCOUNT).await.unwrap().is_none());
        }
    };
}

pub(crate) use external_order_store_tests;
