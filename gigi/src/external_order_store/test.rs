macro_rules! external_order_store_tests {
    ($create_stores:expr) => {
        use crate::{contract_store::ContractStore, external_broker_client::ExternalOrder, external_order_store::ExternalOrderStore, test::LIVE_ACCOUNT, trade_store::TradeStore};
        use mafty::{BrokerKind, ContractValue, Currency, OrderSide, OrderType, OrderValue, TimeInForce};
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
                .unwrap()
                .id();

            let order = trade_store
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
                .unwrap()
                .id();

            let order = trade_store
                .create_order(
                    &OrderValue::new(
                        contract_id,
                        OrderSide::Buy,
                        OrderType::Market,
                        Decimal::new(10, 0),
                        TimeInForce::FillOrKill,
                    ),
                    "intraday momentum",
                    LIVE_ACCOUNT,
                )
                .await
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
                store.resolve_id("ext-2").await.unwrap(),
                Some(order.id()),
            );
        }

        #[tokio::test]
        async fn return_none_when_resolving_unknown_external_id() {
            let (_contract_store, _trade_store, store) = $create_stores;

            assert!(store.resolve_id("missing").await.unwrap().is_none());
        }
    };
}

pub(crate) use external_order_store_tests;
