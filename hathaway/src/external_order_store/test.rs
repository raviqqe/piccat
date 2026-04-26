macro_rules! external_order_store_tests {
    ($create_stores:expr) => {
        use crate::{
            BrokerKind, ContractStore, ContractValue, Currency, ExternalOrder, ExternalOrderStore,
            OrderSide, OrderType, OrderValue, TimeInForce, TradeStore,
        };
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
                    false,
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
    };
}

pub(crate) use external_order_store_tests;
