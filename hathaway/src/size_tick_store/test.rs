macro_rules! size_tick_store_tests {
    ($create_stores:expr) => {
        use crate::{
            ContractStore, ContractValue, Currency, SizeTickStore, Tick, TickType, TickValue,
        };
        use chrono::{DateTime, Utc};
        use rust_decimal::Decimal;

        fn time(seconds: i64) -> DateTime<Utc> {
            DateTime::from_timestamp(seconds, 0).unwrap()
        }

        #[tokio::test]
        async fn create_and_get_latest() {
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

            store
                .create(
                    contract_id,
                    &Tick::new(
                        TickType::Volume,
                        TickValue::Size(Decimal::new(1000, 0)),
                        time(1),
                    ),
                )
                .await
                .unwrap();

            let result = store.latest(contract_id, time(0)).await.unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].r#type(), TickType::Volume);
            assert_eq!(result[0].value().decimal(), Decimal::new(1000, 0));
        }

        #[tokio::test]
        async fn return_latest_tick_per_type() {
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

            store
                .create(
                    contract_id,
                    &Tick::new(
                        TickType::Volume,
                        TickValue::Size(Decimal::new(500, 0)),
                        time(1),
                    ),
                )
                .await
                .unwrap();
            store
                .create(
                    contract_id,
                    &Tick::new(
                        TickType::Volume,
                        TickValue::Size(Decimal::new(1000, 0)),
                        time(2),
                    ),
                )
                .await
                .unwrap();

            let result = store.latest(contract_id, time(0)).await.unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value().decimal(), Decimal::new(1000, 0));
        }

        #[tokio::test]
        async fn filter_by_contract() {
            let (contract_store, store) = $create_stores;
            let first = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .id();
            let second = contract_store
                .create(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .id();

            store
                .create(
                    first,
                    &Tick::new(
                        TickType::Volume,
                        TickValue::Size(Decimal::new(500, 0)),
                        time(1),
                    ),
                )
                .await
                .unwrap();
            store
                .create(
                    second,
                    &Tick::new(
                        TickType::Volume,
                        TickValue::Size(Decimal::new(1000, 0)),
                        time(1),
                    ),
                )
                .await
                .unwrap();

            let result = store.latest(first, time(0)).await.unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value().decimal(), Decimal::new(500, 0));
        }

        #[tokio::test]
        async fn return_empty_for_unknown_contract() {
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

            assert!(store.latest(contract_id, time(0)).await.unwrap().is_empty());
        }

        #[tokio::test]
        async fn exclude_ticks_before_since() {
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

            store
                .create(
                    contract_id,
                    &Tick::new(
                        TickType::Volume,
                        TickValue::Size(Decimal::new(500, 0)),
                        time(1),
                    ),
                )
                .await
                .unwrap();
            store
                .create(
                    contract_id,
                    &Tick::new(
                        TickType::Volume,
                        TickValue::Size(Decimal::new(1000, 0)),
                        time(3),
                    ),
                )
                .await
                .unwrap();

            let result = store.latest(contract_id, time(2)).await.unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value().decimal(), Decimal::new(1000, 0));
        }
    };
}

pub(crate) use size_tick_store_tests;
