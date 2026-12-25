macro_rules! price_tick_store_tests {
    ($create_stores:expr) => {
        use crate::{contract_store::ContractStore, price_tick_store::PriceTickStore};
        use jiff::Timestamp;
        use piccat_core::{ContractValue, Currency, SecurityType, Tick, TickType};
        use rust_decimal::Decimal;

        const fn time(seconds: i64) -> Timestamp {
            Timestamp::constant(seconds, 0)
        }

        #[tokio::test]
        async fn create_and_get_latest() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            store
                .create(
                    contract_id,
                    &[Tick::new(TickType::Close, Decimal::new(150, 0), time(1))],
                )
                .await
                .unwrap();

            let result = store.latest(contract_id, time(0)).await.unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].r#type(), TickType::Close);
            assert_eq!(result[0].value(), Decimal::new(150, 0));
        }

        #[tokio::test]
        async fn accept_vwap_tick() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            store
                .create(
                    contract_id,
                    &[Tick::new(TickType::Vwap, Decimal::new(150, 0), time(1))],
                )
                .await
                .unwrap();

            let result = store
                .history(contract_id, time(0), &[TickType::Vwap])
                .await
                .unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].r#type(), TickType::Vwap);
        }

        #[tokio::test]
        async fn create_many_and_get_latest() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            store
                .create(
                    contract_id,
                    &[
                        Tick::new(TickType::Close, Decimal::new(150, 0), time(1)),
                        Tick::new(TickType::Open, Decimal::new(140, 0), time(1)),
                    ],
                )
                .await
                .unwrap();

            let result = store.latest(contract_id, time(0)).await.unwrap();

            assert_eq!(result.len(), 2);
        }

        #[tokio::test]
        async fn overwrite_duplicate_tick() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            store
                .create(
                    contract_id,
                    &[Tick::new(TickType::Last, Decimal::new(150, 0), time(1))],
                )
                .await
                .unwrap();
            store
                .create(
                    contract_id,
                    &[Tick::new(TickType::Last, Decimal::new(151, 0), time(1))],
                )
                .await
                .unwrap();

            let result = store
                .history(contract_id, time(0), &[TickType::Last])
                .await
                .unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value(), Decimal::new(151, 0));
        }

        #[tokio::test]
        async fn return_latest_tick_per_type() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            store
                .create(
                    contract_id,
                    &[
                        Tick::new(TickType::Close, Decimal::new(100, 0), time(1)),
                        Tick::new(TickType::Close, Decimal::new(200, 0), time(2)),
                    ],
                )
                .await
                .unwrap();

            let result = store.latest(contract_id, time(0)).await.unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value(), Decimal::new(200, 0));
        }

        #[tokio::test]
        async fn filter_by_contract() {
            let (contract_store, store) = $create_stores;
            let first = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();
            let second = contract_store
                .create(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            store
                .create(
                    first,
                    &[Tick::new(TickType::Close, Decimal::new(150, 0), time(1))],
                )
                .await
                .unwrap();
            store
                .create(
                    second,
                    &[Tick::new(TickType::Close, Decimal::new(200, 0), time(1))],
                )
                .await
                .unwrap();

            let result = store.latest(first, time(0)).await.unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value(), Decimal::new(150, 0));
        }

        #[tokio::test]
        async fn return_empty_for_unknown_contract() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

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
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            store
                .create(
                    contract_id,
                    &[
                        Tick::new(TickType::Close, Decimal::new(100, 0), time(1)),
                        Tick::new(TickType::Close, Decimal::new(200, 0), time(3)),
                    ],
                )
                .await
                .unwrap();

            let result = store.latest(contract_id, time(2)).await.unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value(), Decimal::new(200, 0));
        }

        #[tokio::test]
        async fn return_history_in_chronological_order() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            store
                .create(
                    contract_id,
                    &[
                        Tick::new(TickType::Close, Decimal::new(200, 0), time(2)),
                        Tick::new(TickType::Close, Decimal::new(100, 0), time(1)),
                        Tick::new(TickType::Close, Decimal::new(300, 0), time(3)),
                    ],
                )
                .await
                .unwrap();

            let result = store
                .history(contract_id, time(0), &[TickType::Close])
                .await
                .unwrap();

            assert_eq!(result.len(), 3);
            assert_eq!(result[0].value(), Decimal::new(100, 0));
            assert_eq!(result[1].value(), Decimal::new(200, 0));
            assert_eq!(result[2].value(), Decimal::new(300, 0));
        }

        #[tokio::test]
        async fn exclude_history_before_since() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            store
                .create(
                    contract_id,
                    &[
                        Tick::new(TickType::Close, Decimal::new(100, 0), time(1)),
                        Tick::new(TickType::Close, Decimal::new(200, 0), time(3)),
                    ],
                )
                .await
                .unwrap();

            let result = store
                .history(contract_id, time(2), &[TickType::Close])
                .await
                .unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value(), Decimal::new(200, 0));
        }

        #[tokio::test]
        async fn filter_history_by_contract() {
            let (contract_store, store) = $create_stores;
            let first = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();
            let second = contract_store
                .create(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            store
                .create(
                    first,
                    &[Tick::new(TickType::Close, Decimal::new(150, 0), time(1))],
                )
                .await
                .unwrap();
            store
                .create(
                    second,
                    &[Tick::new(TickType::Close, Decimal::new(200, 0), time(1))],
                )
                .await
                .unwrap();

            let result = store
                .history(first, time(0), &[TickType::Close])
                .await
                .unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value(), Decimal::new(150, 0));
        }

        #[tokio::test]
        async fn filter_history_by_tick_type() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            store
                .create(
                    contract_id,
                    &[
                        Tick::new(TickType::Close, Decimal::new(100, 0), time(1)),
                        Tick::new(TickType::Open, Decimal::new(200, 0), time(2)),
                        Tick::new(TickType::Close, Decimal::new(300, 0), time(3)),
                    ],
                )
                .await
                .unwrap();

            let result = store
                .history(contract_id, time(0), &[TickType::Close])
                .await
                .unwrap();

            assert_eq!(result.len(), 2);
            assert!(result.iter().all(|tick| tick.r#type() == TickType::Close),);
        }

        #[tokio::test]
        async fn return_empty_history_for_no_tick_types() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            store
                .create(
                    contract_id,
                    &[Tick::new(TickType::Close, Decimal::new(100, 0), time(1))],
                )
                .await
                .unwrap();

            assert!(
                store
                    .history(contract_id, time(0), &[])
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn return_empty_history_for_unknown_contract() {
            let (contract_store, store) = $create_stores;
            let contract_id = contract_store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            assert!(
                store
                    .history(contract_id, time(0), &[TickType::Close])
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    };
}

pub(crate) use price_tick_store_tests;
