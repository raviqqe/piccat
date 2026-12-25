macro_rules! size_tick_store_tests {
    ($create_stores:expr) => {
        use crate::{contract_store::ContractStore, size_tick_store::SizeTickStore};
        use jiff::Timestamp;
        use piccat_core::{ContractValue, Currency, SecurityType, Tick, TickType};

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
                    &[Tick::new(TickType::Volume, 1000u64, time(1))],
                )
                .await
                .unwrap();

            let result = store.latest(contract_id, time(0)).await.unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].r#type(), TickType::Volume);
            assert_eq!(result[0].value(), 1000);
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
                        Tick::new(TickType::Volume, 1000u64, time(1)),
                        Tick::new(TickType::Last, 100u64, time(1)),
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
                    &[Tick::new(TickType::Volume, 1000u64, time(1))],
                )
                .await
                .unwrap();
            store
                .create(
                    contract_id,
                    &[Tick::new(TickType::Volume, 2000u64, time(1))],
                )
                .await
                .unwrap();

            let result = store
                .history(contract_id, time(0), &[TickType::Volume])
                .await
                .unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value(), 2000);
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
                        Tick::new(TickType::Volume, 500u64, time(1)),
                        Tick::new(TickType::Volume, 1000u64, time(2)),
                    ],
                )
                .await
                .unwrap();

            let result = store.latest(contract_id, time(0)).await.unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value(), 1000);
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
                .create(first, &[Tick::new(TickType::Volume, 500u64, time(1))])
                .await
                .unwrap();
            store
                .create(second, &[Tick::new(TickType::Volume, 1000u64, time(1))])
                .await
                .unwrap();

            let result = store.latest(first, time(0)).await.unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value(), 500);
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
                        Tick::new(TickType::Volume, 500u64, time(1)),
                        Tick::new(TickType::Volume, 1000u64, time(3)),
                    ],
                )
                .await
                .unwrap();

            let result = store.latest(contract_id, time(2)).await.unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value(), 1000);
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
                        Tick::new(TickType::Volume, 1000u64, time(2)),
                        Tick::new(TickType::Volume, 500u64, time(1)),
                        Tick::new(TickType::Volume, 1500u64, time(3)),
                    ],
                )
                .await
                .unwrap();

            let result = store
                .history(contract_id, time(0), &[TickType::Volume])
                .await
                .unwrap();

            assert_eq!(result.len(), 3);
            assert_eq!(result[0].value(), 500);
            assert_eq!(result[1].value(), 1000);
            assert_eq!(result[2].value(), 1500);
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
                        Tick::new(TickType::Volume, 500u64, time(1)),
                        Tick::new(TickType::Volume, 1000u64, time(3)),
                    ],
                )
                .await
                .unwrap();

            let result = store
                .history(contract_id, time(2), &[TickType::Volume])
                .await
                .unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value(), 1000);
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
                .create(first, &[Tick::new(TickType::Volume, 500u64, time(1))])
                .await
                .unwrap();
            store
                .create(second, &[Tick::new(TickType::Volume, 1000u64, time(1))])
                .await
                .unwrap();

            let result = store
                .history(first, time(0), &[TickType::Volume])
                .await
                .unwrap();

            assert_eq!(result.len(), 1);
            assert_eq!(result[0].value(), 500);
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
                        Tick::new(TickType::Volume, 500u64, time(1)),
                        Tick::new(TickType::Last, 5u64, time(2)),
                        Tick::new(TickType::Volume, 1500u64, time(3)),
                    ],
                )
                .await
                .unwrap();

            let result = store
                .history(contract_id, time(0), &[TickType::Volume])
                .await
                .unwrap();

            assert_eq!(result.len(), 2);
            assert!(result.iter().all(|tick| tick.r#type() == TickType::Volume),);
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
                .create(contract_id, &[Tick::new(TickType::Volume, 500u64, time(1))])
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
                    .history(contract_id, time(0), &[TickType::Volume])
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    };
}

pub(crate) use size_tick_store_tests;
