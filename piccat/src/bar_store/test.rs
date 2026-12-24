macro_rules! bar_store_tests {
    ($create_stores:expr) => {
        use crate::{bar_store::BarStore, contract_store::ContractStore};
        use core::time::Duration;
        use jiff::Timestamp;
        use piccat_core::{Bar, ContractId, ContractValue, Currency};
        use rust_decimal::Decimal;

        const fn time(days: i64) -> Timestamp {
            Timestamp::constant(days * 24 * 60 * 60, 0)
        }

        fn bar(opened_at: Timestamp, close: i64) -> Bar {
            Bar::new(
                Duration::from_hours(24),
                opened_at,
                Decimal::new(100, 0),
                Decimal::new(110, 0),
                Decimal::new(90, 0),
                Decimal::new(close, 0),
                1_000,
                10,
                Decimal::new(105, 0),
            )
        }

        async fn create_contract<S: ContractStore>(store: &S, symbol: &str) -> ContractId {
            store
                .create(&ContractValue::new(
                    symbol.into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .id()
        }

        #[tokio::test]
        async fn create_and_get_latest() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store
                .create(contract_id, &[bar(time(1), 150)])
                .await
                .unwrap();

            let latest = store
                .latest(contract_id, Duration::from_hours(24), None)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(latest.opened_at(), time(1));
            assert_eq!(latest.close(), Decimal::new(150, 0));
        }

        #[tokio::test]
        async fn return_none_when_no_bars() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            assert!(
                store
                    .latest(contract_id, Duration::from_hours(24), None)
                    .await
                    .unwrap()
                    .is_none(),
            );
        }

        #[tokio::test]
        async fn return_most_recent_bar() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store
                .create(contract_id, &[bar(time(1), 100)])
                .await
                .unwrap();
            store
                .create(contract_id, &[bar(time(3), 300)])
                .await
                .unwrap();
            store
                .create(contract_id, &[bar(time(2), 200)])
                .await
                .unwrap();

            assert_eq!(
                store
                    .latest(contract_id, Duration::from_hours(24), None)
                    .await
                    .unwrap()
                    .unwrap()
                    .close(),
                Decimal::new(300, 0),
            );
        }

        #[tokio::test]
        async fn filter_latest_by_contract() {
            let (contract_store, store) = $create_stores;
            let first = create_contract(&contract_store, "AAPL").await;
            let second = create_contract(&contract_store, "MSFT").await;

            store.create(first, &[bar(time(1), 150)]).await.unwrap();

            assert!(
                store
                    .latest(second, Duration::from_hours(24), None)
                    .await
                    .unwrap()
                    .is_none(),
            );
        }

        #[tokio::test]
        async fn filter_latest_by_interval() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store
                .create(contract_id, &[bar(time(1), 150)])
                .await
                .unwrap();

            assert!(
                store
                    .latest(contract_id, Duration::from_hours(1), None)
                    .await
                    .unwrap()
                    .is_none(),
            );
        }

        #[tokio::test]
        async fn exclude_latest_before_since() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store
                .create(contract_id, &[bar(time(1), 100)])
                .await
                .unwrap();

            assert!(
                store
                    .latest(contract_id, Duration::from_hours(24), Some(time(2)))
                    .await
                    .unwrap()
                    .is_none(),
            );
        }

        #[tokio::test]
        async fn return_history_in_chronological_order() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store
                .create(contract_id, &[bar(time(2), 200)])
                .await
                .unwrap();
            store
                .create(contract_id, &[bar(time(1), 100)])
                .await
                .unwrap();
            store
                .create(contract_id, &[bar(time(3), 300)])
                .await
                .unwrap();

            let history = store
                .history(contract_id, Duration::from_hours(24), time(0))
                .await
                .unwrap();

            assert_eq!(history.len(), 3);
            assert_eq!(history[0].close(), Decimal::new(100, 0));
            assert_eq!(history[1].close(), Decimal::new(200, 0));
            assert_eq!(history[2].close(), Decimal::new(300, 0));
        }

        #[tokio::test]
        async fn exclude_history_before_since() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store
                .create(contract_id, &[bar(time(1), 100)])
                .await
                .unwrap();
            store
                .create(contract_id, &[bar(time(3), 300)])
                .await
                .unwrap();

            let history = store
                .history(contract_id, Duration::from_hours(24), time(2))
                .await
                .unwrap();

            assert_eq!(history.len(), 1);
            assert_eq!(history[0].close(), Decimal::new(300, 0));
        }

        #[tokio::test]
        async fn filter_history_by_contract() {
            let (contract_store, store) = $create_stores;
            let first = create_contract(&contract_store, "AAPL").await;
            let second = create_contract(&contract_store, "MSFT").await;

            store.create(first, &[bar(time(1), 100)]).await.unwrap();
            store.create(second, &[bar(time(1), 200)]).await.unwrap();

            let history = store
                .history(first, Duration::from_hours(24), time(0))
                .await
                .unwrap();

            assert_eq!(history.len(), 1);
            assert_eq!(history[0].close(), Decimal::new(100, 0));
        }

        #[tokio::test]
        async fn filter_history_by_interval() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store
                .create(contract_id, &[bar(time(1), 100)])
                .await
                .unwrap();
            store
                .create(
                    contract_id,
                    &[Bar::new(
                        Duration::from_hours(1),
                        time(1),
                        Decimal::new(100, 0),
                        Decimal::new(110, 0),
                        Decimal::new(90, 0),
                        Decimal::new(105, 0),
                        500,
                        5,
                        Decimal::new(102, 0),
                    )],
                )
                .await
                .unwrap();

            let day = store
                .history(contract_id, Duration::from_hours(24), time(0))
                .await
                .unwrap();
            assert_eq!(day.len(), 1);
            assert_eq!(day[0].interval(), Duration::from_hours(24));

            let hour = store
                .history(contract_id, Duration::from_hours(1), time(0))
                .await
                .unwrap();
            assert_eq!(hour.len(), 1);
            assert_eq!(hour[0].interval(), Duration::from_hours(1));
        }

        #[tokio::test]
        async fn return_empty_history_for_unknown_contract() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            let history = store
                .history(contract_id, Duration::from_hours(24), time(0))
                .await
                .unwrap();

            assert!(history.is_empty());
        }

        #[tokio::test]
        async fn reject_duplicate_bar() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store
                .create(contract_id, &[bar(time(1), 100)])
                .await
                .unwrap();

            assert!(
                store
                    .create(contract_id, &[bar(time(1), 200)])
                    .await
                    .is_err()
            );
        }

        #[tokio::test]
        async fn create_no_bars_on_failure() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store
                .create(contract_id, &[bar(time(2), 200)])
                .await
                .unwrap();

            assert!(
                store
                    .create(contract_id, &[bar(time(1), 100), bar(time(2), 200)])
                    .await
                    .is_err(),
            );
            assert_eq!(
                store
                    .history(contract_id, Duration::from_hours(24), time(0))
                    .await
                    .unwrap(),
                [bar(time(2), 200)],
            );
        }

        #[tokio::test]
        async fn round_trip_all_fields() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            let original = Bar::new(
                Duration::from_mins(5),
                time(1),
                Decimal::new(12345, 2),
                Decimal::new(12500, 2),
                Decimal::new(12000, 2),
                Decimal::new(12400, 2),
                987_654_321,
                4_321,
                Decimal::new(12_345_678_901, 8),
            );
            store.create(contract_id, &[original]).await.unwrap();

            let restored = store
                .latest(contract_id, Duration::from_mins(5), None)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(restored, original);

            let history = store
                .history(contract_id, Duration::from_mins(5), time(0))
                .await
                .unwrap();
            assert_eq!(history, [original]);
        }

        #[tokio::test]
        async fn round_trip_intervals() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            for interval in [
                Duration::from_secs(1),
                Duration::from_mins(1),
                Duration::from_hours(4),
                Duration::from_hours(24 * 7),
            ] {
                let original = Bar::new(
                    interval,
                    time(1),
                    Decimal::new(100, 0),
                    Decimal::new(110, 0),
                    Decimal::new(90, 0),
                    Decimal::new(105, 0),
                    1_000,
                    10,
                    Decimal::new(102, 0),
                );
                store.create(contract_id, &[original]).await.unwrap();

                assert_eq!(
                    store.latest(contract_id, interval, None).await.unwrap(),
                    Some(original),
                );
            }
        }
    };
}

pub(crate) use bar_store_tests;
