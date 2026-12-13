macro_rules! subscription_store_tests {
    ($create_stores:expr) => {
        use crate::{
            contract_store::ContractStore,
            subscription::{Subscription, SubscriptionKind},
            subscription_store::SubscriptionStore,
        };
        use chrono::{DateTime, Duration, Utc};
        use pickat_core::{ContractId, ContractValue, Currency};

        fn sample_time() -> DateTime<Utc> {
            DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
                .unwrap()
                .with_timezone(&Utc)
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
                .id()
        }

        #[tokio::test]
        async fn list_none() {
            let (_contract_store, store) = $create_stores;

            assert!(
                store
                    .list(SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn create_and_list() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            store
                .create(&Subscription::new(
                    contract_id,
                    SubscriptionKind::MarketData,
                    sample_time(),
                ))
                .await
                .unwrap();

            assert_eq!(
                store.list(SubscriptionKind::MarketData).await.unwrap(),
                vec![Subscription::new(
                    contract_id,
                    SubscriptionKind::MarketData,
                    sample_time(),
                )],
            );
        }

        #[tokio::test]
        async fn list_only_matching_kind() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            for kind in SubscriptionKind::ALL {
                store
                    .create(&Subscription::new(contract_id, kind, sample_time()))
                    .await
                    .unwrap();
            }

            for kind in SubscriptionKind::ALL {
                assert_eq!(
                    store.list(kind).await.unwrap(),
                    vec![Subscription::new(contract_id, kind, sample_time())],
                );
            }
        }

        #[tokio::test]
        async fn list_latest_first() {
            let (contract_store, store) = $create_stores;
            let apple = create_contract(&contract_store).await;
            let micro = contract_store
                .create(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .id();

            store
                .create(&Subscription::new(
                    apple,
                    SubscriptionKind::MarketData,
                    sample_time(),
                ))
                .await
                .unwrap();
            store
                .create(&Subscription::new(
                    micro,
                    SubscriptionKind::MarketData,
                    sample_time() + Duration::hours(1),
                ))
                .await
                .unwrap();

            assert_eq!(
                store.list(SubscriptionKind::MarketData).await.unwrap(),
                vec![
                    Subscription::new(
                        micro,
                        SubscriptionKind::MarketData,
                        sample_time() + Duration::hours(1),
                    ),
                    Subscription::new(apple, SubscriptionKind::MarketData, sample_time()),
                ],
            );
        }

        #[tokio::test]
        async fn count_none() {
            let (_contract_store, store) = $create_stores;

            assert_eq!(store.count(SubscriptionKind::MarketData).await.unwrap(), 0);
        }

        #[tokio::test]
        async fn count_by_kind() {
            let (contract_store, store) = $create_stores;
            let apple = create_contract(&contract_store).await;
            let micro = contract_store
                .create(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
                .id();

            for &(contract_id, kind) in &[
                (apple, SubscriptionKind::MarketData),
                (micro, SubscriptionKind::MarketData),
                (apple, SubscriptionKind::MarketDepth),
            ] {
                store
                    .create(&Subscription::new(contract_id, kind, sample_time()))
                    .await
                    .unwrap();
            }

            assert_eq!(store.count(SubscriptionKind::MarketData).await.unwrap(), 2);
            assert_eq!(store.count(SubscriptionKind::MarketDepth).await.unwrap(), 1);
            assert_eq!(
                store.count(SubscriptionKind::ContractNews).await.unwrap(),
                0
            );
        }

        #[tokio::test]
        async fn get_none() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            assert!(
                store
                    .get(contract_id, SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn create_and_get() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            store
                .create(&Subscription::new(
                    contract_id,
                    SubscriptionKind::MarketData,
                    sample_time(),
                ))
                .await
                .unwrap();

            assert_eq!(
                store
                    .get(contract_id, SubscriptionKind::MarketData)
                    .await
                    .unwrap(),
                Some(Subscription::new(
                    contract_id,
                    SubscriptionKind::MarketData,
                    sample_time(),
                )),
            );
        }

        #[tokio::test]
        async fn get_only_matching_kind() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            store
                .create(&Subscription::new(
                    contract_id,
                    SubscriptionKind::MarketData,
                    sample_time(),
                ))
                .await
                .unwrap();

            assert!(
                store
                    .get(contract_id, SubscriptionKind::MarketDepth)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn overwrite_subscription_time_on_repeat() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            for time in [sample_time(), sample_time() + Duration::hours(1)] {
                store
                    .create(&Subscription::new(
                        contract_id,
                        SubscriptionKind::MarketData,
                        time,
                    ))
                    .await
                    .unwrap();
            }

            assert_eq!(
                store.list(SubscriptionKind::MarketData).await.unwrap(),
                vec![Subscription::new(
                    contract_id,
                    SubscriptionKind::MarketData,
                    sample_time() + Duration::hours(1),
                )],
            );
        }

        #[tokio::test]
        async fn delete_subscription() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            store
                .create(&Subscription::new(
                    contract_id,
                    SubscriptionKind::MarketDepth,
                    sample_time(),
                ))
                .await
                .unwrap();
            store
                .delete(contract_id, SubscriptionKind::MarketDepth)
                .await
                .unwrap();

            assert!(
                store
                    .list(SubscriptionKind::MarketDepth)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn delete_only_matching_kind() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            for kind in [SubscriptionKind::MarketData, SubscriptionKind::MarketDepth] {
                store
                    .create(&Subscription::new(contract_id, kind, sample_time()))
                    .await
                    .unwrap();
            }

            store
                .delete(contract_id, SubscriptionKind::MarketDepth)
                .await
                .unwrap();

            assert_eq!(
                store.list(SubscriptionKind::MarketData).await.unwrap(),
                vec![Subscription::new(
                    contract_id,
                    SubscriptionKind::MarketData,
                    sample_time(),
                )],
            );
            assert!(
                store
                    .list(SubscriptionKind::MarketDepth)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn ignore_deleting_missing_subscription() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            store
                .delete(contract_id, SubscriptionKind::MarketData)
                .await
                .unwrap();
        }
    };
}

pub(crate) use subscription_store_tests;
