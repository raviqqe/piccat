macro_rules! subscription_store_tests {
    ($create_stores:expr) => {
        use crate::{
            contract_store::ContractStore,
            subscription::{Subscription, SubscriptionKind},
            subscription_store::SubscriptionStore,
            test::{CLIENT, OTHER_CLIENT, sample_time},
        };
        use alloc::collections::BTreeSet;
        use core::time::Duration;
        use piccat_core::{ContractId, ContractValue, Currency};

        async fn create_contract(store: &impl ContractStore) -> ContractId {
            store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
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
                    CLIENT,
                    contract_id,
                    SubscriptionKind::MarketData,
                    sample_time(),
                ))
                .await
                .unwrap();

            assert_eq!(
                store.list(SubscriptionKind::MarketData).await.unwrap(),
                vec![Subscription::new(
                    CLIENT,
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
                    .create(&Subscription::new(CLIENT, contract_id, kind, sample_time()))
                    .await
                    .unwrap();
            }

            for kind in SubscriptionKind::ALL {
                assert_eq!(
                    store.list(kind).await.unwrap(),
                    vec![Subscription::new(CLIENT, contract_id, kind, sample_time())],
                );
            }
        }

        #[tokio::test]
        async fn list_subscriptions_of_multiple_clients() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            for client in [CLIENT, OTHER_CLIENT] {
                store
                    .create(&Subscription::new(
                        client,
                        contract_id,
                        SubscriptionKind::MarketData,
                        sample_time(),
                    ))
                    .await
                    .unwrap();
            }

            assert_eq!(
                store
                    .list(SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .iter()
                    .map(Subscription::client)
                    .collect::<BTreeSet<_>>(),
                [CLIENT, OTHER_CLIENT].into(),
            );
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
                .unwrap();

            store
                .create(&Subscription::new(
                    CLIENT,
                    apple,
                    SubscriptionKind::MarketData,
                    sample_time(),
                ))
                .await
                .unwrap();
            store
                .create(&Subscription::new(
                    CLIENT,
                    micro,
                    SubscriptionKind::MarketData,
                    sample_time() + Duration::from_hours(1),
                ))
                .await
                .unwrap();

            assert_eq!(
                store.list(SubscriptionKind::MarketData).await.unwrap(),
                vec![
                    Subscription::new(
                        CLIENT,
                        micro,
                        SubscriptionKind::MarketData,
                        sample_time() + Duration::from_hours(1),
                    ),
                    Subscription::new(CLIENT, apple, SubscriptionKind::MarketData, sample_time()),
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
                .unwrap();

            for &(contract_id, kind) in &[
                (apple, SubscriptionKind::MarketData),
                (micro, SubscriptionKind::MarketData),
                (apple, SubscriptionKind::MarketDepth),
            ] {
                store
                    .create(&Subscription::new(CLIENT, contract_id, kind, sample_time()))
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
        async fn count_contract_of_multiple_clients_once() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            for client in [CLIENT, OTHER_CLIENT] {
                store
                    .create(&Subscription::new(
                        client,
                        contract_id,
                        SubscriptionKind::MarketData,
                        sample_time(),
                    ))
                    .await
                    .unwrap();
            }

            assert_eq!(store.count(SubscriptionKind::MarketData).await.unwrap(), 1);
        }

        #[tokio::test]
        async fn overwrite_subscription_time_on_repeat() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            for time in [sample_time(), sample_time() + Duration::from_hours(1)] {
                store
                    .create(&Subscription::new(
                        CLIENT,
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
                    CLIENT,
                    contract_id,
                    SubscriptionKind::MarketData,
                    sample_time() + Duration::from_hours(1),
                )],
            );
        }

        #[tokio::test]
        async fn delete_subscription() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            store
                .create(&Subscription::new(
                    CLIENT,
                    contract_id,
                    SubscriptionKind::MarketDepth,
                    sample_time(),
                ))
                .await
                .unwrap();
            store
                .delete(contract_id, SubscriptionKind::MarketDepth, CLIENT)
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
                    .create(&Subscription::new(CLIENT, contract_id, kind, sample_time()))
                    .await
                    .unwrap();
            }

            store
                .delete(contract_id, SubscriptionKind::MarketDepth, CLIENT)
                .await
                .unwrap();

            assert_eq!(
                store.list(SubscriptionKind::MarketData).await.unwrap(),
                vec![Subscription::new(
                    CLIENT,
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
        async fn delete_only_matching_client() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            for client in [CLIENT, OTHER_CLIENT] {
                store
                    .create(&Subscription::new(
                        client,
                        contract_id,
                        SubscriptionKind::MarketData,
                        sample_time(),
                    ))
                    .await
                    .unwrap();
            }

            store
                .delete(contract_id, SubscriptionKind::MarketData, CLIENT)
                .await
                .unwrap();

            assert_eq!(
                store
                    .list(SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .iter()
                    .map(Subscription::client)
                    .collect::<BTreeSet<_>>(),
                [OTHER_CLIENT].into(),
            );
        }

        #[tokio::test]
        async fn ignore_deleting_missing_subscription() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            store
                .delete(contract_id, SubscriptionKind::MarketData, CLIENT)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn retain_every_client() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            for client in [CLIENT, OTHER_CLIENT] {
                store
                    .create(&Subscription::new(
                        client,
                        contract_id,
                        SubscriptionKind::MarketData,
                        sample_time(),
                    ))
                    .await
                    .unwrap();
            }

            store.retain_clients(&[CLIENT, OTHER_CLIENT]).await.unwrap();

            assert_eq!(
                store
                    .list(SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .iter()
                    .map(Subscription::client)
                    .collect::<BTreeSet<_>>(),
                [CLIENT, OTHER_CLIENT].into(),
            );
        }

        #[tokio::test]
        async fn retain_one_client() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            for client in [CLIENT, OTHER_CLIENT] {
                store
                    .create(&Subscription::new(
                        client,
                        contract_id,
                        SubscriptionKind::MarketData,
                        sample_time(),
                    ))
                    .await
                    .unwrap();
            }

            store.retain_clients(&[OTHER_CLIENT]).await.unwrap();

            assert_eq!(
                store
                    .list(SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .iter()
                    .map(Subscription::client)
                    .collect::<BTreeSet<_>>(),
                [OTHER_CLIENT].into(),
            );
        }

        #[tokio::test]
        async fn retain_no_clients() {
            let (contract_store, store) = $create_stores;
            let contract_id = create_contract(&contract_store).await;

            for client in [CLIENT, OTHER_CLIENT] {
                store
                    .create(&Subscription::new(
                        client,
                        contract_id,
                        SubscriptionKind::MarketData,
                        sample_time(),
                    ))
                    .await
                    .unwrap();
            }

            store.retain_clients(&[]).await.unwrap();

            assert_eq!(
                store
                    .list(SubscriptionKind::MarketData)
                    .await
                    .unwrap()
                    .iter()
                    .map(Subscription::client)
                    .collect::<BTreeSet<_>>(),
                [].into(),
            );
        }
    };
}

pub(crate) use subscription_store_tests;
