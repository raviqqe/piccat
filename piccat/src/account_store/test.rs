macro_rules! account_store_tests {
    ($create_store:expr) => {
        use crate::account_store::AccountStore;
        use futures::future::try_join_all;
        use piccat_core::{AccountId, BrokerKind};

        #[tokio::test]
        async fn create_mapping() {
            let store = $create_store;

            assert_eq!(
                store
                    .get(BrokerKind::InteractiveBrokers, "DU1111111")
                    .await
                    .unwrap(),
                AccountId::new(1),
            );
        }

        #[tokio::test]
        async fn reuse_mapping() {
            let store = $create_store;

            assert_eq!(
                store
                    .get(BrokerKind::InteractiveBrokers, "DU1111111")
                    .await
                    .unwrap(),
                store
                    .get(BrokerKind::InteractiveBrokers, "DU1111111")
                    .await
                    .unwrap(),
            );
        }

        #[tokio::test]
        async fn distinguish_accounts() {
            let store = $create_store;

            assert_ne!(
                store
                    .get(BrokerKind::InteractiveBrokers, "DU1111111")
                    .await
                    .unwrap(),
                store
                    .get(BrokerKind::InteractiveBrokers, "U2222222")
                    .await
                    .unwrap(),
            );
        }

        #[tokio::test]
        async fn assign_sequential_ids() {
            let store = $create_store;

            for (external_account, id) in [
                ("DU1111111", 1),
                ("DU1111111", 1),
                ("DU1111111", 1),
                ("U2222222", 2),
                ("DU1111111", 1),
                ("U3333333", 3),
            ] {
                assert_eq!(
                    store
                        .get(BrokerKind::InteractiveBrokers, external_account)
                        .await
                        .unwrap(),
                    AccountId::new(id),
                );
            }
        }

        #[tokio::test]
        async fn create_mapping_concurrently() {
            let store = $create_store;
            let ids = try_join_all(
                (0..10).map(|_| store.get(BrokerKind::InteractiveBrokers, "DU1111111")),
            )
            .await
            .unwrap();

            assert_eq!(ids, [ids[0]; 10]);
        }
    };
}

pub(crate) use account_store_tests;
