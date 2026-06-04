macro_rules! account_store_tests {
    ($create_store:expr) => {
        use crate::account_store::AccountStore;

        #[tokio::test]
        async fn create_mapping() {
            let store = $create_store;

            assert!(!store.get("DU1111111").await.unwrap().is_nil());
        }

        #[tokio::test]
        async fn reuse_mapping() {
            let store = $create_store;

            assert_eq!(
                store.get("DU1111111").await.unwrap(),
                store.get("DU1111111").await.unwrap(),
            );
        }

        #[tokio::test]
        async fn distinguish_accounts() {
            let store = $create_store;

            assert_ne!(
                store.get("DU1111111").await.unwrap(),
                store.get("U2222222").await.unwrap(),
            );
        }

        #[tokio::test]
        async fn create_version_4_uuid() {
            let store = $create_store;

            assert_eq!(store.get("DU1111111").await.unwrap().get_version_num(), 4);
        }
    };
}

pub(crate) use account_store_tests;
