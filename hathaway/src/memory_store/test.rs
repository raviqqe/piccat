macro_rules! memory_store_tests {
    ($create_store:expr) => {
        use crate::MemoryStore;

        #[tokio::test]
        async fn create_and_list_memory() {
            let store = $create_store;

            store
                .create("earnings_run", "earnings momentum holds two days")
                .await
                .unwrap();

            let listed = store.list(10).await.unwrap();

            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].key(), "earnings_run");
            assert_eq!(listed[0].value(), "earnings momentum holds two days");
        }

        #[tokio::test]
        async fn list_returns_newest_first() {
            let store = $create_store;

            store.create("older", "older note").await.unwrap();
            store.create("newer", "newer note").await.unwrap();

            let listed = store.list(10).await.unwrap();

            assert_eq!(
                listed.iter().map(|memory| memory.key()).collect::<Vec<_>>(),
                ["newer", "older"],
            );
        }

        #[tokio::test]
        async fn list_clamps_to_limit() {
            let store = $create_store;

            for index in 0..3 {
                store
                    .create(&format!("key_{index}"), "value")
                    .await
                    .unwrap();
            }

            assert_eq!(store.list(2).await.unwrap().len(), 2);
        }

        #[tokio::test]
        async fn create_replaces_existing_active_memory() {
            let store = $create_store;

            store.create("aapl", "bullish on earnings").await.unwrap();
            store
                .create("aapl", "bearish after gap down")
                .await
                .unwrap();

            let listed = store.list(10).await.unwrap();

            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].value(), "bearish after gap down");
        }

        #[tokio::test]
        async fn keys_returns_active_keys_newest_first() {
            let store = $create_store;

            store.create("older", "value").await.unwrap();
            store.create("newer", "value").await.unwrap();

            assert_eq!(store.keys().await.unwrap(), ["newer", "older"]);
        }

        #[tokio::test]
        async fn keys_excludes_deleted() {
            let store = $create_store;

            store.create("kept", "value").await.unwrap();
            store.create("removed", "value").await.unwrap();
            store.delete("removed").await.unwrap();

            assert_eq!(store.keys().await.unwrap(), ["kept"]);
        }

        #[tokio::test]
        async fn get_returns_active_memory() {
            let store = $create_store;

            store
                .create("strategy", "scale into volatility")
                .await
                .unwrap();

            let memory = store.get("strategy").await.unwrap().unwrap();

            assert_eq!(memory.value(), "scale into volatility");
        }

        #[tokio::test]
        async fn get_returns_none_for_unknown_key() {
            assert!($create_store.get("missing").await.unwrap().is_none());
        }

        #[tokio::test]
        async fn get_returns_none_after_deletion() {
            let store = $create_store;

            store.create("doomed", "value").await.unwrap();
            store.delete("doomed").await.unwrap();

            assert!(store.get("doomed").await.unwrap().is_none());
        }

        #[tokio::test]
        async fn delete_removes_from_active_list() {
            let store = $create_store;

            store.create("doomed", "value").await.unwrap();
            store.delete("doomed").await.unwrap();

            assert!(store.list(10).await.unwrap().is_empty());
        }

        #[tokio::test]
        async fn delete_unknown_silently_succeeds() {
            $create_store.delete("missing").await.unwrap();
        }

        #[tokio::test]
        async fn delete_already_deleted_silently_succeeds() {
            let store = $create_store;

            store.create("doomed", "value").await.unwrap();
            store.delete("doomed").await.unwrap();
            store.delete("doomed").await.unwrap();
        }
    };
}

pub(crate) use memory_store_tests;
