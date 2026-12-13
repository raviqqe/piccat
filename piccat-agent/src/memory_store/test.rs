macro_rules! memory_store_tests {
    ($create_store:expr, $build_store:expr) => {
        use crate::MemoryStore;
        use core::time::Duration;
        use jiff::Timestamp;

        #[tokio::test]
        async fn create_and_list_memory() {
            let store = $create_store;

            store
                .create("alpha", "earnings_run", "earnings momentum holds two days")
                .await
                .unwrap();

            let listed = store
                .list("alpha", Timestamp::UNIX_EPOCH, 10)
                .await
                .unwrap();

            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].key(), "earnings_run");
            assert_eq!(listed[0].value(), "earnings momentum holds two days");
        }

        #[tokio::test]
        async fn list_returns_newest_first() {
            let store = $create_store;

            store.create("alpha", "older", "older note").await.unwrap();
            store.create("alpha", "newer", "newer note").await.unwrap();

            let listed = store
                .list("alpha", Timestamp::UNIX_EPOCH, 10)
                .await
                .unwrap();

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
                    .create("alpha", &format!("key_{index}"), "value")
                    .await
                    .unwrap();
            }

            assert_eq!(
                store
                    .list("alpha", Timestamp::UNIX_EPOCH, 2)
                    .await
                    .unwrap()
                    .len(),
                2
            );
        }

        #[tokio::test]
        async fn list_includes_memory_created_at_since() {
            let store = $create_store;

            store.create("alpha", "edge", "value").await.unwrap();
            let created_at = store
                .get("alpha", "edge")
                .await
                .unwrap()
                .unwrap()
                .created_at();

            assert_eq!(store.list("alpha", created_at, 10).await.unwrap().len(), 1);
        }

        #[tokio::test]
        async fn list_excludes_memory_created_before_since() {
            let store = $create_store;

            store.create("alpha", "edge", "value").await.unwrap();
            let created_at = store
                .get("alpha", "edge")
                .await
                .unwrap()
                .unwrap()
                .created_at();

            assert!(
                store
                    .list("alpha", created_at + Duration::from_secs(1), 10)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn list_returns_only_memories_of_requested_agent() {
            let store = $create_store;

            store
                .create("alpha", "shared_key", "alpha note")
                .await
                .unwrap();
            store
                .create("beta", "shared_key", "beta note")
                .await
                .unwrap();

            let listed = store
                .list("alpha", Timestamp::UNIX_EPOCH, 10)
                .await
                .unwrap();

            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].value(), "alpha note");
        }

        #[tokio::test]
        async fn create_replaces_existing_active_memory() {
            let store = $create_store;

            store
                .create("alpha", "aapl", "bullish on earnings")
                .await
                .unwrap();
            store
                .create("alpha", "aapl", "bearish after gap down")
                .await
                .unwrap();

            let listed = store
                .list("alpha", Timestamp::UNIX_EPOCH, 10)
                .await
                .unwrap();

            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].value(), "bearish after gap down");
        }

        #[tokio::test]
        async fn create_refreshes_creation_time_on_update() {
            let earlier: Timestamp = "2026-05-15T09:00:00Z".parse().unwrap();
            let later: Timestamp = "2026-05-15T12:00:00Z".parse().unwrap();
            let timer: alloc::sync::Arc<dyn piccat_core::Timer + Send + Sync> =
                alloc::sync::Arc::new(piccat_core::StubTimer::new(vec![earlier, later]));
            let store = ($build_store)(timer).await;

            store
                .create("alpha", "aapl", "bullish on earnings")
                .await
                .unwrap();
            store
                .create("alpha", "aapl", "bearish after gap down")
                .await
                .unwrap();

            assert_eq!(
                store
                    .get("alpha", "aapl")
                    .await
                    .unwrap()
                    .unwrap()
                    .created_at(),
                later,
            );
        }

        #[tokio::test]
        async fn create_allows_same_key_across_agents() {
            let store = $create_store;

            store.create("alpha", "aapl", "alpha view").await.unwrap();
            store.create("beta", "aapl", "beta view").await.unwrap();

            assert_eq!(
                store.get("alpha", "aapl").await.unwrap().unwrap().value(),
                "alpha view",
            );
            assert_eq!(
                store.get("beta", "aapl").await.unwrap().unwrap().value(),
                "beta view",
            );
        }

        #[tokio::test]
        async fn keys_returns_active_keys_newest_first() {
            let store = $create_store;

            store.create("alpha", "older", "value").await.unwrap();
            store.create("alpha", "newer", "value").await.unwrap();

            assert_eq!(
                store
                    .keys("alpha")
                    .await
                    .unwrap()
                    .iter()
                    .map(|memory_key| memory_key.key())
                    .collect::<Vec<_>>(),
                ["newer", "older"],
            );
        }

        #[tokio::test]
        async fn keys_excludes_other_agents() {
            let store = $create_store;

            store.create("alpha", "mine", "value").await.unwrap();
            store.create("beta", "yours", "value").await.unwrap();

            assert_eq!(
                store
                    .keys("alpha")
                    .await
                    .unwrap()
                    .iter()
                    .map(|memory_key| memory_key.key())
                    .collect::<Vec<_>>(),
                ["mine"],
            );
        }

        #[tokio::test]
        async fn keys_excludes_deleted() {
            let store = $create_store;

            store.create("alpha", "kept", "value").await.unwrap();
            store.create("alpha", "removed", "value").await.unwrap();
            store.delete("alpha", "removed").await.unwrap();

            assert_eq!(
                store
                    .keys("alpha")
                    .await
                    .unwrap()
                    .iter()
                    .map(|memory_key| memory_key.key())
                    .collect::<Vec<_>>(),
                ["kept"],
            );
        }

        #[tokio::test]
        async fn get_returns_active_memory() {
            let store = $create_store;

            store
                .create("alpha", "strategy", "scale into volatility")
                .await
                .unwrap();

            let memory = store.get("alpha", "strategy").await.unwrap().unwrap();

            assert_eq!(memory.value(), "scale into volatility");
        }

        #[tokio::test]
        async fn get_returns_none_for_unknown_key() {
            assert!(
                $create_store
                    .get("alpha", "missing")
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn get_returns_none_for_other_agent() {
            let store = $create_store;

            store
                .create("alpha", "shared_key", "alpha value")
                .await
                .unwrap();

            assert!(store.get("beta", "shared_key").await.unwrap().is_none());
        }

        #[tokio::test]
        async fn get_returns_none_after_deletion() {
            let store = $create_store;

            store.create("alpha", "doomed", "value").await.unwrap();
            store.delete("alpha", "doomed").await.unwrap();

            assert!(store.get("alpha", "doomed").await.unwrap().is_none());
        }

        #[tokio::test]
        async fn delete_removes_from_active_list() {
            let store = $create_store;

            store.create("alpha", "doomed", "value").await.unwrap();
            store.delete("alpha", "doomed").await.unwrap();

            assert!(
                store
                    .list("alpha", Timestamp::UNIX_EPOCH, 10)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn delete_does_not_affect_other_agents() {
            let store = $create_store;

            store
                .create("alpha", "shared_key", "alpha value")
                .await
                .unwrap();
            store
                .create("beta", "shared_key", "beta value")
                .await
                .unwrap();

            store.delete("alpha", "shared_key").await.unwrap();

            assert!(store.get("alpha", "shared_key").await.unwrap().is_none());
            assert_eq!(
                store
                    .get("beta", "shared_key")
                    .await
                    .unwrap()
                    .unwrap()
                    .value(),
                "beta value",
            );
        }

        #[tokio::test]
        async fn delete_unknown_silently_succeeds() {
            $create_store.delete("alpha", "missing").await.unwrap();
        }

        #[tokio::test]
        async fn delete_already_deleted_silently_succeeds() {
            let store = $create_store;

            store.create("alpha", "doomed", "value").await.unwrap();
            store.delete("alpha", "doomed").await.unwrap();
            store.delete("alpha", "doomed").await.unwrap();
        }
    };
}

pub(crate) use memory_store_tests;
