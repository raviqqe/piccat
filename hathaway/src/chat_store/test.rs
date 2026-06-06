macro_rules! chat_store_tests {
    ($create_store:expr) => {
        use crate::ChatStore;
        use uuid::Uuid;

        #[tokio::test]
        async fn create_and_find_group() {
            let store = $create_store;

            let group_id = store.create_group("traders").await.unwrap();

            assert_eq!(store.find_group("traders").await.unwrap(), Some(group_id));
        }

        #[tokio::test]
        async fn find_group_returns_none_for_unknown_name() {
            assert!($create_store.find_group("missing").await.unwrap().is_none());
        }

        #[tokio::test]
        async fn reject_duplicate_group_name() {
            let store = $create_store;

            store.create_group("traders").await.unwrap();

            assert!(store.create_group("traders").await.is_err());
        }

        #[tokio::test]
        async fn groups_returns_empty_when_none() {
            assert!($create_store.groups().await.unwrap().is_empty());
        }

        #[tokio::test]
        async fn groups_returns_all_sorted_by_name() {
            let store = $create_store;

            store.create_group("traders").await.unwrap();
            store.create_group("analysts").await.unwrap();

            assert_eq!(
                store
                    .groups()
                    .await
                    .unwrap()
                    .iter()
                    .map(|group| group.name().to_owned())
                    .collect::<Vec<_>>(),
                ["analysts", "traders"],
            );
        }

        #[tokio::test]
        async fn send_and_list_messages() {
            let store = $create_store;
            let group_id = store.create_group("traders").await.unwrap();

            let message = store
                .send_message(group_id, "trader_a", "hello world")
                .await
                .unwrap();

            assert_eq!(message.group_id(), group_id);
            assert_eq!(message.sender(), "trader_a");
            assert_eq!(message.content(), "hello world");

            let listed = store.messages(group_id, 10).await.unwrap();

            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].group_id(), group_id);
            assert_eq!(listed[0].sender(), "trader_a");
            assert_eq!(listed[0].content(), "hello world");
        }

        #[tokio::test]
        async fn messages_returns_oldest_first() {
            let store = $create_store;
            let group_id = store.create_group("traders").await.unwrap();

            store
                .send_message(group_id, "trader_a", "first")
                .await
                .unwrap();
            store
                .send_message(group_id, "trader_b", "second")
                .await
                .unwrap();
            store
                .send_message(group_id, "trader_a", "third")
                .await
                .unwrap();

            assert_eq!(
                store
                    .messages(group_id, 10)
                    .await
                    .unwrap()
                    .iter()
                    .map(|message| message.content().to_owned())
                    .collect::<Vec<_>>(),
                ["first", "second", "third"],
            );
        }

        #[tokio::test]
        async fn messages_clamps_to_limit_keeping_latest() {
            let store = $create_store;
            let group_id = store.create_group("traders").await.unwrap();

            for index in 0..5 {
                store
                    .send_message(group_id, "trader_a", &format!("message_{index}"))
                    .await
                    .unwrap();
            }

            assert_eq!(
                store
                    .messages(group_id, 2)
                    .await
                    .unwrap()
                    .iter()
                    .map(|message| message.content().to_owned())
                    .collect::<Vec<_>>(),
                ["message_3", "message_4"],
            );
        }

        #[tokio::test]
        async fn messages_isolates_groups() {
            let store = $create_store;
            let traders_id = store.create_group("traders").await.unwrap();
            let analysts_id = store.create_group("analysts").await.unwrap();

            store
                .send_message(traders_id, "trader_a", "for traders")
                .await
                .unwrap();
            store
                .send_message(analysts_id, "analyst_a", "for analysts")
                .await
                .unwrap();

            assert_eq!(
                store
                    .messages(traders_id, 10)
                    .await
                    .unwrap()
                    .iter()
                    .map(|message| message.content().to_owned())
                    .collect::<Vec<_>>(),
                ["for traders"],
            );
        }

        #[tokio::test]
        async fn messages_since_returns_oldest_first() {
            let store = $create_store;
            let group_id = store.create_group("traders").await.unwrap();

            let first = store
                .send_message(group_id, "trader_a", "first")
                .await
                .unwrap();
            store
                .send_message(group_id, "trader_b", "second")
                .await
                .unwrap();

            assert_eq!(
                store
                    .messages_since(group_id, first.created_at(), 10)
                    .await
                    .unwrap()
                    .iter()
                    .map(|message| message.content().to_owned())
                    .collect::<Vec<_>>(),
                ["first", "second"],
            );
        }

        #[tokio::test]
        async fn messages_since_clamps_to_limit_keeping_latest() {
            let store = $create_store;
            let group_id = store.create_group("traders").await.unwrap();

            let first = store
                .send_message(group_id, "trader_a", "first")
                .await
                .unwrap();
            store
                .send_message(group_id, "trader_a", "second")
                .await
                .unwrap();
            store
                .send_message(group_id, "trader_a", "third")
                .await
                .unwrap();

            assert_eq!(
                store
                    .messages_since(group_id, first.created_at(), 2)
                    .await
                    .unwrap()
                    .iter()
                    .map(|message| message.content().to_owned())
                    .collect::<Vec<_>>(),
                ["second", "third"],
            );
        }

        #[tokio::test]
        async fn messages_since_includes_message_sent_at_since() {
            let store = $create_store;
            let group_id = store.create_group("traders").await.unwrap();
            let message = store
                .send_message(group_id, "trader_a", "hello")
                .await
                .unwrap();

            assert_eq!(
                store
                    .messages_since(group_id, message.created_at(), 10)
                    .await
                    .unwrap()
                    .len(),
                1,
            );
        }

        #[tokio::test]
        async fn messages_since_excludes_message_sent_before_since() {
            let store = $create_store;
            let group_id = store.create_group("traders").await.unwrap();
            let message = store
                .send_message(group_id, "trader_a", "hello")
                .await
                .unwrap();

            assert!(
                store
                    .messages_since(
                        group_id,
                        message.created_at() + chrono::Duration::seconds(1),
                        10,
                    )
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn send_message_fails_for_unknown_group() {
            assert!(
                $create_store
                    .send_message(Uuid::now_v7(), "trader_a", "hello")
                    .await
                    .is_err(),
            );
        }
    };
}

pub(crate) use chat_store_tests;
