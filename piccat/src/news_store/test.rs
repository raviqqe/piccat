macro_rules! news_store_tests {
    ($create_stores:expr) => {
        use crate::{contract_store::ContractStore, news_store::NewsStore, test::sample_time};
        use jiff::Timestamp;
        use piccat_core::{ContractId, ContractValue, Currency, NewsArticle, SecurityType};

        fn sample_article(headline: &str) -> NewsArticle {
            NewsArticle::new("BZ".into(), headline.into(), "Body".into(), sample_time())
        }

        fn epoch() -> Timestamp {
            "2000-01-01T00:00:00Z".parse().unwrap()
        }

        async fn create_contract(store: &(impl ContractStore + Sync), symbol: &str) -> ContractId {
            store
                .create(&ContractValue::new(
                    symbol.into(),
                    Currency::Usd,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap()
        }

        #[tokio::test]
        async fn create_and_list_article() {
            let (store, _) = $create_stores;

            store.create(&sample_article("one")).await.unwrap();

            let listed = store.latest(epoch()).await.unwrap();

            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].headline(), "one");
            assert_eq!(listed[0].body(), "Body");
        }

        #[tokio::test]
        async fn list_returns_oldest_first() {
            let (store, _) = $create_stores;

            store.create(&sample_article("one")).await.unwrap();
            store.create(&sample_article("two")).await.unwrap();
            store.create(&sample_article("three")).await.unwrap();

            assert_eq!(
                store
                    .latest(epoch())
                    .await
                    .unwrap()
                    .iter()
                    .map(NewsArticle::headline)
                    .collect::<Vec<_>>(),
                ["one", "two", "three"],
            );
        }

        #[tokio::test]
        async fn list_excludes_articles_before_since() {
            let (store, _) = $create_stores;

            store.create(&sample_article("one")).await.unwrap();

            assert!(
                store
                    .latest("2100-01-01T00:00:00Z".parse().unwrap())
                    .await
                    .unwrap()
                    .is_empty(),
            );
        }

        #[tokio::test]
        async fn list_excludes_articles_scoped_to_a_contract() {
            let (store, contract_store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store
                .create_for_contract(contract_id, &sample_article("scoped"))
                .await
                .unwrap();

            assert!(store.latest(epoch()).await.unwrap().is_empty());
        }

        #[tokio::test]
        async fn create_and_list_article_for_contract() {
            let (store, contract_store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store
                .create_for_contract(contract_id, &sample_article("scoped"))
                .await
                .unwrap();

            let listed = store
                .latest_for_contract(contract_id, epoch())
                .await
                .unwrap();

            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].headline(), "scoped");
        }

        #[tokio::test]
        async fn list_for_contract_excludes_articles_for_other_contracts() {
            let (store, contract_store) = $create_stores;
            let first_contract_id = create_contract(&contract_store, "AAPL").await;
            let second_contract_id = create_contract(&contract_store, "MSFT").await;

            store
                .create_for_contract(first_contract_id, &sample_article("first"))
                .await
                .unwrap();
            store
                .create_for_contract(second_contract_id, &sample_article("second"))
                .await
                .unwrap();

            assert_eq!(
                store
                    .latest_for_contract(first_contract_id, epoch())
                    .await
                    .unwrap()
                    .iter()
                    .map(NewsArticle::headline)
                    .collect::<Vec<_>>(),
                ["first"],
            );
        }

        #[tokio::test]
        async fn list_for_contract_excludes_global_articles() {
            let (store, contract_store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store.create(&sample_article("global")).await.unwrap();

            assert!(
                store
                    .latest_for_contract(contract_id, epoch())
                    .await
                    .unwrap()
                    .is_empty(),
            );
        }

        #[tokio::test]
        async fn list_for_contract_returns_oldest_first() {
            let (store, contract_store) = $create_stores;
            let contract_id = create_contract(&contract_store, "AAPL").await;

            store
                .create_for_contract(contract_id, &sample_article("one"))
                .await
                .unwrap();
            store
                .create_for_contract(contract_id, &sample_article("two"))
                .await
                .unwrap();

            assert_eq!(
                store
                    .latest_for_contract(contract_id, epoch())
                    .await
                    .unwrap()
                    .iter()
                    .map(NewsArticle::headline)
                    .collect::<Vec<_>>(),
                ["one", "two"],
            );
        }
    };
}

pub(crate) use news_store_tests;
