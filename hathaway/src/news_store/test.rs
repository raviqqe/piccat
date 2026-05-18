macro_rules! news_store_tests {
    ($create_store:expr) => {
        use crate::{NewsArticle, NewsStore};
        use chrono::{DateTime, TimeZone, Utc};

        fn sample_time() -> DateTime<Utc> {
            Utc.with_ymd_and_hms(2025, 1, 15, 16, 0, 0).unwrap()
        }

        fn sample_article(headline: &str) -> NewsArticle {
            NewsArticle::new("BZ".into(), headline.into(), "Body".into(), sample_time())
        }

        #[tokio::test]
        async fn create_and_list_article() {
            let store = $create_store;

            store.create(&sample_article("one")).await.unwrap();

            let listed = store
                .latest(Utc.with_ymd_and_hms(2000, 1, 1, 0, 0, 0).unwrap())
                .await
                .unwrap();

            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].headline(), "one");
            assert_eq!(listed[0].body(), "Body");
        }

        #[tokio::test]
        async fn list_returns_oldest_first() {
            let store = $create_store;

            store.create(&sample_article("one")).await.unwrap();
            store.create(&sample_article("two")).await.unwrap();
            store.create(&sample_article("three")).await.unwrap();

            assert_eq!(
                store
                    .latest(Utc.with_ymd_and_hms(2000, 1, 1, 0, 0, 0).unwrap())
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
            let store = $create_store;

            store.create(&sample_article("one")).await.unwrap();

            assert!(
                store
                    .latest(Utc.with_ymd_and_hms(2100, 1, 1, 0, 0, 0).unwrap())
                    .await
                    .unwrap()
                    .is_empty(),
            );
        }
    };
}

pub(crate) use news_store_tests;
