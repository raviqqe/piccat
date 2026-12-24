macro_rules! contract_store_tests {
    ($create_store:expr) => {
        use crate::contract_store::ContractStore;
        use piccat_core::{ContractId, ContractValue, Currency};

        fn create_value(symbol: &str) -> ContractValue {
            ContractValue::new(symbol.into(), Currency::Usd, "SMART".into())
        }

        #[tokio::test]
        async fn create() {
            let store = $create_store;

            assert!(store.create(&create_value("AAPL")).await.unwrap().value() > 0);
        }

        #[tokio::test]
        async fn assign_increasing_ids() {
            let store = $create_store;

            let first = store.create(&create_value("AAPL")).await.unwrap();
            let second = store.create(&create_value("MSFT")).await.unwrap();

            assert!(first.value() > 0);
            assert!(second.value() > first.value());
        }

        #[tokio::test]
        async fn get() {
            let store = $create_store;
            let id = store.create(&create_value("AAPL")).await.unwrap();

            assert_eq!(store.get(id).await.unwrap(), create_value("AAPL"));
        }

        #[tokio::test]
        async fn get_nonexistent() {
            let store = $create_store;

            assert!(store.get(ContractId::new(u32::MAX)).await.is_err());
        }

        #[tokio::test]
        async fn list_empty() {
            let store = $create_store;

            assert_eq!(store.list(&[]).await.unwrap(), vec![]);
        }

        #[tokio::test]
        async fn list_single() {
            let store = $create_store;
            let id = store.create(&create_value("AAPL")).await.unwrap();

            assert_eq!(
                store.list(&[id]).await.unwrap(),
                vec![(id, create_value("AAPL"))],
            );
        }

        #[tokio::test]
        async fn list_multiple() {
            let store = $create_store;
            let first = store.create(&create_value("AAPL")).await.unwrap();
            let second = store.create(&create_value("MSFT")).await.unwrap();

            let mut contracts = store.list(&[first, second]).await.unwrap();
            contracts.sort_by_key(|&(id, _)| id);

            assert_eq!(
                contracts,
                vec![
                    (first, create_value("AAPL")),
                    (second, create_value("MSFT")),
                ],
            );
        }

        #[tokio::test]
        async fn list_skip_unknown_ids() {
            let store = $create_store;
            let id = store.create(&create_value("AAPL")).await.unwrap();

            assert_eq!(
                store.list(&[id, ContractId::new(999)]).await.unwrap(),
                vec![(id, create_value("AAPL"))],
            );
        }

        #[tokio::test]
        async fn find() {
            let store = $create_store;
            let id = store.create(&create_value("AAPL")).await.unwrap();

            assert_eq!(store.find(&create_value("AAPL")).await.unwrap(), Some(id));
        }

        #[tokio::test]
        async fn find_nonexistent() {
            let store = $create_store;

            assert!(store.find(&create_value("AAPL")).await.unwrap().is_none());
        }

        #[tokio::test]
        async fn support_all_currencies() {
            let store = $create_store;

            for currency in Currency::ALL.iter().copied() {
                let value = ContractValue::new("AAPL".into(), currency, "SMART".into());
                let id = store.create(&value).await.unwrap();

                assert_eq!(store.get(id).await.unwrap(), value);
                assert_eq!(store.find(&value).await.unwrap(), Some(id));
            }
        }

        #[tokio::test]
        async fn distinguish_by_currency() {
            let store = $create_store;

            let usd = store.create(&create_value("AAPL")).await.unwrap();
            let eur = store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Eur,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            assert_eq!(store.find(&create_value("AAPL")).await.unwrap(), Some(usd),);
            assert_eq!(
                store
                    .find(&ContractValue::new(
                        "AAPL".into(),
                        Currency::Eur,
                        "SMART".into(),
                    ))
                    .await
                    .unwrap(),
                Some(eur),
            );
        }
    };
}

pub(crate) use contract_store_tests;
