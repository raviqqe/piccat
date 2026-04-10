macro_rules! contract_store_tests {
    ($create_store:expr) => {
        use crate::{ContractId, ContractStore, ContractValue, Currency};

        #[tokio::test]
        async fn create() {
            let store = $create_store;

            let contract = store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            assert!(contract.id().value() > 0);
            assert_eq!(contract.symbol(), "AAPL");
            assert_eq!(contract.currency(), Currency::Usd);
            assert_eq!(contract.exchange(), "SMART");
        }

        #[tokio::test]
        async fn assign_increasing_ids() {
            let store = $create_store;

            let first = store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();
            let second = store
                .create(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            assert!(first.id().value() > 0);
            assert!(second.id().value() > first.id().value());
        }

        #[tokio::test]
        async fn get() {
            let store = $create_store;
            let created = store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            assert_eq!(store.get(created.id()).await.unwrap(), created);
        }

        #[tokio::test]
        async fn get_nonexistent() {
            let store = $create_store;

            assert!(store.get(ContractId::new(u32::MAX)).await.is_err());
        }

        #[tokio::test]
        async fn find() {
            let store = $create_store;
            let created = store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            assert_eq!(
                store
                    .find("AAPL", Currency::Usd, "SMART")
                    .await
                    .unwrap()
                    .unwrap(),
                created,
            );
        }

        #[tokio::test]
        async fn find_nonexistent() {
            let store = $create_store;

            assert!(
                store
                    .find("AAPL", Currency::Usd, "SMART")
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn distinguish_by_currency() {
            let store = $create_store;

            let usd = store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();
            let eur = store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Eur,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            assert_eq!(
                store
                    .find("AAPL", Currency::Usd, "SMART")
                    .await
                    .unwrap()
                    .unwrap(),
                usd,
            );
            assert_eq!(
                store
                    .find("AAPL", Currency::Eur, "SMART")
                    .await
                    .unwrap()
                    .unwrap(),
                eur,
            );
        }
    };
}

pub(crate) use contract_store_tests;
