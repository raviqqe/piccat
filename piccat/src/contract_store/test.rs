macro_rules! contract_store_tests {
    ($create_store:expr) => {
        use crate::contract_store::ContractStore;
        use piccat_core::{ContractId, ContractValue, Currency};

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
        async fn list_empty() {
            let store = $create_store;

            assert_eq!(store.list(&[]).await.unwrap(), vec![]);
        }

        #[tokio::test]
        async fn list_single() {
            let store = $create_store;
            let contract = store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            assert_eq!(store.list(&[contract.id()]).await.unwrap(), vec![contract],);
        }

        #[tokio::test]
        async fn list_multiple() {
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

            let mut contracts = store.list(&[first.id(), second.id()]).await.unwrap();
            contracts.sort_by_key(|contract| contract.id());

            assert_eq!(contracts, vec![first, second]);
        }

        #[tokio::test]
        async fn list_skip_unknown_ids() {
            let store = $create_store;
            let contract = store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();

            assert_eq!(
                store
                    .list(&[contract.id(), ContractId::new(999)])
                    .await
                    .unwrap(),
                vec![contract],
            );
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
                    .find(&ContractValue::new(
                        "AAPL".into(),
                        Currency::Usd,
                        "SMART".into(),
                    ))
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
                    .find(&ContractValue::new(
                        "AAPL".into(),
                        Currency::Usd,
                        "SMART".into(),
                    ))
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn support_all_currencies() {
            let store = $create_store;

            for currency in Currency::ALL.iter().copied() {
                let created = store
                    .create(&ContractValue::new("AAPL".into(), currency, "SMART".into()))
                    .await
                    .unwrap();

                assert_eq!(created.currency(), currency);
                assert_eq!(store.get(created.id()).await.unwrap(), created);
                assert_eq!(
                    store
                        .find(&ContractValue::new("AAPL".into(), currency, "SMART".into()))
                        .await
                        .unwrap()
                        .unwrap(),
                    created,
                );
            }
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
                    .find(&ContractValue::new(
                        "AAPL".into(),
                        Currency::Usd,
                        "SMART".into(),
                    ))
                    .await
                    .unwrap()
                    .unwrap(),
                usd,
            );
            assert_eq!(
                store
                    .find(&ContractValue::new(
                        "AAPL".into(),
                        Currency::Eur,
                        "SMART".into(),
                    ))
                    .await
                    .unwrap()
                    .unwrap(),
                eur,
            );
        }
    };
}

pub(crate) use contract_store_tests;
