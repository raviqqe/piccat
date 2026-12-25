macro_rules! contract_store_tests {
    ($create_store:expr) => {
        use crate::contract_store::ContractStore;
        use jiff::civil::date;
        use piccat_core::{ContractId, ContractValue, Currency, OptionRight, SecurityType};
        use rust_decimal::Decimal;

        fn value(symbol: &str) -> ContractValue {
            value_with_security_type(symbol, SecurityType::Stock)
        }

        fn value_with_security_type(symbol: &str, security_type: SecurityType) -> ContractValue {
            ContractValue::new(symbol.into(), Currency::Usd, "SMART".into(), security_type)
        }

        fn future() -> SecurityType {
            SecurityType::Future {
                last_trading_day: date(2026, 12, 18),
                multiplier: Decimal::new(1, 1),
                trading_class: "MBT".into(),
            }
        }

        fn option() -> SecurityType {
            SecurityType::Option {
                last_trading_day: date(2026, 12, 18),
                strike: Decimal::new(6000, 0),
                right: OptionRight::Call,
                multiplier: Decimal::new(100, 0),
                trading_class: "SPX".into(),
            }
        }

        #[tokio::test]
        async fn create() {
            let store = $create_store;

            assert!(store.create(&value("AAPL")).await.unwrap().value() > 0);
        }

        #[tokio::test]
        async fn assign_increasing_ids() {
            let store = $create_store;

            let first = store.create(&value("AAPL")).await.unwrap();
            let second = store.create(&value("MSFT")).await.unwrap();

            assert!(first.value() > 0);
            assert!(second.value() > first.value());
        }

        #[tokio::test]
        async fn return_existing_id() {
            let store = $create_store;

            for security_type in [future(), option(), SecurityType::Stock] {
                let value = value_with_security_type("SPX", security_type);
                let id = store.create(&value).await.unwrap();

                assert_eq!(store.create(&value).await.unwrap(), id);
                assert_eq!(store.find(&value).await.unwrap(), Some(id));
            }
        }

        #[tokio::test]
        async fn get() {
            let store = $create_store;
            let id = store.create(&value("AAPL")).await.unwrap();

            assert_eq!(store.get(id).await.unwrap(), value("AAPL"));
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
            let id = store.create(&value("AAPL")).await.unwrap();

            assert_eq!(store.list(&[id]).await.unwrap(), vec![(id, value("AAPL"))]);
        }

        #[tokio::test]
        async fn list_multiple() {
            let store = $create_store;
            let first = store.create(&value("AAPL")).await.unwrap();
            let second = store.create(&value("MSFT")).await.unwrap();

            let mut contracts = store.list(&[first, second]).await.unwrap();
            contracts.sort_by_key(|&(id, _)| id);

            assert_eq!(
                contracts,
                vec![(first, value("AAPL")), (second, value("MSFT"))],
            );
        }

        #[tokio::test]
        async fn list_skip_unknown_ids() {
            let store = $create_store;
            let id = store.create(&value("AAPL")).await.unwrap();

            assert_eq!(
                store.list(&[id, ContractId::new(999)]).await.unwrap(),
                vec![(id, value("AAPL"))],
            );
        }

        #[tokio::test]
        async fn find() {
            let store = $create_store;
            let id = store.create(&value("AAPL")).await.unwrap();

            assert_eq!(store.find(&value("AAPL")).await.unwrap(), Some(id));
        }

        #[tokio::test]
        async fn find_nonexistent() {
            let store = $create_store;

            assert!(store.find(&value("AAPL")).await.unwrap().is_none());
        }

        #[tokio::test]
        async fn support_all_currencies() {
            let store = $create_store;

            for currency in Currency::ALL.iter().copied() {
                let value = ContractValue::new(
                    "AAPL".into(),
                    currency,
                    "SMART".into(),
                    SecurityType::Stock,
                );
                let id = store.create(&value).await.unwrap();

                assert_eq!(store.get(id).await.unwrap(), value);
                assert_eq!(store.find(&value).await.unwrap(), Some(id));
            }
        }

        #[tokio::test]
        async fn distinguish_by_currency() {
            let store = $create_store;

            let usd = store.create(&value("AAPL")).await.unwrap();
            let eur = store
                .create(&ContractValue::new(
                    "AAPL".into(),
                    Currency::Eur,
                    "SMART".into(),
                    SecurityType::Stock,
                ))
                .await
                .unwrap();

            assert_eq!(store.find(&value("AAPL")).await.unwrap(), Some(usd));
            assert_eq!(
                store
                    .find(&ContractValue::new(
                        "AAPL".into(),
                        Currency::Eur,
                        "SMART".into(),
                        SecurityType::Stock,
                    ))
                    .await
                    .unwrap(),
                Some(eur),
            );
        }

        #[tokio::test]
        async fn support_all_security_types() {
            let store = $create_store;

            for security_type in [
                future(),
                option(),
                SecurityType::Option {
                    last_trading_day: date(2026, 12, 18),
                    strike: Decimal::new(425, 2),
                    right: OptionRight::Put,
                    multiplier: Decimal::new(5000, 0),
                    trading_class: "OZC".into(),
                },
                SecurityType::Stock,
            ] {
                let value = value_with_security_type("SPX", security_type);
                let id = store.create(&value).await.unwrap();

                assert_eq!(store.get(id).await.unwrap(), value);
                assert_eq!(store.list(&[id]).await.unwrap(), vec![(id, value)]);
            }
        }

        #[tokio::test]
        async fn distinguish_by_security_type() {
            let store = $create_store;
            let values = [
                SecurityType::Stock,
                future(),
                SecurityType::Future {
                    last_trading_day: date(2027, 1, 29),
                    multiplier: Decimal::new(1, 1),
                    trading_class: "MBT".into(),
                },
                SecurityType::Future {
                    last_trading_day: date(2026, 12, 18),
                    multiplier: Decimal::new(5, 0),
                    trading_class: "MBT".into(),
                },
                SecurityType::Future {
                    last_trading_day: date(2026, 12, 18),
                    multiplier: Decimal::new(1, 1),
                    trading_class: "BTC".into(),
                },
                option(),
                SecurityType::Option {
                    last_trading_day: date(2026, 12, 31),
                    strike: Decimal::new(6000, 0),
                    right: OptionRight::Call,
                    multiplier: Decimal::new(100, 0),
                    trading_class: "SPX".into(),
                },
                SecurityType::Option {
                    last_trading_day: date(2026, 12, 18),
                    strike: Decimal::new(60_005, 1),
                    right: OptionRight::Call,
                    multiplier: Decimal::new(100, 0),
                    trading_class: "SPX".into(),
                },
                SecurityType::Option {
                    last_trading_day: date(2026, 12, 18),
                    strike: Decimal::new(6000, 0),
                    right: OptionRight::Put,
                    multiplier: Decimal::new(100, 0),
                    trading_class: "SPX".into(),
                },
                SecurityType::Option {
                    last_trading_day: date(2026, 12, 18),
                    strike: Decimal::new(6000, 0),
                    right: OptionRight::Call,
                    multiplier: Decimal::new(10, 0),
                    trading_class: "SPX".into(),
                },
                SecurityType::Option {
                    last_trading_day: date(2026, 12, 18),
                    strike: Decimal::new(6000, 0),
                    right: OptionRight::Call,
                    multiplier: Decimal::new(100, 0),
                    trading_class: "SPXW".into(),
                },
            ]
            .map(|security_type| value_with_security_type("SPX", security_type));
            let mut ids = vec![];

            for value in &values {
                assert_eq!(store.find(value).await.unwrap(), None);

                ids.push(store.create(value).await.unwrap());
            }

            for (value, &id) in values.iter().zip(&ids) {
                assert_eq!(store.find(value).await.unwrap(), Some(id));
            }

            ids.sort();
            ids.dedup();

            assert_eq!(ids.len(), values.len());
        }

        #[tokio::test]
        async fn ignore_decimal_scales() {
            let store = $create_store;
            let id = store
                .create(&value_with_security_type("SPX", option()))
                .await
                .unwrap();
            let value = value_with_security_type(
                "SPX",
                SecurityType::Option {
                    last_trading_day: date(2026, 12, 18),
                    strike: Decimal::new(600_000, 2),
                    right: OptionRight::Call,
                    multiplier: Decimal::new(1000, 1),
                    trading_class: "SPX".into(),
                },
            );

            assert_eq!(store.find(&value).await.unwrap(), Some(id));
            assert_eq!(store.create(&value).await.unwrap(), id);
        }
    };
}

pub(crate) use contract_store_tests;
