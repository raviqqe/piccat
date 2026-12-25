use super::build_contract;
use crate::external_broker_client::{ContractDetails, ExternalBrokerClientError};
use core::time::Duration;
use ibapi::{
    Client, Error,
    contracts::{ContractDetails as IbContractDetails, MarketRule},
};
use piccat_core::{Cache, ContractValue, PriceIncrement, SecurityType};
use rust_decimal::Decimal;
use tokio::time::timeout;
use tracing::warn;

const KEY_NAMESPACE: &[&str] = &["interactive_brokers"];
const CONTRACT_DETAILS_KEY_KIND: &str = "contract_details";
const TTL: Duration = Duration::from_hours(1);
const FETCH_TIMEOUT: Duration = Duration::from_secs(5);
const NO_SECURITY_DEFINITION_CODE: i32 = 200;
const SMART_EXCHANGE: &str = "SMART";
const ETF_STOCK_TYPE: &str = "ETF";

pub(super) async fn contract_details(
    client: &Client,
    cache: &(dyn Cache + Send + Sync),
    contract: &ContractValue,
) -> Result<Option<ContractDetails>, ExternalBrokerClientError> {
    cache_details(cache, &contract_details_key(contract), || {
        fetch_details(client, contract)
    })
    .await
}

async fn cache_details(
    cache: &(dyn Cache + Send + Sync),
    key: &str,
    fetch: impl AsyncFnOnce() -> Result<Option<ContractDetails>, ExternalBrokerClientError>,
) -> Result<Option<ContractDetails>, ExternalBrokerClientError> {
    if let Some(details) = cache.get(key).await?.and_then(|value| {
        serde_json::from_str(&value)
            .inspect_err(|error| warn!(key, %error, "invalid cached contract details"))
            .ok()
    }) {
        return Ok(Some(details));
    }

    let details = timeout(FETCH_TIMEOUT, fetch()).await??;

    if let Some(details) = &details {
        cache
            .set(key, &serde_json::to_string(details)?, Some(TTL))
            .await?;
    }

    Ok(details)
}

async fn fetch_details(
    client: &Client,
    contract: &ContractValue,
) -> Result<Option<ContractDetails>, ExternalBrokerClientError> {
    let Some(details) = select_details(
        contract,
        client
            .contract_details(&build_contract(contract))
            .fetch()
            .await,
    )?
    else {
        return Ok(None);
    };

    Ok(Some(convert_details(
        &details,
        &client.market_rule(market_rule_id(&details)?).await?,
    )?))
}

fn select_details(
    contract: &ContractValue,
    result: Result<Vec<IbContractDetails>, Error>,
) -> Result<Option<IbContractDetails>, ExternalBrokerClientError> {
    Ok(
        match <[_; 1]>::try_from(match result {
            Err(Error::Notice(notice)) if notice.code == NO_SECURITY_DEFINITION_CODE => vec![],
            result => result?,
        }) {
            Ok([details]) => Some(details),
            Err(details) => {
                warn!(
                    symbol = contract.symbol(),
                    currency = %contract.currency(),
                    count = details.len(),
                    "contract details not available",
                );

                None
            }
        },
    )
}

// Orders are smart-routed, and TWS checks their prices against the rule of the
// exchange they are sent to rather than the one of the listing exchange.
fn market_rule_id(details: &IbContractDetails) -> Result<i32, ExternalBrokerClientError> {
    details.market_rule_id(SMART_EXCHANGE).ok_or_else(|| {
        ExternalBrokerClientError::new(format!(
            "market rule not available for {} on {SMART_EXCHANGE}",
            details.contract.symbol,
        ))
    })
}

fn convert_details(
    details: &IbContractDetails,
    rule: &MarketRule,
) -> Result<ContractDetails, ExternalBrokerClientError> {
    if rule.price_increments.is_empty() {
        return Err(ExternalBrokerClientError::new(format!(
            "price increments not available in market rule {}",
            rule.market_rule_id,
        )));
    }

    Ok(ContractDetails::new(
        if details.stock_type == ETF_STOCK_TYPE {
            SecurityType::Etf
        } else {
            SecurityType::Stock
        },
        rule.price_increments
            .iter()
            .map(|increment| {
                Ok(PriceIncrement::new(
                    increment.low_edge.try_into()?,
                    increment.increment.try_into()?,
                ))
            })
            .collect::<Result<_, ExternalBrokerClientError>>()?,
        // Stocks traded in fractions report the minimum fraction rather than a board lot.
        Some(size_increment(details)?).filter(|&size| size > Decimal::ONE),
    ))
}

fn size_increment(details: &IbContractDetails) -> Result<Decimal, ExternalBrokerClientError> {
    details
        .size_increment
        .map(Decimal::try_from)
        .transpose()?
        .filter(|&size| size > Decimal::ZERO)
        .ok_or_else(|| {
            ExternalBrokerClientError::new(format!(
                "size increment not available for {}",
                details.contract.symbol,
            ))
        })
}

fn key(parts: &[&str]) -> String {
    [KEY_NAMESPACE, parts].concat().join(":")
}

fn contract_details_key(contract: &ContractValue) -> String {
    key(&[
        CONTRACT_DETAILS_KEY_KIND,
        contract.symbol(),
        &contract.currency().to_string(),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::future::pending;
    use ibapi::{contracts::PriceIncrement as IbPriceIncrement, notices::Notice};
    use piccat_core::{Currency, MemoryCache, StubCache};
    use tokio::time::sleep;

    const KEY: &str = "key";

    fn sample_contract() -> ContractValue {
        ContractValue::new("7203".into(), Currency::Jpy, "TSEJ".into())
    }

    fn sample_details() -> ContractDetails {
        ContractDetails::new(
            SecurityType::Stock,
            vec![
                PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 1)),
                PriceIncrement::new(Decimal::new(10_000, 0), Decimal::new(5, 1)),
            ],
            Some(Decimal::new(100, 0)),
        )
    }

    fn ib_details() -> IbContractDetails {
        IbContractDetails {
            stock_type: "COMMON".into(),
            size_increment: Some(100.0),
            valid_exchanges: vec!["SMART".into(), "TSEJ".into()],
            market_rule_ids: vec![3407, 1460],
            ..Default::default()
        }
    }

    fn market_rule() -> MarketRule {
        MarketRule {
            market_rule_id: 3407,
            price_increments: vec![
                IbPriceIncrement {
                    low_edge: 0.0,
                    increment: 0.1,
                },
                IbPriceIncrement {
                    low_edge: 10_000.0,
                    increment: 0.5,
                },
            ],
        }
    }

    fn notice(code: i32) -> Error {
        Error::Notice(Notice {
            request_id: Some(1),
            code,
            message: "foo".into(),
            error_time: None,
            advanced_order_reject_json: None,
        })
    }

    mod cache_details {
        use super::*;

        #[tokio::test]
        async fn fetch_uncached_details() {
            let cache = MemoryCache::new();

            assert_eq!(
                cache_details(&cache, KEY, async || Ok(Some(sample_details())))
                    .await
                    .unwrap(),
                Some(sample_details()),
            );
        }

        #[tokio::test]
        async fn read_cached_details_without_fetching() {
            let cache = MemoryCache::new();

            cache_details(&cache, KEY, async || Ok(Some(sample_details())))
                .await
                .unwrap();

            assert_eq!(
                cache_details(&cache, KEY, async || {
                    Err(ExternalBrokerClientError::new("fetched"))
                })
                .await
                .unwrap(),
                Some(sample_details()),
            );
        }

        #[tokio::test]
        async fn cache_details_with_ttl() {
            let cache = StubCache::default();

            cache_details(&cache, KEY, async || Ok(Some(sample_details())))
                .await
                .unwrap();

            assert_eq!(cache.ttl(KEY).await, Some(Some(TTL)));
        }

        #[tokio::test]
        async fn refetch_missing_details() {
            let cache = MemoryCache::new();

            assert_eq!(
                cache_details(&cache, KEY, async || Ok(None)).await.unwrap(),
                None,
            );
            assert_eq!(
                cache_details(&cache, KEY, async || Ok(Some(sample_details())))
                    .await
                    .unwrap(),
                Some(sample_details()),
            );
        }

        #[tokio::test(start_paused = true)]
        async fn wait_for_slow_fetch() {
            assert_eq!(
                cache_details(&MemoryCache::new(), KEY, async || {
                    sleep(FETCH_TIMEOUT - Duration::from_millis(1)).await;

                    Ok(Some(sample_details()))
                })
                .await
                .unwrap(),
                Some(sample_details()),
            );
        }

        #[tokio::test]
        async fn propagate_fetch_failure() {
            let cache = MemoryCache::new();

            assert_eq!(
                cache_details(&cache, KEY, async || {
                    Err(ExternalBrokerClientError::new("foo"))
                })
                .await
                .unwrap_err()
                .to_string(),
                "foo",
            );
            assert_eq!(cache.get(KEY).await.unwrap(), None);
        }

        #[tokio::test(start_paused = true)]
        async fn time_out_stalled_fetch() {
            let cache = MemoryCache::new();

            assert_eq!(
                cache_details(&cache, KEY, pending)
                    .await
                    .unwrap_err()
                    .to_string(),
                "deadline has elapsed",
            );
            assert_eq!(cache.get(KEY).await.unwrap(), None);
        }

        #[tokio::test]
        async fn replace_invalid_details() {
            for value in ["{}", "null"] {
                let cache = MemoryCache::new();

                cache.set(KEY, value, None).await.unwrap();

                assert_eq!(
                    cache_details(&cache, KEY, async || Ok(Some(sample_details())))
                        .await
                        .unwrap(),
                    Some(sample_details()),
                );
                assert_eq!(
                    cache_details(&cache, KEY, async || {
                        Err(ExternalBrokerClientError::new("fetched"))
                    })
                    .await
                    .unwrap(),
                    Some(sample_details()),
                );
            }
        }
    }

    mod select_details {
        use super::*;

        #[test]
        fn select_single_contract() {
            assert_eq!(
                select_details(&sample_contract(), Ok(vec![ib_details()])).unwrap(),
                Some(ib_details()),
            );
        }

        #[test]
        fn skip_unknown_contract() {
            assert_eq!(
                select_details(&sample_contract(), Err(notice(NO_SECURITY_DEFINITION_CODE)))
                    .unwrap(),
                None,
            );
        }

        #[test]
        fn skip_missing_contract() {
            assert_eq!(
                select_details(&sample_contract(), Ok(vec![])).unwrap(),
                None,
            );
        }

        #[test]
        fn skip_several_contracts() {
            assert_eq!(
                select_details(&sample_contract(), Ok(vec![ib_details(), ib_details()])).unwrap(),
                None,
            );
        }

        #[test]
        fn propagate_other_notice() {
            assert_eq!(
                select_details(&sample_contract(), Err(notice(321)))
                    .unwrap_err()
                    .to_string(),
                "[321] foo",
            );
        }

        #[test]
        fn propagate_other_error() {
            assert_eq!(
                select_details(&sample_contract(), Err(Error::ConnectionReset))
                    .unwrap_err()
                    .to_string(),
                "connection reset",
            );
        }
    }

    mod market_rule_id {
        use super::*;

        #[test]
        fn select_smart_rule() {
            assert_eq!(market_rule_id(&ib_details()).unwrap(), 3407);
        }

        #[test]
        fn select_smart_rule_after_listing_exchange() {
            assert_eq!(
                market_rule_id(&IbContractDetails {
                    valid_exchanges: vec!["TSEJ".into(), "SMART".into()],
                    market_rule_ids: vec![1460, 3407],
                    ..Default::default()
                })
                .unwrap(),
                3407,
            );
        }

        #[test]
        fn reject_contract_without_smart_rule() {
            assert_eq!(
                market_rule_id(&IbContractDetails {
                    contract: build_contract(&sample_contract()),
                    valid_exchanges: vec!["TSEJ".into()],
                    market_rule_ids: vec![1460],
                    ..Default::default()
                })
                .unwrap_err()
                .to_string(),
                "market rule not available for 7203 on SMART",
            );
        }

        #[test]
        fn reject_rules_misaligned_with_exchanges() {
            assert!(
                market_rule_id(&IbContractDetails {
                    valid_exchanges: vec!["SMART".into(), "TSEJ".into()],
                    market_rule_ids: vec![3407],
                    ..Default::default()
                })
                .is_err(),
            );
        }
    }

    mod convert_details {
        use super::*;

        #[test]
        fn convert_stock() {
            assert_eq!(
                convert_details(&ib_details(), &market_rule()).unwrap(),
                sample_details(),
            );
        }

        #[test]
        fn convert_etf() {
            assert_eq!(
                convert_details(
                    &IbContractDetails {
                        stock_type: "ETF".into(),
                        ..ib_details()
                    },
                    &market_rule(),
                )
                .unwrap()
                .security_type(),
                SecurityType::Etf,
            );
        }

        #[test]
        fn convert_fractional_price_increments() {
            assert_eq!(
                convert_details(
                    &ib_details(),
                    &MarketRule {
                        market_rule_id: 557,
                        price_increments: vec![
                            IbPriceIncrement {
                                low_edge: 0.0,
                                increment: 0.0001,
                            },
                            IbPriceIncrement {
                                low_edge: 1.0,
                                increment: 0.01,
                            },
                        ],
                    },
                )
                .unwrap()
                .price_increments(),
                [
                    PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 4)),
                    PriceIncrement::new(Decimal::ONE, Decimal::new(1, 2)),
                ],
            );
        }

        #[test]
        fn skip_fractional_size_increment() {
            assert_eq!(
                convert_details(
                    &IbContractDetails {
                        size_increment: Some(0.0001),
                        ..ib_details()
                    },
                    &market_rule(),
                )
                .unwrap()
                .lot_size(),
                None,
            );
        }

        #[test]
        fn skip_size_increment_of_one() {
            assert_eq!(
                convert_details(
                    &IbContractDetails {
                        size_increment: Some(1.0),
                        ..ib_details()
                    },
                    &market_rule(),
                )
                .unwrap()
                .lot_size(),
                None,
            );
        }

        #[test]
        fn reject_missing_size_increment() {
            assert_eq!(
                convert_details(
                    &IbContractDetails {
                        contract: build_contract(&sample_contract()),
                        size_increment: None,
                        ..ib_details()
                    },
                    &market_rule(),
                )
                .unwrap_err()
                .to_string(),
                "size increment not available for 7203",
            );
        }

        #[test]
        fn reject_non_positive_size_increment() {
            for increment in [0.0, -1.0] {
                assert!(
                    convert_details(
                        &IbContractDetails {
                            size_increment: Some(increment),
                            ..ib_details()
                        },
                        &market_rule(),
                    )
                    .is_err(),
                );
            }
        }

        #[test]
        fn reject_empty_price_increments() {
            assert_eq!(
                convert_details(
                    &ib_details(),
                    &MarketRule {
                        market_rule_id: 3407,
                        price_increments: vec![],
                    },
                )
                .unwrap_err()
                .to_string(),
                "price increments not available in market rule 3407",
            );
        }

        #[test]
        fn reject_non_finite_price_increment() {
            for increment in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
                assert!(
                    convert_details(
                        &ib_details(),
                        &MarketRule {
                            market_rule_id: 3407,
                            price_increments: vec![IbPriceIncrement {
                                low_edge: 0.0,
                                increment,
                            }],
                        },
                    )
                    .is_err(),
                );
            }
        }

        #[test]
        fn reject_non_finite_size_increment() {
            for increment in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
                assert!(
                    convert_details(
                        &IbContractDetails {
                            size_increment: Some(increment),
                            ..ib_details()
                        },
                        &market_rule(),
                    )
                    .is_err(),
                );
            }
        }
    }

    mod contract_details_key {
        use super::*;

        #[test]
        fn join_symbol_and_currency() {
            assert_eq!(
                contract_details_key(&sample_contract()),
                "interactive_brokers:contract_details:7203:JPY",
            );
        }
    }
}
