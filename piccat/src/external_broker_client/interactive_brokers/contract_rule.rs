use super::{build_contract, cache_key::cache_key};
use crate::external_broker_client::{ContractRule, ExternalBrokerClientError};
use core::time::Duration;
use ibapi::{
    Client,
    contracts::{ContractDetails, MarketRule},
};
use piccat_core::{Cache, ContractValue, PriceIncrement};
use rust_decimal::Decimal;
use tokio::time::timeout;
use tracing::warn;

const CONTRACT_RULE_KEY_KIND: &str = "contract_rule";
const TTL: Duration = Duration::from_hours(1);
const FETCH_TIMEOUT: Duration = Duration::from_secs(5);
const SMART_EXCHANGE: &str = "SMART";

pub(super) async fn contract_rule(
    client: &Client,
    cache: &(dyn Cache + Send + Sync),
    contract: &ContractValue,
) -> Result<ContractRule, ExternalBrokerClientError> {
    cache_contract_rule(cache, &contract_rule_key(contract), || {
        fetch_contract_rule(client, contract)
    })
    .await
}

async fn cache_contract_rule(
    cache: &(dyn Cache + Send + Sync),
    key: &str,
    fetch: impl AsyncFnOnce() -> Result<ContractRule, ExternalBrokerClientError>,
) -> Result<ContractRule, ExternalBrokerClientError> {
    if let Some(rule) = cache.get(key).await?.and_then(|value| {
        serde_json::from_str(&value)
            .inspect_err(|error| warn!(key, %error, "invalid cached contract rule"))
            .ok()
    }) {
        return Ok(rule);
    }

    let rule = timeout(FETCH_TIMEOUT, fetch()).await??;

    cache
        .set(key, &serde_json::to_string(&rule)?, Some(TTL))
        .await?;

    Ok(rule)
}

async fn fetch_contract_rule(
    client: &Client,
    contract: &ContractValue,
) -> Result<ContractRule, ExternalBrokerClientError> {
    let details = select_details(
        client
            .contract_details(&build_contract(contract))
            .fetch()
            .await?,
    )?;

    convert_contract_rule(
        &details,
        &client.market_rule(market_rule_id(&details)?).await?,
    )
}

fn select_details(
    details: Vec<ContractDetails>,
) -> Result<ContractDetails, ExternalBrokerClientError> {
    <[_; 1]>::try_from(details)
        .map(|[details]| details)
        .map_err(|details| {
            ExternalBrokerClientError::new(format!(
                "one contract expected but {} found",
                details.len(),
            ))
        })
}

// Orders are smart-routed, and TWS checks their prices against the market rule of the
// exchange they are sent to rather than the one of the listing exchange.
fn market_rule_id(details: &ContractDetails) -> Result<i32, ExternalBrokerClientError> {
    details.market_rule_id(SMART_EXCHANGE).ok_or_else(|| {
        ExternalBrokerClientError::new(format!(
            "market rule not available for {} on {SMART_EXCHANGE}",
            details.contract.symbol,
        ))
    })
}

fn convert_contract_rule(
    details: &ContractDetails,
    market_rule: &MarketRule,
) -> Result<ContractRule, ExternalBrokerClientError> {
    if market_rule.price_increments.is_empty() {
        return Err(ExternalBrokerClientError::new(format!(
            "price increments not available in market rule {}",
            market_rule.market_rule_id,
        )));
    }

    Ok(ContractRule::new(
        market_rule
            .price_increments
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

fn size_increment(details: &ContractDetails) -> Result<Decimal, ExternalBrokerClientError> {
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

fn contract_rule_key(contract: &ContractValue) -> String {
    cache_key(&[
        CONTRACT_RULE_KEY_KIND,
        contract.symbol(),
        &contract.currency().to_string(),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::future::pending;
    use ibapi::contracts::PriceIncrement as IbPriceIncrement;
    use piccat_core::{Currency, MemoryCache, StubCache};
    use tokio::time::sleep;

    const KEY: &str = "key";

    fn sample_contract() -> ContractValue {
        ContractValue::new("7203".into(), Currency::Jpy, "TSEJ".into())
    }

    fn sample_contract_rule() -> ContractRule {
        ContractRule::new(
            vec![
                PriceIncrement::new(Decimal::ZERO, Decimal::new(1, 1)),
                PriceIncrement::new(Decimal::new(10_000, 0), Decimal::new(5, 1)),
            ],
            Some(Decimal::new(100, 0)),
        )
    }

    fn sample_contract_details() -> ContractDetails {
        ContractDetails {
            size_increment: Some(100.0),
            valid_exchanges: vec!["SMART".into(), "TSEJ".into()],
            market_rule_ids: vec![3407, 1460],
            ..Default::default()
        }
    }

    fn sample_market_rule() -> MarketRule {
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

    mod cache_contract_rule {
        use super::*;

        #[tokio::test]
        async fn fetch_uncached_rule() {
            let cache = MemoryCache::new();

            assert_eq!(
                cache_contract_rule(&cache, KEY, async || Ok(sample_contract_rule()))
                    .await
                    .unwrap(),
                sample_contract_rule(),
            );
        }

        #[tokio::test]
        async fn read_cached_rule_without_fetching() {
            let cache = MemoryCache::new();

            cache_contract_rule(&cache, KEY, async || Ok(sample_contract_rule()))
                .await
                .unwrap();

            assert_eq!(
                cache_contract_rule(&cache, KEY, async || {
                    Err(ExternalBrokerClientError::new("fetched"))
                })
                .await
                .unwrap(),
                sample_contract_rule(),
            );
        }

        #[tokio::test]
        async fn cache_rule_with_ttl() {
            let cache = StubCache::default();

            cache_contract_rule(&cache, KEY, async || Ok(sample_contract_rule()))
                .await
                .unwrap();

            assert_eq!(cache.ttl(KEY).await, Some(Some(TTL)));
        }

        #[tokio::test(start_paused = true)]
        async fn wait_for_slow_fetch() {
            assert_eq!(
                cache_contract_rule(&MemoryCache::new(), KEY, async || {
                    sleep(FETCH_TIMEOUT - Duration::from_millis(1)).await;

                    Ok(sample_contract_rule())
                })
                .await
                .unwrap(),
                sample_contract_rule(),
            );
        }

        #[tokio::test]
        async fn propagate_fetch_failure() {
            let cache = MemoryCache::new();

            assert_eq!(
                cache_contract_rule(&cache, KEY, async || {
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
                cache_contract_rule(&cache, KEY, pending)
                    .await
                    .unwrap_err()
                    .to_string(),
                "deadline has elapsed",
            );
            assert_eq!(cache.get(KEY).await.unwrap(), None);
        }

        #[tokio::test]
        async fn replace_invalid_rule() {
            let cache = MemoryCache::new();

            cache.set(KEY, "{}", None).await.unwrap();

            assert_eq!(
                cache_contract_rule(&cache, KEY, async || Ok(sample_contract_rule()))
                    .await
                    .unwrap(),
                sample_contract_rule(),
            );
            assert_eq!(
                cache_contract_rule(&cache, KEY, async || {
                    Err(ExternalBrokerClientError::new("fetched"))
                })
                .await
                .unwrap(),
                sample_contract_rule(),
            );
        }
    }

    mod select_details {
        use super::*;

        #[test]
        fn select_single_contract() {
            assert_eq!(
                select_details(vec![sample_contract_details()]).unwrap(),
                sample_contract_details(),
            );
        }

        #[test]
        fn reject_no_contract() {
            assert_eq!(
                select_details(vec![]).unwrap_err().to_string(),
                "one contract expected but 0 found",
            );
        }

        #[test]
        fn reject_multiple_contracts() {
            assert_eq!(
                select_details(vec![sample_contract_details(), sample_contract_details()])
                    .unwrap_err()
                    .to_string(),
                "one contract expected but 2 found",
            );
        }
    }

    mod market_rule_id {
        use super::*;

        #[test]
        fn select_smart_rule() {
            assert_eq!(market_rule_id(&sample_contract_details()).unwrap(), 3407);
        }

        #[test]
        fn select_smart_rule_after_listing_exchange() {
            assert_eq!(
                market_rule_id(&ContractDetails {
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
                market_rule_id(&ContractDetails {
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
                market_rule_id(&ContractDetails {
                    valid_exchanges: vec!["SMART".into(), "TSEJ".into()],
                    market_rule_ids: vec![3407],
                    ..Default::default()
                })
                .is_err(),
            );
        }
    }

    mod convert_contract_rule {
        use super::*;

        #[test]
        fn convert_contract_details() {
            assert_eq!(
                convert_contract_rule(&sample_contract_details(), &sample_market_rule()).unwrap(),
                sample_contract_rule(),
            );
        }

        #[test]
        fn convert_fractional_price_increments() {
            assert_eq!(
                convert_contract_rule(
                    &sample_contract_details(),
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
                convert_contract_rule(
                    &ContractDetails {
                        size_increment: Some(0.0001),
                        ..sample_contract_details()
                    },
                    &sample_market_rule(),
                )
                .unwrap()
                .lot_size(),
                None,
            );
        }

        #[test]
        fn skip_size_increment_of_one() {
            assert_eq!(
                convert_contract_rule(
                    &ContractDetails {
                        size_increment: Some(1.0),
                        ..sample_contract_details()
                    },
                    &sample_market_rule(),
                )
                .unwrap()
                .lot_size(),
                None,
            );
        }

        #[test]
        fn reject_missing_size_increment() {
            assert_eq!(
                convert_contract_rule(
                    &ContractDetails {
                        contract: build_contract(&sample_contract()),
                        size_increment: None,
                        ..sample_contract_details()
                    },
                    &sample_market_rule(),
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
                    convert_contract_rule(
                        &ContractDetails {
                            size_increment: Some(increment),
                            ..sample_contract_details()
                        },
                        &sample_market_rule(),
                    )
                    .is_err(),
                );
            }
        }

        #[test]
        fn reject_empty_price_increments() {
            assert_eq!(
                convert_contract_rule(
                    &sample_contract_details(),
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
                    convert_contract_rule(
                        &sample_contract_details(),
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
                    convert_contract_rule(
                        &ContractDetails {
                            size_increment: Some(increment),
                            ..sample_contract_details()
                        },
                        &sample_market_rule(),
                    )
                    .is_err(),
                );
            }
        }
    }

    mod contract_rule_key {
        use super::*;

        #[test]
        fn join_symbol_and_currency() {
            assert_eq!(
                contract_rule_key(&sample_contract()),
                "interactive_brokers:contract_rule:7203:JPY",
            );
        }
    }
}
