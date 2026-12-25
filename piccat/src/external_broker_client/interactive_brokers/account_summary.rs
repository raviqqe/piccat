use super::{convert_gap, process_notice};
use crate::external_broker_client::ExternalBrokerClientError;
use alloc::{collections::BTreeMap, sync::Arc};
use core::time::Duration;
use futures::{StreamExt, future::try_join_all};
use ibapi::{
    Client,
    accounts::{AccountSummary, AccountSummaryResult, AccountSummaryTags},
    subscriptions::SubscriptionItem,
};
use piccat_core::{Cache, Currency, Money};
use rust_decimal::Decimal;
use std::sync::LazyLock;
use tracing::debug;

const KEY_NAMESPACE: &[&str] = &["interactive_brokers"];
const CASH_BALANCE_KEY_KIND: &str = "cash";
const SETTLED_CASH_KEY_KIND: &str = "settled_cash";
const BUYING_POWER_KEY_KIND: &str = "buying_power";
const CASH_BALANCE_TAG: &str = "$LEDGER-CashBalance";
const TTL: Duration = Duration::from_hours(2 * 7 * 24);

static TAGS: LazyLock<Vec<&'static str>> = LazyLock::new(|| {
    [
        AccountSummaryTags::SETTLED_CASH,
        AccountSummaryTags::BUYING_POWER,
    ]
    .into_iter()
    .chain(
        Currency::ALL
            .iter()
            .map(|currency| &*format!("$LEDGER:{currency}").leak()),
    )
    .collect()
});

pub(super) async fn cash_balance(
    cache: &(dyn Cache + Send + Sync),
    account: &str,
) -> Result<BTreeMap<Currency, Decimal>, ExternalBrokerClientError> {
    Ok(
        try_join_all(Currency::ALL.iter().map(|&currency| async move {
            Ok::<_, ExternalBrokerClientError>(
                cache
                    .get(&balance_key(account, &currency.to_string()))
                    .await?
                    .map(|value| value.parse())
                    .transpose()?
                    .map(|value| (currency, value)),
            )
        }))
        .await?
        .into_iter()
        .flatten()
        .collect::<BTreeMap<_, _>>(),
    )
}

pub(super) async fn settled_cash(
    cache: &(dyn Cache + Send + Sync),
    account: &str,
) -> Result<Option<Money>, ExternalBrokerClientError> {
    read_money(cache, &settled_cash_key(account)).await
}

pub(super) async fn buying_power(
    cache: &(dyn Cache + Send + Sync),
    account: &str,
) -> Result<Money, ExternalBrokerClientError> {
    read_money(cache, &buying_power_key(account))
        .await?
        .ok_or_else(|| {
            ExternalBrokerClientError::new(format!(
                "buying power not available for account {account}",
            ))
        })
}

async fn read_money(
    cache: &(dyn Cache + Send + Sync),
    key: &str,
) -> Result<Option<Money>, ExternalBrokerClientError> {
    Ok(cache
        .get(key)
        .await?
        .map(|value| serde_json::from_str(&value))
        .transpose()?)
}

pub(super) async fn subscribe_account_summary(
    client: Arc<Client>,
    cache: Arc<dyn Cache + Send + Sync>,
) -> Result<(), ExternalBrokerClientError> {
    let mut subscription = client.account_summary("All", &TAGS).await?;

    while let Some(item) = subscription.next().await.transpose()? {
        match item {
            SubscriptionItem::Data(result) => write_account_summary(cache.as_ref(), result).await?,
            SubscriptionItem::Notice(notice) => process_notice(&notice, "account summary")?,
            SubscriptionItem::Gap(gap) => return Err(convert_gap(gap, "account summary")),
        }
    }

    Ok(())
}

async fn write_account_summary(
    cache: &(dyn Cache + Send + Sync),
    result: AccountSummaryResult,
) -> Result<(), ExternalBrokerClientError> {
    match result {
        AccountSummaryResult::Summary(summary) => match summary.tag.as_str() {
            CASH_BALANCE_TAG => {
                cache
                    .set(
                        &balance_key(&summary.account, &summary.currency),
                        &summary.value,
                        Some(TTL),
                    )
                    .await?;
            }
            AccountSummaryTags::SETTLED_CASH => {
                write_money(cache, &settled_cash_key(&summary.account), &summary).await?;
            }
            AccountSummaryTags::BUYING_POWER => {
                write_money(cache, &buying_power_key(&summary.account), &summary).await?;
            }
            _ => debug!(tag = %summary.tag, "account summary result skipped"),
        },
        AccountSummaryResult::End => {}
    }

    Ok(())
}

async fn write_money(
    cache: &(dyn Cache + Send + Sync),
    key: &str,
    summary: &AccountSummary,
) -> Result<(), ExternalBrokerClientError> {
    Ok(cache
        .set(
            key,
            &serde_json::to_string(&Money::new(
                summary.value.parse()?,
                summary.currency.parse()?,
            ))?,
            Some(TTL),
        )
        .await?)
}

fn key(parts: &[&str]) -> String {
    [KEY_NAMESPACE, parts].concat().join(":")
}

fn balance_key(account: &str, currency: &str) -> String {
    key(&[CASH_BALANCE_KEY_KIND, account, currency])
}

fn settled_cash_key(account: &str) -> String {
    key(&[SETTLED_CASH_KEY_KIND, account])
}

fn buying_power_key(account: &str) -> String {
    key(&[BUYING_POWER_KEY_KIND, account])
}

#[cfg(test)]
mod tests {
    use super::*;
    use piccat_core::{MemoryCache, StubCache};

    fn summary(account: &str, tag: &str, currency: &str, value: &str) -> AccountSummaryResult {
        AccountSummaryResult::Summary(AccountSummary {
            account: account.to_owned(),
            tag: tag.to_owned(),
            currency: currency.to_owned(),
            value: value.to_owned(),
        })
    }

    fn balances<const N: usize>(entries: [(&str, &str); N]) -> BTreeMap<Currency, Decimal> {
        entries
            .into_iter()
            .map(|(currency, value)| (currency.parse().unwrap(), value.parse().unwrap()))
            .collect()
    }

    async fn drive(
        cache: &(dyn Cache + Send + Sync),
        results: impl IntoIterator<Item = AccountSummaryResult>,
    ) {
        for result in results {
            write_account_summary(cache, result).await.unwrap();
        }
    }

    #[tokio::test]
    async fn cache_balances() {
        let cache = MemoryCache::new();

        drive(
            &cache,
            [
                summary("U1", CASH_BALANCE_TAG, "USD", "100"),
                summary("U1", CASH_BALANCE_TAG, "EUR", "50"),
            ],
        )
        .await;

        assert_eq!(
            cash_balance(&cache, "U1").await.unwrap(),
            balances([("USD", "100"), ("EUR", "50")]),
        );
    }

    #[tokio::test]
    async fn cache_balance_with_ledger_prefixed_tag() {
        let cache = MemoryCache::new();

        drive(&cache, [summary("U1", "$LEDGER-CashBalance", "USD", "100")]).await;

        assert_eq!(
            cash_balance(&cache, "U1").await.unwrap(),
            balances([("USD", "100")]),
        );
    }

    #[tokio::test]
    async fn cache_balance_with_ttl() {
        let cache = StubCache::default();

        drive(&cache, [summary("U1", CASH_BALANCE_TAG, "USD", "100")]).await;

        assert_eq!(cache.ttl(&balance_key("U1", "USD")).await, Some(Some(TTL)));
    }

    #[tokio::test]
    async fn update_balance() {
        let cache = MemoryCache::new();

        drive(
            &cache,
            [
                summary("U1", CASH_BALANCE_TAG, "USD", "100"),
                summary("U1", CASH_BALANCE_TAG, "USD", "200"),
            ],
        )
        .await;

        assert_eq!(
            cash_balance(&cache, "U1").await.unwrap(),
            balances([("USD", "200")]),
        );
    }

    #[tokio::test]
    async fn cache_zeroed_balance() {
        let cache = MemoryCache::new();

        drive(
            &cache,
            [
                summary("U1", CASH_BALANCE_TAG, "USD", "100"),
                summary("U1", CASH_BALANCE_TAG, "USD", "0"),
            ],
        )
        .await;

        assert_eq!(
            cash_balance(&cache, "U1").await.unwrap(),
            balances([("USD", "0")]),
        );
    }

    #[tokio::test]
    async fn ignore_non_cash_balance_tags() {
        let cache = MemoryCache::new();

        drive(
            &cache,
            [
                summary("U1", "NetLiquidation", "USD", "999"),
                summary("U1", CASH_BALANCE_TAG, "USD", "100"),
            ],
        )
        .await;

        assert_eq!(
            cash_balance(&cache, "U1").await.unwrap(),
            balances([("USD", "100")]),
        );
    }

    #[tokio::test]
    async fn ignore_total_cash_balance_tag() {
        let cache = MemoryCache::new();

        drive(
            &cache,
            [
                summary("U1", CASH_BALANCE_TAG, "USD", "100"),
                summary("U1", "$LEDGER-TotalCashBalance", "USD", "999"),
            ],
        )
        .await;

        assert_eq!(
            cash_balance(&cache, "U1").await.unwrap(),
            balances([("USD", "100")]),
        );
    }

    #[tokio::test]
    async fn ignore_cash_balance_tag_without_ledger_prefix() {
        let cache = MemoryCache::new();

        drive(&cache, [summary("U1", "CashBalance", "USD", "100")]).await;

        assert_eq!(cash_balance(&cache, "U1").await.unwrap(), balances([]));
    }

    #[tokio::test]
    async fn ignore_end_marker() {
        let cache = MemoryCache::new();

        drive(
            &cache,
            [
                summary("U1", CASH_BALANCE_TAG, "USD", "100"),
                AccountSummaryResult::End,
            ],
        )
        .await;

        assert_eq!(
            cash_balance(&cache, "U1").await.unwrap(),
            balances([("USD", "100")]),
        );
    }

    #[tokio::test]
    async fn separate_balances_by_account() {
        let cache = MemoryCache::new();

        drive(
            &cache,
            [
                summary("U1", CASH_BALANCE_TAG, "USD", "100"),
                summary("U2", CASH_BALANCE_TAG, "USD", "200"),
            ],
        )
        .await;

        assert_eq!(
            cash_balance(&cache, "U1").await.unwrap(),
            balances([("USD", "100")]),
        );
        assert_eq!(
            cash_balance(&cache, "U2").await.unwrap(),
            balances([("USD", "200")]),
        );
    }

    #[tokio::test]
    async fn read_missing_balances_as_empty() {
        let cache = MemoryCache::new();

        assert_eq!(cash_balance(&cache, "U1").await.unwrap(), balances([]));
    }

    #[test]
    fn request_settled_cash_buying_power_and_ledgers() {
        assert_eq!(
            *TAGS,
            [
                "SettledCash",
                "BuyingPower",
                "$LEDGER:CAD",
                "$LEDGER:EUR",
                "$LEDGER:JPY",
                "$LEDGER:USD",
            ],
        );
    }

    #[test]
    fn build_cache_keys() {
        assert_eq!(balance_key("U1", "USD"), "interactive_brokers:cash:U1:USD");
        assert_eq!(
            settled_cash_key("U1"),
            "interactive_brokers:settled_cash:U1",
        );
        assert_eq!(
            buying_power_key("U1"),
            "interactive_brokers:buying_power:U1",
        );
    }

    mod settled_cash_and_buying_power {
        use super::*;

        const SETTLED_CASH: &str = AccountSummaryTags::SETTLED_CASH;
        const BUYING_POWER: &str = AccountSummaryTags::BUYING_POWER;

        fn money(amount: &str, currency: Currency) -> Money {
            Money::new(amount.parse().unwrap(), currency)
        }

        #[tokio::test]
        async fn read_settled_cash_and_buying_power() {
            let cache = MemoryCache::new();

            drive(
                &cache,
                [
                    summary("U1", SETTLED_CASH, "USD", "100"),
                    summary("U1", BUYING_POWER, "USD", "400"),
                ],
            )
            .await;

            assert_eq!(
                settled_cash(&cache, "U1").await.unwrap(),
                Some(money("100", Currency::Usd)),
            );
            assert_eq!(
                buying_power(&cache, "U1").await.unwrap(),
                money("400", Currency::Usd),
            );
        }

        #[tokio::test]
        async fn cache_value_with_ttl() {
            let cache = StubCache::default();

            drive(&cache, [summary("U1", SETTLED_CASH, "USD", "100")]).await;

            assert_eq!(cache.ttl(&settled_cash_key("U1")).await, Some(Some(TTL)));
        }

        #[tokio::test]
        async fn update_value() {
            let cache = MemoryCache::new();

            drive(
                &cache,
                [
                    summary("U1", SETTLED_CASH, "USD", "100"),
                    summary("U1", SETTLED_CASH, "USD", "-200.5"),
                ],
            )
            .await;

            assert_eq!(
                settled_cash(&cache, "U1").await.unwrap(),
                Some(money("-200.5", Currency::Usd)),
            );
        }

        #[tokio::test]
        async fn replace_value_in_different_currency() {
            let cache = MemoryCache::new();

            drive(
                &cache,
                [
                    summary("U1", SETTLED_CASH, "USD", "100"),
                    summary("U1", SETTLED_CASH, "EUR", "90"),
                ],
            )
            .await;

            assert_eq!(
                settled_cash(&cache, "U1").await.unwrap(),
                Some(money("90", Currency::Eur)),
            );
        }

        #[tokio::test]
        async fn separate_values_by_account() {
            let cache = MemoryCache::new();

            drive(
                &cache,
                [
                    summary("U1", SETTLED_CASH, "USD", "100"),
                    summary("U2", SETTLED_CASH, "USD", "200"),
                ],
            )
            .await;

            assert_eq!(
                settled_cash(&cache, "U1").await.unwrap(),
                Some(money("100", Currency::Usd)),
            );
            assert_eq!(
                settled_cash(&cache, "U2").await.unwrap(),
                Some(money("200", Currency::Usd)),
            );
        }

        #[tokio::test]
        async fn separate_values_from_cash_balances() {
            let cache = MemoryCache::new();

            drive(
                &cache,
                [
                    summary("U1", SETTLED_CASH, "USD", "100"),
                    summary("U1", CASH_BALANCE_TAG, "USD", "300"),
                ],
            )
            .await;

            assert_eq!(
                cash_balance(&cache, "U1").await.unwrap(),
                balances([("USD", "300")]),
            );
            assert_eq!(
                settled_cash(&cache, "U1").await.unwrap(),
                Some(money("100", Currency::Usd)),
            );
        }

        #[tokio::test]
        async fn read_missing_settled_cash_as_none() {
            assert!(
                settled_cash(&MemoryCache::new(), "U1")
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn reject_missing_buying_power() {
            assert_eq!(
                buying_power(&MemoryCache::new(), "U1")
                    .await
                    .unwrap_err()
                    .to_string(),
                "buying power not available for account U1",
            );
        }

        #[tokio::test]
        async fn reject_value_in_unsupported_currency() {
            assert_eq!(
                write_account_summary(
                    &MemoryCache::new(),
                    summary("U1", SETTLED_CASH, "GBP", "100"),
                )
                .await
                .unwrap_err()
                .to_string(),
                "unknown currency: GBP",
            );
        }

        #[tokio::test]
        async fn reject_value_with_empty_amount() {
            assert_eq!(
                write_account_summary(&MemoryCache::new(), summary("U1", SETTLED_CASH, "USD", ""))
                    .await
                    .unwrap_err()
                    .to_string(),
                "Invalid decimal: empty",
            );
        }
    }
}
