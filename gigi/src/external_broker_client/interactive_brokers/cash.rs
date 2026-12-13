use super::{convert_gap, process_notice};
use crate::external_broker_client::ExternalBrokerClientError;
use alloc::{collections::BTreeMap, sync::Arc};
use core::time::Duration;
use futures::{StreamExt, future::try_join_all};
use ibapi::{Client, accounts::AccountSummaryResult, subscriptions::SubscriptionItem};
use pickat_core::{Cache, Currency};
use rust_decimal::Decimal;
use std::sync::LazyLock;
use tracing::debug;

const KEY_NAMESPACE: &[&str] = &["interactive_brokers", "cash"];
const CASH_BALANCE_TAG: &str = "$LEDGER-CashBalance";
const CASH_BALANCE_TTL: Duration = Duration::from_hours(2 * 7 * 24);

static LEDGER_TAGS: LazyLock<Vec<&'static str>> = LazyLock::new(|| {
    Currency::ALL
        .iter()
        .map(|currency| &*format!("$LEDGER:{currency}").leak())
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

pub(super) async fn subscribe_cash_balance(
    client: Arc<Client>,
    cache: Arc<dyn Cache + Send + Sync>,
) -> Result<(), ExternalBrokerClientError> {
    let mut subscription = client.account_summary("All", &LEDGER_TAGS).await?;

    while let Some(item) = subscription.next().await.transpose()? {
        match item {
            SubscriptionItem::Data(result) => write_cash_balance(cache.as_ref(), result).await?,
            SubscriptionItem::Notice(notice) => process_notice(&notice, "account summary")?,
            SubscriptionItem::Gap(gap) => return Err(convert_gap(gap, "account summary")),
        }
    }

    Ok(())
}

async fn write_cash_balance(
    cache: &(dyn Cache + Send + Sync),
    result: AccountSummaryResult,
) -> Result<(), ExternalBrokerClientError> {
    match result {
        AccountSummaryResult::Summary(summary) => {
            if summary.tag == CASH_BALANCE_TAG {
                cache
                    .set(
                        &balance_key(&summary.account, &summary.currency),
                        &summary.value,
                        Some(CASH_BALANCE_TTL),
                    )
                    .await?;
            } else {
                debug!(tag = %summary.tag, "account summary result skipped");
            }
        }
        AccountSummaryResult::End => {}
    }

    Ok(())
}

fn balance_key(account: &str, currency: &str) -> String {
    [KEY_NAMESPACE, &[account, currency]].concat().join(":")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ibapi::accounts::AccountSummary;
    use pickat_core::{MemoryCache, StubCache};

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
            write_cash_balance(cache, result).await.unwrap();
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

        assert_eq!(
            cache.ttl(&balance_key("U1", "USD")).await,
            Some(Some(CASH_BALANCE_TTL)),
        );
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
}
