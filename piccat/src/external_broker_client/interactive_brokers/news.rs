use super::{gap::convert_gap, notice::process_notice};
use crate::external_broker_client::{ExternalBrokerClientError, NewsArticleStream};
use alloc::{collections::BTreeSet, sync::Arc};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures::{Stream, StreamExt, future::try_join_all, stream, stream::select_all};
use ibapi::{
    Client,
    contracts::Contract,
    news::{ArticleType, NewsArticleBody, NewsHeadline},
    subscriptions::{Subscription, SubscriptionItem},
};
use jiff::Timestamp;
use piccat_core::NewsArticle;
use tokio::task::spawn_blocking;
use tracing::debug;

pub async fn broad_tape_news_stream(
    client: Arc<Client>,
    providers: &BTreeSet<String>,
) -> Result<NewsArticleStream, ExternalBrokerClientError> {
    let available_providers = client
        .news_providers()
        .await?
        .into_iter()
        .map(|provider| provider.code)
        .collect::<Vec<_>>();

    debug!(
        providers = available_providers.join(","),
        "news providers fetched",
    );

    Ok(Box::pin(select_all(
        try_join_all(
            available_providers
                .into_iter()
                .filter(|provider| providers.contains(provider))
                .map(|provider| broad_tape_subscription(client.clone(), provider)),
        )
        .await?,
    )))
}

pub async fn contract_news_stream(
    client: Arc<Client>,
    contract: &Contract,
) -> Result<NewsArticleStream, ExternalBrokerClientError> {
    let provider_codes = client
        .news_providers()
        .await?
        .into_iter()
        .map(|provider| provider.code)
        .collect::<Vec<_>>();
    let subscription = client
        .contract_news(
            contract,
            &provider_codes
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
        )
        .await?;

    Ok(Box::pin(article_stream(client, subscription)))
}

async fn broad_tape_subscription(
    client: Arc<Client>,
    provider: String,
) -> Result<NewsArticleStream, ExternalBrokerClientError> {
    Ok(Box::pin(article_stream(
        client.clone(),
        client.broad_tape_news(&provider).await?,
    )))
}

fn article_stream(
    client: Arc<Client>,
    subscription: Subscription<NewsHeadline>,
) -> impl Stream<Item = Result<NewsArticle, ExternalBrokerClientError>> + Send {
    stream::unfold(
        (client, subscription),
        |(client, mut subscription)| async move {
            Some((
                loop {
                    match subscription.next().await? {
                        Ok(SubscriptionItem::Data(article)) => {
                            break convert_article(&client, article).await;
                        }
                        Ok(SubscriptionItem::Notice(notice)) => {
                            if let Err(error) = process_notice(&notice, "news") {
                                break Err(error);
                            }
                        }
                        Ok(SubscriptionItem::Gap(gap)) => break Err(convert_gap(gap, "news")),
                        Err(error) => break Err(error.into()),
                    };
                },
                (client, subscription),
            ))
        },
    )
}

async fn convert_article(
    client: &Client,
    article: NewsHeadline,
) -> Result<NewsArticle, ExternalBrokerClientError> {
    let time = decode_time(&article)?;
    let body = decode_body(
        client
            .news_article(&article.provider_code, &article.article_id)
            .await?,
    )
    .await?;

    Ok(NewsArticle::new(
        article.provider_code,
        article.headline,
        body,
        time,
    ))
}

fn decode_time(article: &NewsHeadline) -> Result<Timestamp, ExternalBrokerClientError> {
    Timestamp::from_nanosecond(
        article
            .time
            .ok_or_else(|| {
                ExternalBrokerClientError::new(format!(
                    "news article {} reported with no time",
                    article.article_id,
                ))
            })?
            .unix_timestamp_nanos(),
    )
    .map_err(ExternalBrokerClientError::new)
}

async fn decode_body(body: NewsArticleBody) -> Result<String, ExternalBrokerClientError> {
    match body.article_type {
        ArticleType::Text => Ok(body.article_text),
        ArticleType::Binary => extract_pdf_text(body.article_text).await,
        ArticleType::Unknown(code) => Err(ExternalBrokerClientError::new(format!(
            "unknown article type: {code}"
        ))),
    }
}

async fn extract_pdf_text(text: String) -> Result<String, ExternalBrokerClientError> {
    spawn_blocking(move || Ok(pdf_extract::extract_text_from_mem(&STANDARD.decode(text)?)?)).await?
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::time::Duration;
    use std::time::UNIX_EPOCH;

    fn headline() -> NewsHeadline {
        NewsHeadline {
            time: None,
            provider_code: "BZ".into(),
            article_id: "BZ$1".into(),
            headline: "Headline".into(),
            extra_data: None,
        }
    }

    #[test]
    fn decode_article_time_beyond_signed_64_bit_nanoseconds() {
        let time = Timestamp::constant(10_000_000_000, 123_456_789);

        assert_eq!(
            decode_time(&NewsHeadline {
                time: Some((UNIX_EPOCH + Duration::new(10_000_000_000, 123_456_789)).into()),
                ..headline()
            })
            .unwrap(),
            time,
        );
    }

    #[test]
    fn reject_article_without_time() {
        assert_eq!(
            decode_time(&headline()).unwrap_err().to_string(),
            "news article BZ$1 reported with no time",
        );
    }

    #[tokio::test]
    async fn decode_text_body() {
        assert_eq!(
            decode_body(NewsArticleBody {
                article_type: ArticleType::Text,
                article_text: "Body".into(),
            })
            .await
            .unwrap(),
            "Body",
        );
    }

    #[tokio::test]
    async fn reject_unknown_article_type() {
        assert_eq!(
            decode_body(NewsArticleBody {
                article_type: ArticleType::Unknown(2),
                article_text: "Body".into(),
            })
            .await
            .unwrap_err()
            .to_string(),
            "unknown article type: 2",
        );
    }
}
