use super::notice::process_notice;
use crate::external_broker_client::{ExternalBrokerClientError, NewsArticleStream};
use alloc::{collections::BTreeSet, sync::Arc};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::DateTime;
use futures::{Stream, StreamExt, future::try_join_all, stream, stream::select_all};
use ibapi::{
    Client,
    contracts::Contract,
    news::{ArticleType, NewsArticle as IbNewsArticle},
    subscriptions::{Subscription, SubscriptionItem},
};
use mafty::NewsArticle;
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
    subscription: Subscription<IbNewsArticle>,
) -> impl Stream<Item = Result<NewsArticle, ExternalBrokerClientError>> + Send {
    stream::unfold(
        (client, subscription),
        |(client, mut subscription)| async move {
            loop {
                break Some((
                    match subscription.next().await? {
                        Ok(SubscriptionItem::Data(article)) => {
                            convert_article(&client, article).await
                        }
                        Ok(SubscriptionItem::Notice(notice)) => {
                            match process_notice(&notice, "news") {
                                Ok(()) => continue,
                                Err(error) => Err(error),
                            }
                        }
                        Err(error) => Err(error.into()),
                    },
                    (client, subscription),
                ));
            }
        },
    )
}

async fn convert_article(
    client: &Client,
    article: IbNewsArticle,
) -> Result<NewsArticle, ExternalBrokerClientError> {
    let body = client
        .news_article(&article.provider_code, &article.article_id)
        .await?;

    Ok(NewsArticle::new(
        article.provider_code,
        article.headline,
        match body.article_type {
            ArticleType::Text => body.article_text,
            ArticleType::Binary => extract_pdf_text(body.article_text).await?,
        },
        DateTime::from_timestamp_nanos(article.time.unix_timestamp_nanos() as _),
    ))
}

async fn extract_pdf_text(text: String) -> Result<String, ExternalBrokerClientError> {
    spawn_blocking(move || Ok(pdf_extract::extract_text_from_mem(&STANDARD.decode(text)?)?)).await?
}
