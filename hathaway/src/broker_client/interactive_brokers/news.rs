use crate::{
    NewsArticle,
    broker_client::{BrokerClientError, NewsArticleStream},
};
use alloc::sync::Arc;
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::DateTime;
use futures::{future::try_join_all, stream, stream::select_all};
use ibapi::{
    Client,
    news::{ArticleType, NewsArticle as IbNewsArticle},
};
use tokio::task::spawn_blocking;

pub async fn news_article_stream(
    client: Arc<Client>,
) -> Result<NewsArticleStream, BrokerClientError> {
    Ok(Box::pin(select_all(
        try_join_all(client.news_providers().await?.iter().map(|provider| async {
            Ok::<_, BrokerClientError>(Box::pin(stream::unfold(
                (
                    client.clone(),
                    client.broad_tape_news(&provider.code).await?,
                ),
                |(client, mut subscription)| async move {
                    Some((
                        match subscription.next().await? {
                            Ok(article) => convert_article(&client, article).await,
                            Err(error) => Err(error.into()),
                        },
                        (client, subscription),
                    ))
                },
            )) as NewsArticleStream)
        }))
        .await?,
    )))
}

async fn convert_article(
    client: &Client,
    article: IbNewsArticle,
) -> Result<NewsArticle, BrokerClientError> {
    let body = client
        .news_article(&article.provider_code, &article.article_id)
        .await?;

    Ok(NewsArticle::new(
        article.provider_code,
        article.article_id,
        article.headline,
        match body.article_type {
            ArticleType::Text => body.article_text,
            ArticleType::Binary => extract_pdf_text(body.article_text).await?,
        },
        DateTime::from_timestamp_nanos(article.time.unix_timestamp_nanos() as _),
    ))
}

async fn extract_pdf_text(text: String) -> Result<String, BrokerClientError> {
    spawn_blocking(move || Ok(pdf_extract::extract_text_from_mem(&STANDARD.decode(text)?)?)).await?
}
