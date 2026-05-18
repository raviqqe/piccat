//! A PostgreSQL news store.

use super::NewsStore;
use crate::{NewsArticle, store::StoreError, timer::Timer};
use alloc::sync::Arc;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row};
use tracing::debug;
use uuid::Uuid;

/// A news store by PostgreSQL.
pub struct PostgresNewsStore {
    pool: PgPool,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl PostgresNewsStore {
    /// Creates a store.
    pub fn new(pool: PgPool, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { pool, timer }
    }
}

#[async_trait]
impl NewsStore for PostgresNewsStore {
    async fn create(&self, article: &NewsArticle) -> Result<(), StoreError> {
        debug!(provider = article.provider(), "persisting news article");

        sqlx::query(
            "insert into news_articles \
             (id, provider, headline, body, published_at, created_at) \
             values ($1, $2, $3, $4, $5, $6)",
        )
        .bind(Uuid::now_v7())
        .bind(article.provider())
        .bind(article.headline())
        .bind(article.body())
        .bind(article.time())
        .bind(self.timer.now().await)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn latest(&self, since: DateTime<Utc>) -> Result<Vec<NewsArticle>, StoreError> {
        debug!(%since, "listing news articles");

        sqlx::query(
            "select provider, headline, body, published_at \
             from news_articles \
             where created_at >= $1 \
             order by created_at asc, id asc",
        )
        .bind(since)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|row| {
            Ok(NewsArticle::new(
                row.try_get("provider")?,
                row.try_get("headline")?,
                row.try_get("body")?,
                row.try_get("published_at")?,
            ))
        })
        .collect()
    }
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::{super::test::news_store_tests, *};
    use crate::{ClockTimer, postgres_test::create_pool};

    news_store_tests!(PostgresNewsStore::new(
        create_pool().await,
        Arc::new(ClockTimer::new()),
    ));
}
