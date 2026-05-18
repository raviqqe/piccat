//! A Turso news store.

use super::NewsStore;
use crate::{
    NewsArticle,
    store::{
        StoreError,
        turso::{format_timestamp, parse_timestamp, text_column},
    },
    timer::Timer,
};
use alloc::sync::Arc;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use turso::{Database, Row};
use uuid::Uuid;

/// A news store by Turso.
pub struct TursoNewsStore {
    database: Database,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl TursoNewsStore {
    /// Creates a store.
    pub fn new(database: Database, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { database, timer }
    }
}

#[async_trait]
impl NewsStore for TursoNewsStore {
    async fn create(&self, article: &NewsArticle) -> Result<(), StoreError> {
        self.database
            .connect()?
            .execute(
                "insert into news_articles \
                 (id, provider, headline, body, published_at, created_at) \
                 values (?1, ?2, ?3, ?4, ?5, ?6)",
                (
                    Uuid::now_v7().to_string(),
                    article.provider().to_owned(),
                    article.headline().to_owned(),
                    article.body().to_owned(),
                    format_timestamp(article.time()),
                    format_timestamp(self.timer.now().await),
                ),
            )
            .await?;

        Ok(())
    }

    async fn latest(&self, since: DateTime<Utc>) -> Result<Vec<NewsArticle>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select provider, headline, body, published_at \
                 from news_articles \
                 where created_at >= ?1 \
                 order by created_at asc, id asc",
                [format_timestamp(since)],
            )
            .await?;

        let mut articles = vec![];

        while let Some(row) = rows.next().await? {
            articles.push(row.try_into()?);
        }

        Ok(articles)
    }
}

impl TryFrom<Row> for NewsArticle {
    type Error = StoreError;

    fn try_from(row: Row) -> Result<Self, Self::Error> {
        Ok(Self::new(
            text_column(&row, 0)?,
            text_column(&row, 1)?,
            text_column(&row, 2)?,
            parse_timestamp(&text_column(&row, 3)?)?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::{super::test::news_store_tests, *};
    use crate::{ClockTimer, store::turso::create_test_database};

    news_store_tests!(TursoNewsStore::new(
        create_test_database().await,
        Arc::new(ClockTimer::new()),
    ));
}
