//! A Turso news store.

use super::NewsStore;
use crate::{
    ContractId, NewsArticle,
    store::{
        StoreError,
        turso::{format_timestamp, parse_timestamp, text_column},
    },
    timer::Timer,
};
use alloc::sync::Arc;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use turso::{Database, Row, Value};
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

    async fn insert(
        &self,
        contract_id: Option<ContractId>,
        article: &NewsArticle,
    ) -> Result<(), StoreError> {
        self.database
            .connect()?
            .execute(
                "insert into news_articles \
                 (id, contract_id, provider, headline, body, published_at, created_at) \
                 values (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                (
                    Value::Text(Uuid::now_v7().to_string()),
                    contract_id
                        .map(|id| Value::Integer(id.value().into()))
                        .unwrap_or(Value::Null),
                    Value::Text(article.provider().to_owned()),
                    Value::Text(article.headline().to_owned()),
                    Value::Text(article.body().to_owned()),
                    Value::Text(format_timestamp(article.time())),
                    Value::Text(format_timestamp(self.timer.now().await)),
                ),
            )
            .await?;

        Ok(())
    }
}

#[async_trait]
impl NewsStore for TursoNewsStore {
    async fn create(&self, article: &NewsArticle) -> Result<(), StoreError> {
        self.insert(None, article).await
    }

    async fn create_for_contract(
        &self,
        contract_id: ContractId,
        article: &NewsArticle,
    ) -> Result<(), StoreError> {
        self.insert(Some(contract_id), article).await
    }

    async fn latest(&self, since: DateTime<Utc>) -> Result<Vec<NewsArticle>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select provider, headline, body, published_at \
                 from news_articles \
                 where contract_id is null and created_at >= ?1 \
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

    async fn latest_for_contract(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
    ) -> Result<Vec<NewsArticle>, StoreError> {
        let mut rows = self
            .database
            .connect()?
            .query(
                "select provider, headline, body, published_at \
                 from news_articles \
                 where contract_id = ?1 and created_at >= ?2 \
                 order by created_at asc, id asc",
                (
                    Value::Integer(contract_id.value().into()),
                    Value::Text(format_timestamp(since)),
                ),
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
    use crate::{ClockTimer, TursoContractStore, store::turso::create_test_database};

    news_store_tests!({
        let database = create_test_database().await;
        (
            TursoNewsStore::new(database.clone(), Arc::new(ClockTimer::new())),
            TursoContractStore::new(database),
        )
    });
}
