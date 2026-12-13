//! A PostgreSQL news store.

use super::NewsStore;
use alloc::sync::Arc;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use piccat_core::{ContractId, NewsArticle, Timer, store::StoreError};
use tracing::debug;
use uuid::Uuid;

/// A news store by PostgreSQL.
pub struct PostgresNewsStore {
    pool: Pool,
    timer: Arc<dyn Timer + Send + Sync>,
}

impl PostgresNewsStore {
    /// Creates a store.
    pub fn new(pool: Pool, timer: Arc<dyn Timer + Send + Sync>) -> Self {
        Self { pool, timer }
    }

    async fn insert(
        &self,
        contract_id: Option<ContractId>,
        article: &NewsArticle,
    ) -> Result<(), StoreError> {
        debug!(
            provider = article.provider(),
            contract_id = contract_id.map(|id| id.value()),
            "persisting news article",
        );

        let client = self.pool.get().await?;

        client
            .execute(
                &client
                    .prepare_cached(
                        "insert into news_articles \
                         (id, contract_id, provider, headline, body, published_at, created_at) \
                         values ($1, $2, $3, $4, $5, $6, $7)",
                    )
                    .await?,
                &[
                    &Uuid::now_v7(),
                    &contract_id.map(|id| id.value() as i32),
                    &article.provider(),
                    &article.headline(),
                    &article.body(),
                    &article.time(),
                    &self.timer.now().await,
                ],
            )
            .await?;

        Ok(())
    }
}

#[async_trait]
impl NewsStore for PostgresNewsStore {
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
        debug!(%since, "listing news articles");

        let client = self.pool.get().await?;

        client
            .query(
                &client
                    .prepare_cached(
                        "select provider, headline, body, published_at \
                         from news_articles \
                         where contract_id is null and created_at >= $1 \
                         order by created_at asc, id asc",
                    )
                    .await?,
                &[&since],
            )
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

    async fn latest_for_contract(
        &self,
        contract_id: ContractId,
        since: DateTime<Utc>,
    ) -> Result<Vec<NewsArticle>, StoreError> {
        debug!(%contract_id, %since, "listing news articles for contract");

        let client = self.pool.get().await?;

        client
            .query(
                &client
                    .prepare_cached(
                        "select provider, headline, body, published_at \
                         from news_articles \
                         where contract_id = $1 and created_at >= $2 \
                         order by created_at asc, id asc",
                    )
                    .await?,
                &[&(contract_id.value() as i32), &since],
            )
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
    use crate::{PostgresContractStore, postgres_test::create_pool};
    use piccat_core::ClockTimer;

    news_store_tests!({
        let pool = create_pool().await;
        (
            PostgresNewsStore::new(pool.clone(), Arc::new(ClockTimer::new())),
            PostgresContractStore::new(pool),
        )
    });
}
