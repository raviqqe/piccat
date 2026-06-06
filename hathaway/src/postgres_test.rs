//! Postgres test utilities.

use sqlx::{AssertSqlSafe, PgPool, postgres::PgPoolOptions};
use std::env;
use uuid::Uuid;

/// Creates a test pool.
pub async fn create_pool() -> PgPool {
    let url = env::var("POSTGRES_URL").unwrap();
    let schema = format!("test_{}", Uuid::now_v7().simple());

    let pool = PgPool::connect(&url).await.unwrap();
    sqlx::query(AssertSqlSafe(format!(r#"create schema "{schema}""#)))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let pool = PgPoolOptions::new()
        .after_connect(move |connection, _| {
            let schema = schema.clone();

            Box::pin(async move {
                sqlx::query(AssertSqlSafe(format!(r#"set search_path to "{schema}""#)))
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .unwrap();

    sqlx::migrate!("migrations/postgres")
        .run(&pool)
        .await
        .unwrap();

    pool
}
