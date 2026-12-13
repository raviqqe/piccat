//! Postgres test utilities.

use crate::run_postgres_migrations;
use deadpool_postgres::Pool;
use piccat_core::store::postgres::create_test_pool;

/// Creates a test pool.
pub async fn create_pool() -> Pool {
    let pool = create_test_pool().await;

    run_postgres_migrations(&pool).await.unwrap();

    pool
}
