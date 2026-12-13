//! PostgreSQL migrations.

use deadpool_postgres::Pool;
use piccat_core::StoreError;

refinery::embed_migrations!("migrations/postgres");

/// Runs migrations.
pub async fn run_postgres_migrations(pool: &Pool) -> Result<(), StoreError> {
    piccat_core::store::postgres::run_migrations(pool, migrations::runner()).await
}
