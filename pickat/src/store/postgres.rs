//! PostgreSQL migrations.

use deadpool_postgres::Pool;
use pickat_core::StoreError;

refinery::embed_migrations!("migrations/postgres");

/// Runs migrations.
pub async fn run_postgres_migrations(pool: &Pool) -> Result<(), StoreError> {
    pickat_core::store::postgres::run_migrations(pool, migrations::runner()).await
}
