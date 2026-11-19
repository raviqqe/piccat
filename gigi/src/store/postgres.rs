//! PostgreSQL migrations.

use deadpool_postgres::Pool;
use mafty::StoreError;

refinery::embed_migrations!("migrations/postgres");

/// Runs migrations.
pub async fn run_postgres_migrations(pool: &Pool) -> Result<(), StoreError> {
    mafty::store::postgres::run_migrations(pool, migrations::runner()).await
}
