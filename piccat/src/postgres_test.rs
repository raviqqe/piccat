//! Postgres test utilities.

use crate::{
    PostgresBarStore, PostgresPriceTickStore, PostgresSizeTickStore, bar_store::BarStore,
    price_tick_store::PriceTickStore, run_postgres_migrations, size_tick_store::SizeTickStore,
};
use core::time::Duration;
use deadpool_postgres::Pool;
use jiff::Timestamp;
use piccat_core::{ContractId, TickType, store::postgres::create_test_pool};

/// Creates a test pool.
pub async fn create_pool() -> Pool {
    let pool = create_test_pool().await;

    run_postgres_migrations(&pool).await.unwrap();

    pool
}

#[tokio::test]
async fn reject_market_data_beyond_maximum_timestamp() {
    let pool = create_pool().await;

    pool.get().await.unwrap().batch_execute(
        "insert into contracts (symbol, currency, exchange, security_type) \
         values ('AAPL', 'USD', 'SMART', 'stock'); \
         insert into price_ticks (contract_id, type, value, created_at) \
         values (1, 'last', 100, '9999-12-31 00:00:00+00'); \
         insert into size_ticks (contract_id, type, value, created_at) \
         values (1, 'last', 10, '9999-12-31 00:00:00+00'); \
         insert into bars (contract_id, interval, opened_at, open, high, low, close, volume, trade_count, vwap) \
         values (1, '1 minute', '9999-12-31 00:00:00+00', 100, 100, 100, 100, 10, 1, 100);",
    ).await.unwrap();

    let contract_id = ContractId::new(1);
    let interval = Duration::from_mins(1);
    let types = &[TickType::Last];
    let since = Timestamp::UNIX_EPOCH;
    let prices = PostgresPriceTickStore::new(pool.clone());
    let sizes = PostgresSizeTickStore::new(pool.clone());
    let bars = PostgresBarStore::new(pool);

    assert!(prices.latest(contract_id, since).await.is_err());
    assert!(prices.history(contract_id, since, types).await.is_err());
    assert!(sizes.latest(contract_id, since).await.is_err());
    assert!(sizes.history(contract_id, since, types).await.is_err());
    assert!(bars.latest(contract_id, interval, None).await.is_err());
    assert!(bars.history(contract_id, interval, since).await.is_err());
}
