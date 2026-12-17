//! Turso migrations.

use piccat_core::StoreError;
#[cfg(test)]
use turso::Builder;
use turso::Database;

const MIGRATIONS: &[&str] = &[
    include_str!("../../migrations/turso/20250101000000_create_contracts.sql"),
    include_str!("../../migrations/turso/20250101000001_create_orders.sql"),
    include_str!("../../migrations/turso/20250101000002_create_price_ticks.sql"),
    include_str!("../../migrations/turso/20250101000003_create_size_ticks.sql"),
    include_str!("../../migrations/turso/20250101000004_create_limit_orders.sql"),
    include_str!("../../migrations/turso/20250101000005_create_order_fulfillments.sql"),
    include_str!("../../migrations/turso/20250101000006_create_order_actions.sql"),
    include_str!("../../migrations/turso/20260422000000_add_time_in_force_to_orders.sql"),
    include_str!("../../migrations/turso/20260424000000_create_external_orders.sql"),
    include_str!("../../migrations/turso/20260502000000_index_external_orders.sql"),
    include_str!("../../migrations/turso/20260504000000_add_quantity_to_order_fulfillments.sql"),
    include_str!("../../migrations/turso/20260517000000_create_news_articles.sql"),
    include_str!("../../migrations/turso/20260518000000_add_contract_id_to_news_articles.sql"),
    include_str!("../../migrations/turso/20260522000000_create_bars.sql"),
    include_str!(
        "../../migrations/turso/20260601000000_set_not_null_on_order_fulfillment_quantity.sql"
    ),
    include_str!(
        "../../migrations/turso/20260601000001_rename_commission_to_commission_amount_on_order_fulfillments.sql"
    ),
    include_str!("../../migrations/turso/20260602000000_drop_paper_from_orders.sql"),
    include_str!("../../migrations/turso/20260602000001_create_accounts.sql"),
    include_str!("../../migrations/turso/20260602000002_add_account_to_orders.sql"),
    include_str!("../../migrations/turso/20260602000003_index_orders_account.sql"),
    include_str!("../../migrations/turso/20260605000000_create_subscriptions.sql"),
    include_str!("../../migrations/turso/20260606000000_add_broker_to_accounts.sql"),
    include_str!("../../migrations/turso/20260609000000_drop_unused_indexes.sql"),
    include_str!("../../migrations/turso/20260620000000_index_subscriptions_kind.sql"),
    include_str!("../../migrations/turso/20261216000000_add_vwap_to_bars.sql"),
];

/// Runs migrations.
pub async fn run_turso_migrations(database: &Database) -> Result<(), StoreError> {
    let connection = database.connect()?;

    for sql in MIGRATIONS {
        connection.execute_batch(sql).await?;
    }

    Ok(())
}

/// Creates a test database.
#[cfg(test)]
pub async fn create_test_database() -> Database {
    let database = Builder::new_local(":memory:")
        .experimental_custom_types(true)
        .build()
        .await
        .unwrap();

    run_turso_migrations(&database).await.unwrap();

    database
}
