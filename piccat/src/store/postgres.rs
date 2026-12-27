//! PostgreSQL migrations.

use deadpool_postgres::Pool;
use piccat_core::StoreError;

refinery::embed_migrations!("migrations/postgres");

/// Runs migrations.
pub async fn run_postgres_migrations(pool: &Pool) -> Result<(), StoreError> {
    piccat_core::store::postgres::run_migrations(pool, migrations::runner()).await
}

#[cfg(all(test, feature = "postgres-test"))]
mod tests {
    use super::*;

    mod number_accounts {
        use super::*;
        use crate::{
            PostgresAccountStore, PostgresExternalOrderStore, PostgresTradeStore,
            account_store::AccountStore, external_order_store::ExternalOrderStore,
            trade_store::TradeStore,
        };
        use alloc::sync::Arc;
        use jiff::Timestamp;
        use piccat_core::{
            AccountId, BrokerKind, ClockTimer,
            store::postgres::{create_test_pool, run_migrations},
        };
        use refinery::Target;
        use uuid::Uuid;

        const LIVE_ORDER: Uuid = Uuid::from_u128(11);
        const PAPER_ORDER: Uuid = Uuid::from_u128(12);

        async fn create_pool() -> Pool {
            let pool = create_test_pool().await;

            run_migrations(
                &pool,
                migrations::runner().set_target(Target::Version(20261216000000)),
            )
            .await
            .unwrap();

            pool.get()
                .await
                .unwrap()
                .batch_execute(
                    "insert into contracts (symbol, currency, exchange) \
                     values ('AAPL', 'USD', 'SMART'); \
                     insert into accounts (id, broker, external_account) values \
                     (gen_random_uuid(), 'interactive_brokers', 'U1111111'), \
                     (gen_random_uuid(), 'interactive_brokers', 'DU2222222'); \
                     insert into orders (id, account, contract_id, buy, quantity, time_in_force) \
                     select orders.id::uuid, accounts.id, 1, true, 10, 'day' \
                     from accounts \
                     join (values \
                         ('00000000-0000-0000-0000-00000000000b', 'U1111111'), \
                         ('00000000-0000-0000-0000-00000000000c', 'DU2222222') \
                     ) as orders (id, account) on orders.account = accounts.external_account; \
                     insert into external_orders \
                         (order_id, broker, external_id, metadata, created_at) \
                     select id, 'interactive_brokers', '42', '{}', now() from orders;",
                )
                .await
                .unwrap();

            pool
        }

        async fn account(pool: &Pool, external_account: &str) -> AccountId {
            PostgresAccountStore::new(pool.clone(), Arc::new(ClockTimer::new()))
                .get(BrokerKind::InteractiveBrokers, external_account)
                .await
                .unwrap()
        }

        #[tokio::test]
        async fn preserve_accounts_and_orders() {
            let pool = create_pool().await;

            run_postgres_migrations(&pool).await.unwrap();

            let live_account = account(&pool, "U1111111").await;
            let paper_account = account(&pool, "DU2222222").await;

            assert_ne!(live_account, paper_account);

            let timer = Arc::new(ClockTimer::new());
            let trade_store = PostgresTradeStore::new(pool.clone(), timer.clone());
            let external_order_store = PostgresExternalOrderStore::new(pool, timer);

            for (account, order_id) in [(live_account, LIVE_ORDER), (paper_account, PAPER_ORDER)] {
                assert_eq!(
                    trade_store
                        .orders(Timestamp::UNIX_EPOCH, Timestamp::now(), account)
                        .await
                        .unwrap()
                        .iter()
                        .map(|order| order.id())
                        .collect::<Vec<_>>(),
                    [order_id],
                );
                assert_eq!(
                    external_order_store
                        .resolve_id("42", account)
                        .await
                        .unwrap(),
                    Some(order_id),
                );
            }
        }

        #[tokio::test]
        async fn continue_account_sequence() {
            let pool = create_pool().await;

            run_postgres_migrations(&pool).await.unwrap();

            assert_eq!(account(&pool, "U3333333").await, AccountId::new(3));
        }

        #[tokio::test]
        async fn recreate_order_index() {
            let pool = create_pool().await;

            run_postgres_migrations(&pool).await.unwrap();

            assert!(
                pool.get()
                    .await
                    .unwrap()
                    .query_one(
                        "select pg_get_indexdef('orders_account_created_at_index'::regclass)",
                        &[],
                    )
                    .await
                    .unwrap()
                    .get::<_, String>(0)
                    .ends_with("(account, created_at)")
            );
        }

        #[tokio::test]
        async fn fail_with_order_without_account() {
            let pool = create_pool().await;
            let client = pool.get().await.unwrap();

            client
                .execute(
                    "insert into orders (account, contract_id, buy, quantity, time_in_force) \
                     values (gen_random_uuid(), 1, true, 10, 'day')",
                    &[],
                )
                .await
                .unwrap();

            assert!(run_postgres_migrations(&pool).await.is_err());
            assert_eq!(
                client
                    .query_one("select count(account::uuid) from orders", &[],)
                    .await
                    .unwrap()
                    .get::<_, i64>(0),
                3,
            );
        }
    }
}
