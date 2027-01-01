//! A market depth provider.

mod error;

pub use self::error::MarketDepthError;
use crate::{
    ClientId,
    contract_store::ContractStore,
    external_broker_client::{ExternalBrokerClient, ExternalBrokerClientError},
    subscription::SubscriptionKind,
    subscription_manager::{SubscriptionManager, SubscriptionSlot},
    subscription_store::SubscriptionStore,
};
use alloc::sync::Arc;
use futures::StreamExt;
use piccat_core::{ContractId, MarketDepth, MarketDepthEvent, Timer, TransientJobProcessor};

const MARKET_DEPTH_LEVELS: usize = 20;
const SUBSCRIPTION_STREAM_ENDED_MESSAGE: &str = "subscription stream ended";

/// A market depth provider.
pub struct MarketDepthProvider {
    client: Arc<dyn ExternalBrokerClient + Send + Sync>,
    contract_store: Arc<dyn ContractStore + Send + Sync>,
    timer: Arc<dyn Timer + Send + Sync>,
    subscription_manager: Arc<SubscriptionManager<MarketDepth>>,
}

impl MarketDepthProvider {
    /// Creates a market depth provider.
    pub fn new(
        client: Arc<dyn ExternalBrokerClient + Send + Sync>,
        contract_store: Arc<dyn ContractStore + Send + Sync>,
        subscription_store: Arc<dyn SubscriptionStore + Send + Sync>,
        subscription_limit: Option<usize>,
        transient_job_processor: Arc<TransientJobProcessor>,
        timer: Arc<dyn Timer + Send + Sync>,
    ) -> Self {
        Self {
            client,
            contract_store,
            subscription_manager: SubscriptionManager::new(
                SubscriptionKind::MarketDepth,
                subscription_limit,
                subscription_store,
                transient_job_processor,
                timer.clone(),
            )
            .into(),
            timer,
        }
    }

    /// Restores subscriptions.
    pub async fn restore_subscriptions(&self) -> Result<(), MarketDepthError> {
        self.subscription_manager
            .restore(async |slot| self.start_subscription(slot).await)
            .await
    }

    /// Returns whether a client subscribes to a contract.
    pub async fn is_subscribed(&self, contract_id: ContractId, client: ClientId) -> bool {
        self.subscription_manager
            .is_subscribed(contract_id, client)
            .await
    }

    /// Returns IDs of contracts that a client subscribes to.
    pub async fn subscriptions(&self, client: ClientId) -> Vec<ContractId> {
        self.subscription_manager.contract_ids(client).await
    }

    /// Subscribes to updates for a contract.
    pub async fn subscribe(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<(), MarketDepthError> {
        if let Some(slot) = self.subscription_manager.join(contract_id, client).await? {
            self.start_subscription(slot).await?;
        }

        Ok(())
    }

    async fn start_subscription(
        &self,
        slot: SubscriptionSlot<MarketDepth>,
    ) -> Result<(), MarketDepthError> {
        let contract_id = slot.contract_id();
        let contract = self.contract_store.get(contract_id).await?;
        let mut stream = self
            .client
            .subscribe_market_depth(&contract, MARKET_DEPTH_LEVELS)
            .await?;
        let subscription_manager = self.subscription_manager.clone();

        slot.start(
            MarketDepth::new(vec![], vec![], self.timer.now().await),
            async move {
                loop {
                    match stream.next().await {
                        Some(Ok(event)) => {
                            subscription_manager
                                .update(contract_id, |depth| match event {
                                    MarketDepthEvent::Update(update) => depth.apply(update),
                                    MarketDepthEvent::Reset(time) => depth.reset(time),
                                })
                                .await;
                        }
                        Some(Err(error)) => return Ok::<_, MarketDepthError>(error),
                        None => {
                            return Ok(ExternalBrokerClientError::new(
                                SUBSCRIPTION_STREAM_ENDED_MESSAGE,
                            ));
                        }
                    }
                }
            },
        )
        .await?;

        Ok(())
    }

    /// Unsubscribes from updates for a contract.
    pub async fn unsubscribe(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<(), MarketDepthError> {
        Ok(self.subscription_manager.leave(contract_id, client).await?)
    }

    /// Returns a snapshot for a contract.
    pub async fn depth(
        &self,
        contract_id: ContractId,
        client: ClientId,
    ) -> Result<MarketDepth, MarketDepthError> {
        Ok(self
            .subscription_manager
            .read(contract_id, client, |stream| stream.state().clone())
            .await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoContractStore, TursoSubscriptionStore,
        external_broker_client::StubExternalBrokerClient,
        store::turso::create_test_database,
        subscription_manager::SubscriptionManagerError,
        test::{CLIENT, OTHER_CLIENT, sample_contract, sample_time},
    };
    use core::time::Duration;
    use piccat_core::{
        ClockTimer, ContractValue, Currency, MarketDepthOperation, MarketDepthSide,
        MarketDepthUpdate,
    };
    use rust_decimal::Decimal;
    use tokio::{task::yield_now, time::timeout};
    use turso::Database;

    fn stub_client() -> Arc<StubExternalBrokerClient> {
        StubExternalBrokerClient::new(Default::default(), Default::default(), vec![]).into()
    }

    async fn create_database_with_sample_contract() -> Database {
        let database = create_test_database().await;

        TursoContractStore::new(database.clone())
            .create(&ContractValue::new(
                "AAPL".into(),
                Currency::Usd,
                "SMART".into(),
            ))
            .await
            .unwrap();

        database
    }

    fn create_provider(
        database: &Database,
        client: Arc<StubExternalBrokerClient>,
        transient_job_processor: Arc<TransientJobProcessor>,
    ) -> MarketDepthProvider {
        create_provider_with_limit(database, client, transient_job_processor, None)
    }

    fn create_provider_with_limit(
        database: &Database,
        client: Arc<StubExternalBrokerClient>,
        transient_job_processor: Arc<TransientJobProcessor>,
        subscription_limit: Option<usize>,
    ) -> MarketDepthProvider {
        MarketDepthProvider::new(
            client,
            Arc::new(TursoContractStore::new(database.clone())),
            Arc::new(TursoSubscriptionStore::new(database.clone())),
            subscription_limit,
            transient_job_processor,
            Arc::new(ClockTimer::new()),
        )
    }

    async fn create_provider_with_depth(
        updates: Vec<MarketDepthUpdate>,
    ) -> (MarketDepthProvider, Arc<StubExternalBrokerClient>) {
        let database = create_database_with_sample_contract().await;
        let client = Arc::new(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .enqueue_depth_updates(updates),
        );

        (
            create_provider(
                &database,
                client.clone(),
                TransientJobProcessor::new().into(),
            ),
            client,
        )
    }

    async fn create_provider_with_stream_error(
        error: ExternalBrokerClientError,
    ) -> (MarketDepthProvider, Arc<TransientJobProcessor>) {
        let database = create_database_with_sample_contract().await;
        let client = Arc::new(
            StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .enqueue_depth_stream_error(error),
        );
        let transient_job_processor = Arc::new(TransientJobProcessor::new());

        (
            create_provider(&database, client, transient_job_processor.clone()),
            transient_job_processor,
        )
    }

    mod subscribe {
        use super::*;

        #[tokio::test]
        async fn request_depth_without_market_data() {
            let (provider, client) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(client.subscription_count(), 0);
            assert_eq!(client.depth_subscription_count(), 1);
        }

        #[tokio::test]
        async fn skip_duplicate_subscription() {
            let (provider, client) = create_provider_with_depth(vec![]).await;
            let id = sample_contract().id();

            provider.subscribe(id, *CLIENT).await.unwrap();
            provider.subscribe(id, *CLIENT).await.unwrap();

            assert_eq!(client.depth_subscription_count(), 1);
        }

        #[tokio::test]
        async fn fail_when_client_subscription_fails() {
            let database = create_database_with_sample_contract().await;
            let provider = create_provider(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_depth_subscription(Err(ExternalBrokerClientError::new(
                        "no entitlement",
                    )))
                    .into(),
                TransientJobProcessor::new().into(),
            );

            assert!(matches!(
                provider.subscribe(sample_contract().id(), *CLIENT).await,
                Err(MarketDepthError::Client(_)),
            ));
        }

        #[tokio::test]
        async fn fail_unsubscribe_for_unknown_contract() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            assert_eq!(
                provider.unsubscribe(sample_contract().id(), *CLIENT).await,
                Err(MarketDepthError::SubscriptionManager(
                    SubscriptionManagerError::ContractNotSubscribed(sample_contract().id())
                )),
            );
        }

        #[tokio::test]
        async fn drop_book_after_unsubscribe() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.depth(sample_contract().id(), *CLIENT).await,
                Err(MarketDepthError::SubscriptionManager(
                    SubscriptionManagerError::ContractNotSubscribed(sample_contract().id())
                )),
            );
        }

        #[tokio::test]
        async fn resubscribe_after_unsubscribe() {
            let (provider, client) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();
            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(client.depth_subscription_count(), 2);
            provider
                .depth(sample_contract().id(), *CLIENT)
                .await
                .unwrap();
        }
    }

    mod clients {
        use super::*;

        #[tokio::test]
        async fn hide_book_of_other_client() {
            let provider = create_provider(
                &create_database_with_sample_contract().await,
                stub_client(),
                TransientJobProcessor::new().into(),
            );
            let id = sample_contract().id();

            provider.subscribe(id, *CLIENT).await.unwrap();

            assert_eq!(
                provider.depth(id, *OTHER_CLIENT).await,
                Err(MarketDepthError::SubscriptionManager(
                    SubscriptionManagerError::ContractNotSubscribed(id)
                )),
            );
            assert_eq!(
                provider.unsubscribe(id, *OTHER_CLIENT).await,
                Err(MarketDepthError::SubscriptionManager(
                    SubscriptionManagerError::ContractNotSubscribed(id)
                )),
            );
            provider.depth(id, *CLIENT).await.unwrap();
        }

        #[tokio::test]
        async fn share_book() {
            let client = Arc::new(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_depth_updates(vec![MarketDepthUpdate::new(
                        MarketDepthSide::Bid,
                        MarketDepthOperation::Insert,
                        0,
                        Decimal::ONE,
                        1,
                        None,
                        sample_time(),
                    )]),
            );
            let provider = create_provider(
                &create_database_with_sample_contract().await,
                client.clone(),
                TransientJobProcessor::new().into(),
            );
            let id = sample_contract().id();

            provider.subscribe(id, *CLIENT).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider.subscribe(id, *OTHER_CLIENT).await.unwrap();

            assert_eq!(client.depth_subscription_count(), 1);

            for client in [*CLIENT, *OTHER_CLIENT] {
                assert_eq!(provider.depth(id, client).await.unwrap().bids().len(), 1);
            }
        }
    }

    mod limit {
        use super::*;

        async fn create_contract(database: &Database, symbol: &str) -> ContractId {
            TursoContractStore::new(database.clone())
                .create(&ContractValue::new(
                    symbol.into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap()
        }

        #[tokio::test]
        async fn reject_subscription_beyond_limit() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let client = stub_client();
            let provider = create_provider_with_limit(
                &database,
                client.clone(),
                TransientJobProcessor::new().into(),
                Some(1),
            );

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.subscribe(other, *CLIENT).await,
                Err(MarketDepthError::SubscriptionManager(
                    SubscriptionManagerError::LimitReached(1)
                )),
            );
            assert_eq!(client.depth_subscription_count(), 1);
            assert!(!provider.is_subscribed(other, *CLIENT).await);
            assert!(
                TursoSubscriptionStore::new(database)
                    .list(SubscriptionKind::MarketDepth)
                    .await
                    .unwrap()
                    .iter()
                    .all(|subscription| subscription.contract_id() != other)
            );
        }

        #[tokio::test]
        async fn release_slot_on_failed_client_subscription() {
            let database = create_database_with_sample_contract().await;
            let other = create_contract(&database, "MSFT").await;
            let provider = create_provider_with_limit(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_depth_subscription(Err(ExternalBrokerClientError::new(
                        "no entitlement",
                    )))
                    .into(),
                TransientJobProcessor::new().into(),
                Some(1),
            );

            assert!(matches!(
                provider.subscribe(sample_contract().id(), *CLIENT).await,
                Err(MarketDepthError::Client(_)),
            ));

            provider.subscribe(other, *CLIENT).await.unwrap();

            assert!(provider.is_subscribed(other, *CLIENT).await);
        }
    }

    mod book {
        use super::*;

        #[tokio::test]
        async fn fail_for_unsubscribed_contract() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            assert_eq!(
                provider.depth(sample_contract().id(), *CLIENT).await,
                Err(MarketDepthError::SubscriptionManager(
                    SubscriptionManagerError::ContractNotSubscribed(sample_contract().id())
                )),
            );
        }

        #[tokio::test]
        async fn return_empty_book_when_no_updates() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();
            yield_now().await;

            let depth = provider
                .depth(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert!(depth.bids().is_empty());
            assert!(depth.asks().is_empty());
        }

        #[tokio::test]
        async fn populate_book_from_inserts() {
            let time = sample_time();
            let (provider, _) = create_provider_with_depth(vec![
                MarketDepthUpdate::new(
                    MarketDepthSide::Bid,
                    MarketDepthOperation::Insert,
                    0,
                    Decimal::new(15010, 2),
                    200,
                    Some("ARCA".into()),
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Bid,
                    MarketDepthOperation::Insert,
                    1,
                    Decimal::new(15005, 2),
                    300,
                    None,
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Insert,
                    0,
                    Decimal::new(15020, 2),
                    150,
                    Some("NSDQ".into()),
                    time,
                ),
            ])
            .await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            let depth = provider
                .depth(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(depth.time(), time);
            assert_eq!(depth.bids().len(), 2);
            assert_eq!(depth.bids()[0].price(), Decimal::new(15010, 2));
            assert_eq!(depth.bids()[0].market_maker(), Some("ARCA"));
            assert_eq!(depth.bids()[1].price(), Decimal::new(15005, 2));
            assert_eq!(depth.bids()[1].market_maker(), None);
            assert_eq!(depth.asks().len(), 1);
            assert_eq!(depth.asks()[0].price(), Decimal::new(15020, 2));
        }

        #[tokio::test]
        async fn return_full_book() {
            let (provider, _) = create_provider_with_depth(
                (0..6)
                    .map(|index| {
                        MarketDepthUpdate::new(
                            MarketDepthSide::Bid,
                            MarketDepthOperation::Insert,
                            index,
                            Decimal::new(15000 - i64::from(index), 2),
                            100,
                            None,
                            sample_time(),
                        )
                    })
                    .collect(),
            )
            .await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..8 {
                yield_now().await;
            }

            let depth = provider
                .depth(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(depth.bids().len(), 6);
        }

        #[tokio::test]
        async fn apply_update_and_delete() {
            let time = sample_time();
            let (provider, _) = create_provider_with_depth(vec![
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Insert,
                    0,
                    Decimal::new(15020, 2),
                    150,
                    None,
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Insert,
                    1,
                    Decimal::new(15025, 2),
                    250,
                    None,
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Update,
                    0,
                    Decimal::new(15022, 2),
                    175,
                    None,
                    time,
                ),
                MarketDepthUpdate::new(
                    MarketDepthSide::Ask,
                    MarketDepthOperation::Delete,
                    1,
                    Decimal::ZERO,
                    0,
                    None,
                    time,
                ),
            ])
            .await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..6 {
                yield_now().await;
            }

            let depth = provider
                .depth(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(depth.asks().len(), 1);
            assert_eq!(depth.asks()[0].price(), Decimal::new(15022, 2));
            assert_eq!(depth.asks()[0].size(), 175);
        }

        #[tokio::test]
        async fn rebuild_book_after_reset() {
            let time = sample_time();
            let later = time + Duration::from_secs(1);
            let database = create_database_with_sample_contract().await;
            let provider = create_provider(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_depth_updates(vec![
                        MarketDepthUpdate::new(
                            MarketDepthSide::Bid,
                            MarketDepthOperation::Insert,
                            0,
                            Decimal::new(15010, 2),
                            200,
                            None,
                            time,
                        ),
                        MarketDepthUpdate::new(
                            MarketDepthSide::Ask,
                            MarketDepthOperation::Insert,
                            0,
                            Decimal::new(15020, 2),
                            150,
                            None,
                            time,
                        ),
                    ])
                    .enqueue_depth_reset(later)
                    .enqueue_depth_updates(vec![MarketDepthUpdate::new(
                        MarketDepthSide::Bid,
                        MarketDepthOperation::Insert,
                        0,
                        Decimal::new(15005, 2),
                        300,
                        None,
                        later,
                    )])
                    .into(),
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..6 {
                yield_now().await;
            }

            let depth = provider
                .depth(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(depth.time(), later);
            assert_eq!(depth.bids().len(), 1);
            assert_eq!(depth.bids()[0].price(), Decimal::new(15005, 2));
            assert!(depth.asks().is_empty());
        }
    }

    mod stream_error {
        use super::*;

        #[tokio::test]
        async fn surface_stream_error_on_query() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(
                provider.depth(sample_contract().id(), *CLIENT).await,
                Err(MarketDepthError::SubscriptionManager(
                    SubscriptionManagerError::Client(ExternalBrokerClientError::new(
                        "stream broken"
                    ))
                )),
            );
        }

        #[tokio::test]
        async fn keep_returning_stream_error_across_queries() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            for _ in 0..3 {
                assert!(matches!(
                    provider.depth(sample_contract().id(), *CLIENT).await,
                    Err(MarketDepthError::SubscriptionManager(
                        SubscriptionManagerError::Client(_)
                    )),
                ));
            }
        }

        #[tokio::test]
        async fn keep_transient_job_processor_running_after_stream_error() {
            let (provider, transient_job_processor) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.depth(sample_contract().id(), *CLIENT).await,
                Err(MarketDepthError::SubscriptionManager(
                    SubscriptionManagerError::Client(_)
                )),
            ));
            assert!(
                timeout(Duration::from_millis(50), transient_job_processor.run())
                    .await
                    .is_err(),
            );
        }

        #[tokio::test]
        async fn surface_stream_end_as_error() {
            let database = create_database_with_sample_contract().await;
            let provider = create_provider(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .close_streams_after_items()
                    .into(),
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.depth(sample_contract().id(), *CLIENT).await,
                Err(MarketDepthError::SubscriptionManager(
                    SubscriptionManagerError::Client(_)
                )),
            ));
        }

        #[tokio::test]
        async fn recover_via_resubscribe_after_stream_error() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(matches!(
                provider.depth(sample_contract().id(), *CLIENT).await,
                Err(MarketDepthError::SubscriptionManager(
                    SubscriptionManagerError::Client(_)
                )),
            ));

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            provider
                .depth(sample_contract().id(), *CLIENT)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn report_unsubscribed_after_stream_error() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert!(
                !provider
                    .is_subscribed(sample_contract().id(), *CLIENT)
                    .await
            );
        }

        #[tokio::test]
        async fn exclude_errored_subscription_from_list() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(provider.subscriptions(*CLIENT).await, vec![]);
        }

        #[tokio::test]
        async fn list_only_healthy_among_mixed_subscriptions() {
            let database = create_database_with_sample_contract().await;
            let healthy = TursoContractStore::new(database.clone())
                .create(&ContractValue::new(
                    "MSFT".into(),
                    Currency::Usd,
                    "SMART".into(),
                ))
                .await
                .unwrap();
            let provider = create_provider(
                &database,
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_depth_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .into(),
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();
            provider.subscribe(healthy, *CLIENT).await.unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            assert_eq!(provider.subscriptions(*CLIENT).await, vec![healthy]);
        }

        #[tokio::test]
        async fn report_subscribed_after_recovery() {
            let (provider, _) =
                create_provider_with_stream_error(ExternalBrokerClientError::new("stream broken"))
                    .await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            for _ in 0..4 {
                yield_now().await;
            }

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert!(
                provider
                    .is_subscribed(sample_contract().id(), *CLIENT)
                    .await
            );
        }
    }

    mod is_subscribed {
        use super::*;

        #[tokio::test]
        async fn return_false_initially() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            assert!(
                !provider
                    .is_subscribed(sample_contract().id(), *CLIENT)
                    .await
            );
        }

        #[tokio::test]
        async fn return_true_after_subscription() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert!(
                provider
                    .is_subscribed(sample_contract().id(), *CLIENT)
                    .await
            );
        }

        #[tokio::test]
        async fn return_false_for_other_contract() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert!(!provider.is_subscribed(ContractId::new(999), *CLIENT).await);
        }

        #[tokio::test]
        async fn return_false_after_unsubscription() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();
            provider
                .unsubscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert!(
                !provider
                    .is_subscribed(sample_contract().id(), *CLIENT)
                    .await
            );
        }
    }

    mod subscriptions {
        use super::*;

        #[tokio::test]
        async fn list_nothing_initially() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            assert_eq!(provider.subscriptions(*CLIENT).await, vec![]);
        }

        #[tokio::test]
        async fn list_after_subscription() {
            let (provider, _) = create_provider_with_depth(vec![]).await;

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(
                provider.subscriptions(*CLIENT).await,
                vec![sample_contract().id()],
            );
        }
    }

    mod persistence {
        use super::*;

        #[tokio::test]
        async fn persist_subscription() {
            let database = create_database_with_sample_contract().await;
            let store = TursoSubscriptionStore::new(database.clone());
            let provider = create_provider(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
            );

            provider
                .subscribe(sample_contract().id(), *CLIENT)
                .await
                .unwrap();

            assert_eq!(
                store
                    .list(SubscriptionKind::MarketDepth)
                    .await
                    .unwrap()
                    .len(),
                1,
            );
        }

        #[tokio::test]
        async fn restore_subscription_across_restart() {
            let database = create_database_with_sample_contract().await;
            create_provider(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
            )
            .subscribe(sample_contract().id(), *CLIENT)
            .await
            .unwrap();

            let provider = create_provider(
                &database,
                stub_client(),
                TransientJobProcessor::new().into(),
            );
            provider.restore_subscriptions().await.unwrap();

            assert!(
                provider
                    .is_subscribed(sample_contract().id(), *CLIENT)
                    .await
            );
        }
    }
}
