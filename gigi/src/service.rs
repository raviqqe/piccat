//! A broker service.

use crate::{
    conversion::{decode_currency, decode_tick_type, order_result_to_proto},
    error::{ConversionError, broker_error_to_status},
    proto,
};
use alloc::sync::Arc;
use core::pin::Pin;
use futures::{Stream, StreamExt};
use hathaway::{Broker, Order, OrderValue};
use tonic::{Request, Response, Status, async_trait};

/// A stream of order results.
pub type OrderResultStream =
    Pin<Box<dyn Stream<Item = Result<proto::StreamOrderResultsResponse, Status>> + Send>>;

/// A broker service.
pub struct BrokerService {
    broker: Arc<Broker>,
}

impl BrokerService {
    /// Creates a broker service.
    pub const fn new(broker: Arc<Broker>) -> Self {
        Self { broker }
    }
}

#[async_trait]
impl proto::broker_server::Broker for BrokerService {
    async fn is_paper(
        &self,
        _request: Request<proto::IsPaperRequest>,
    ) -> Result<Response<proto::IsPaperResponse>, Status> {
        Ok(Response::new(proto::IsPaperResponse {
            paper: self.broker.paper(),
        }))
    }

    async fn get_contract(
        &self,
        request: Request<proto::GetContractRequest>,
    ) -> Result<Response<proto::GetContractResponse>, Status> {
        Ok(Response::new(proto::GetContractResponse {
            contract: Some(
                self.broker
                    .get_contract(
                        request
                            .into_inner()
                            .id
                            .ok_or_else(|| Status::invalid_argument("missing field: id"))?
                            .into(),
                    )
                    .await
                    .map_err(broker_error_to_status)?
                    .into(),
            ),
        }))
    }

    async fn list_contracts(
        &self,
        request: Request<proto::ListContractsRequest>,
    ) -> Result<Response<proto::ListContractsResponse>, Status> {
        Ok(Response::new(proto::ListContractsResponse {
            contracts: self
                .broker
                .list_contracts(
                    &request
                        .into_inner()
                        .ids
                        .into_iter()
                        .map(Into::into)
                        .collect::<Vec<_>>(),
                )
                .await
                .map_err(broker_error_to_status)?
                .into_iter()
                .map(Into::into)
                .collect(),
        }))
    }

    async fn is_market_data_subscribed(
        &self,
        request: Request<proto::IsMarketDataSubscribedRequest>,
    ) -> Result<Response<proto::IsMarketDataSubscribedResponse>, Status> {
        Ok(Response::new(proto::IsMarketDataSubscribedResponse {
            subscribed: self
                .broker
                .is_market_data_subscribed(
                    request
                        .into_inner()
                        .contract_id
                        .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                        .into(),
                )
                .await,
        }))
    }

    async fn list_subscribed_contracts(
        &self,
        _request: Request<proto::ListSubscribedContractsRequest>,
    ) -> Result<Response<proto::ListSubscribedContractsResponse>, Status> {
        Ok(Response::new(proto::ListSubscribedContractsResponse {
            contracts: self
                .broker
                .subscribed_contracts()
                .await
                .map_err(broker_error_to_status)?
                .into_iter()
                .map(Into::into)
                .collect(),
        }))
    }

    async fn subscribe_market_data(
        &self,
        request: Request<proto::SubscribeMarketDataRequest>,
    ) -> Result<Response<proto::SubscribeMarketDataResponse>, Status> {
        self.broker
            .subscribe_market_data(
                &request
                    .into_inner()
                    .contract_ids
                    .into_iter()
                    .map(Into::into)
                    .collect(),
            )
            .await
            .map_err(broker_error_to_status)?;

        Ok(Response::new(proto::SubscribeMarketDataResponse {}))
    }

    async fn subscribe_market_depth(
        &self,
        request: Request<proto::SubscribeMarketDepthRequest>,
    ) -> Result<Response<proto::SubscribeMarketDepthResponse>, Status> {
        self.broker
            .subscribe_market_depth(
                request
                    .into_inner()
                    .contract_id
                    .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                    .into(),
            )
            .await
            .map_err(broker_error_to_status)?;

        Ok(Response::new(proto::SubscribeMarketDepthResponse {}))
    }

    async fn unsubscribe_market_depth(
        &self,
        request: Request<proto::UnsubscribeMarketDepthRequest>,
    ) -> Result<Response<proto::UnsubscribeMarketDepthResponse>, Status> {
        self.broker
            .unsubscribe_market_depth(
                request
                    .into_inner()
                    .contract_id
                    .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                    .into(),
            )
            .await
            .map_err(broker_error_to_status)?;

        Ok(Response::new(proto::UnsubscribeMarketDepthResponse {}))
    }

    async fn list_news_articles(
        &self,
        request: Request<proto::ListNewsArticlesRequest>,
    ) -> Result<Response<proto::ListNewsArticlesResponse>, Status> {
        Ok(Response::new(proto::ListNewsArticlesResponse {
            articles: self
                .broker
                .news_articles(
                    request
                        .into_inner()
                        .since
                        .ok_or_else(|| Status::invalid_argument("missing field: since"))?
                        .try_into()?,
                )
                .await
                .map_err(broker_error_to_status)?
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, ConversionError>>()?,
        }))
    }

    async fn subscribe_contract_news(
        &self,
        request: Request<proto::SubscribeContractNewsRequest>,
    ) -> Result<Response<proto::SubscribeContractNewsResponse>, Status> {
        self.broker
            .subscribe_contract_news(
                request
                    .into_inner()
                    .contract_id
                    .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                    .into(),
            )
            .await
            .map_err(broker_error_to_status)?;

        Ok(Response::new(proto::SubscribeContractNewsResponse {}))
    }

    async fn list_contract_news_articles(
        &self,
        request: Request<proto::ListContractNewsArticlesRequest>,
    ) -> Result<Response<proto::ListContractNewsArticlesResponse>, Status> {
        let request = request.into_inner();

        Ok(Response::new(proto::ListContractNewsArticlesResponse {
            articles: self
                .broker
                .contract_news_articles(
                    request
                        .contract_id
                        .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                        .into(),
                    request
                        .since
                        .ok_or_else(|| Status::invalid_argument("missing field: since"))?
                        .try_into()?,
                )
                .await
                .map_err(broker_error_to_status)?
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, ConversionError>>()?,
        }))
    }

    async fn search_contracts(
        &self,
        request: Request<proto::SearchContractsRequest>,
    ) -> Result<Response<proto::SearchContractsResponse>, Status> {
        let request = request.into_inner();

        Ok(Response::new(proto::SearchContractsResponse {
            contracts: self
                .broker
                .contracts(
                    &request.symbol,
                    decode_currency(request.currency)?,
                    request.exchange.as_deref(),
                )
                .await
                .map_err(broker_error_to_status)?
                .into_iter()
                .map(Into::into)
                .collect(),
        }))
    }

    async fn get_portfolio(
        &self,
        _request: Request<proto::GetPortfolioRequest>,
    ) -> Result<Response<proto::GetPortfolioResponse>, Status> {
        Ok(Response::new(proto::GetPortfolioResponse {
            portfolio: Some(
                self.broker
                    .portfolio()
                    .await
                    .map_err(broker_error_to_status)?
                    .try_into()?,
            ),
        }))
    }

    async fn get_market_data(
        &self,
        request: Request<proto::GetMarketDataRequest>,
    ) -> Result<Response<proto::GetMarketDataResponse>, Status> {
        Ok(Response::new(proto::GetMarketDataResponse {
            market_data: Some(
                self.broker
                    .market_data(
                        request
                            .into_inner()
                            .contract_id
                            .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                            .into(),
                    )
                    .await
                    .map_err(broker_error_to_status)?
                    .try_into()?,
            ),
        }))
    }

    async fn get_market_data_history(
        &self,
        request: Request<proto::GetMarketDataHistoryRequest>,
    ) -> Result<Response<proto::GetMarketDataHistoryResponse>, Status> {
        let request = request.into_inner();

        Ok(Response::new(proto::GetMarketDataHistoryResponse {
            history: Some(
                self.broker
                    .market_data_history(
                        request
                            .contract_id
                            .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                            .into(),
                        request
                            .since
                            .ok_or_else(|| Status::invalid_argument("missing field: since"))?
                            .try_into()?,
                        &request
                            .price_tick_types
                            .iter()
                            .copied()
                            .map(decode_tick_type)
                            .collect::<Result<Vec<_>, _>>()?,
                        &request
                            .size_tick_types
                            .iter()
                            .copied()
                            .map(decode_tick_type)
                            .collect::<Result<Vec<_>, _>>()?,
                    )
                    .await
                    .map_err(broker_error_to_status)?
                    .try_into()?,
            ),
        }))
    }

    async fn get_market_depth(
        &self,
        request: Request<proto::GetMarketDepthRequest>,
    ) -> Result<Response<proto::GetMarketDepthResponse>, Status> {
        Ok(Response::new(proto::GetMarketDepthResponse {
            depth: Some(
                self.broker
                    .market_depth(
                        request
                            .into_inner()
                            .contract_id
                            .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                            .into(),
                    )
                    .await
                    .map_err(broker_error_to_status)?
                    .try_into()?,
            ),
        }))
    }

    async fn submit_order(
        &self,
        request: Request<proto::SubmitOrderRequest>,
    ) -> Result<Response<proto::SubmitOrderResponse>, Status> {
        let order = Order::try_from(
            request
                .into_inner()
                .order
                .ok_or_else(|| Status::invalid_argument("missing field: order"))?,
        )?;

        self.broker
            .submit_order(&order)
            .await
            .map_err(broker_error_to_status)?;

        Ok(Response::new(proto::SubmitOrderResponse {}))
    }

    type StreamOrderResultsStream = OrderResultStream;

    async fn stream_order_results(
        &self,
        _request: Request<proto::StreamOrderResultsRequest>,
    ) -> Result<Response<Self::StreamOrderResultsStream>, Status> {
        Ok(Response::new(Box::pin(
            self.broker
                .order_results()
                .await
                .map_err(broker_error_to_status)?
                .map(|item| match item {
                    Ok((order_id, result)) => {
                        order_result_to_proto(order_id, result).map_err(Into::into)
                    }
                    Err(error) => Err(broker_error_to_status(error)),
                }),
        )))
    }

    async fn cancel_order(
        &self,
        request: Request<proto::CancelOrderRequest>,
    ) -> Result<Response<proto::CancelOrderResponse>, Status> {
        self.broker
            .cancel_order(
                request
                    .into_inner()
                    .order_id
                    .ok_or_else(|| Status::invalid_argument("missing field: order_id"))?
                    .try_into()?,
            )
            .await
            .map_err(broker_error_to_status)?;

        Ok(Response::new(proto::CancelOrderResponse {}))
    }

    async fn analyze_order(
        &self,
        request: Request<proto::AnalyzeOrderRequest>,
    ) -> Result<Response<proto::AnalyzeOrderResponse>, Status> {
        Ok(Response::new(proto::AnalyzeOrderResponse {
            analysis: Some(
                self.broker
                    .analyze_order(&OrderValue::try_from(
                        request
                            .into_inner()
                            .order
                            .ok_or_else(|| Status::invalid_argument("missing field: order"))?,
                    )?)
                    .await
                    .map_err(broker_error_to_status)?
                    .try_into()?,
            ),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::broker_server::Broker as _;
    use alloc::collections::BTreeMap;
    use async_trait::async_trait;
    use chrono::{DateTime, Utc};
    use core::{
        pin::Pin,
        sync::atomic::{AtomicUsize, Ordering},
    };
    use futures::{StreamExt, stream};
    use hathaway::{
        BrokerClient, BrokerClientError, BrokerKind, ClockTimer, Contract, ContractStore,
        ContractValue, Currency, ExternalOrder, MarketDepthUpdate, NewsArticle, Order,
        OrderAnalysis, OrderFulfillment, OrderSide, OrderType, OrderValue, Position, TickSet,
        TimeInForce, TransientJobProcessor, TursoBarStore, TursoContractStore,
        TursoExternalOrderStore, TursoNewsStore, TursoPriceTickStore, TursoSizeTickStore,
        run_turso_migrations,
    };
    use rust_decimal::Decimal;
    use serde_json::Value as JsonValue;
    use std::sync::Mutex;
    use uuid::Uuid;

    type OrderResultEntry = (String, Result<OrderFulfillment, String>);

    const SAMPLE_SYMBOL: &str = "AAPL";
    const SAMPLE_EXCHANGE: &str = "SMART";

    fn sample_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2025-01-15T16:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    struct StubClient {
        cash: Vec<(Currency, Decimal)>,
        positions: Vec<(String, Currency, String, Decimal, Decimal)>,
        order_results: Mutex<Vec<OrderResultEntry>>,
        analysis: Mutex<Option<OrderAnalysis>>,
        submitted: AtomicUsize,
        cancelled: Mutex<Vec<String>>,
    }

    impl StubClient {
        fn new() -> Self {
            Self {
                cash: vec![],
                positions: vec![],
                order_results: Mutex::new(vec![]),
                analysis: Mutex::new(None),
                submitted: AtomicUsize::new(0),
                cancelled: Mutex::new(vec![]),
            }
        }

        fn with_cash(mut self, currency: Currency, amount: Decimal) -> Self {
            self.cash.push((currency, amount));
            self
        }

        fn with_position(
            mut self,
            symbol: &str,
            currency: Currency,
            exchange: &str,
            quantity: Decimal,
            average_cost: Decimal,
        ) -> Self {
            self.positions.push((
                symbol.into(),
                currency,
                exchange.into(),
                quantity,
                average_cost,
            ));
            self
        }

        fn with_order_result(self, entry: OrderResultEntry) -> Self {
            self.order_results.lock().unwrap().push(entry);
            self
        }

        fn with_analysis(self, analysis: OrderAnalysis) -> Self {
            *self.analysis.lock().unwrap() = Some(analysis);
            self
        }

        fn cancelled_ids(&self) -> Vec<String> {
            self.cancelled.lock().unwrap().clone()
        }

        fn submitted_count(&self) -> usize {
            self.submitted.load(Ordering::Relaxed)
        }
    }

    #[async_trait]
    impl BrokerClient for StubClient {
        fn paper(&self) -> bool {
            true
        }

        async fn contracts(
            &self,
            symbol: &str,
            currency: Currency,
            exchange: Option<&str>,
        ) -> Result<Vec<ContractValue>, BrokerClientError> {
            Ok(vec![ContractValue::new(
                symbol.into(),
                currency,
                exchange.unwrap_or(SAMPLE_EXCHANGE).into(),
            )])
        }

        async fn cash(&self) -> Result<BTreeMap<Currency, Decimal>, BrokerClientError> {
            Ok(self.cash.iter().copied().collect())
        }

        async fn positions(&self) -> Result<BTreeMap<ContractValue, Position>, BrokerClientError> {
            Ok(self
                .positions
                .iter()
                .map(|(symbol, currency, exchange, quantity, average_cost)| {
                    (
                        ContractValue::new(symbol.clone(), *currency, exchange.clone()),
                        Position::new(*quantity, *average_cost),
                    )
                })
                .collect())
        }

        async fn subscribe_market_data(
            &self,
            _contract: &Contract,
        ) -> Result<
            Pin<Box<dyn Stream<Item = Result<TickSet, BrokerClientError>> + Send>>,
            BrokerClientError,
        > {
            Ok(Box::pin(stream::pending()))
        }

        async fn subscribe_market_depth(
            &self,
            _contract: &Contract,
            _levels: usize,
        ) -> Result<
            Pin<Box<dyn Stream<Item = Result<MarketDepthUpdate, BrokerClientError>> + Send>>,
            BrokerClientError,
        > {
            Ok(Box::pin(stream::pending()))
        }

        async fn subscribe_news(
            &self,
        ) -> Result<
            Option<Pin<Box<dyn Stream<Item = Result<NewsArticle, BrokerClientError>> + Send>>>,
            BrokerClientError,
        > {
            Ok(None)
        }

        async fn subscribe_contract_news(
            &self,
            _contract: &Contract,
        ) -> Result<
            Pin<Box<dyn Stream<Item = Result<NewsArticle, BrokerClientError>> + Send>>,
            BrokerClientError,
        > {
            Ok(Box::pin(stream::pending()))
        }

        async fn submit_order(
            &self,
            _order: &Order,
            _contract: &Contract,
        ) -> Result<ExternalOrder, BrokerClientError> {
            let index = self.submitted.fetch_add(1, Ordering::Relaxed) + 1;

            Ok(ExternalOrder::new(
                format!("ext-{index}"),
                BrokerKind::InteractiveBrokers,
                JsonValue::Null,
            ))
        }

        async fn order_results(
            &self,
        ) -> Result<
            Pin<Box<dyn Stream<Item = Result<OrderResultEntry, BrokerClientError>> + Send>>,
            BrokerClientError,
        > {
            Ok(Box::pin(stream::iter(
                core::mem::take(&mut *self.order_results.lock().unwrap())
                    .into_iter()
                    .map(Ok),
            )))
        }

        async fn cancel_order(&self, external_id: &str) -> Result<(), BrokerClientError> {
            self.cancelled.lock().unwrap().push(external_id.into());

            Ok(())
        }

        async fn analyze_order(
            &self,
            _order: &OrderValue,
            contract: &Contract,
        ) -> Result<OrderAnalysis, BrokerClientError> {
            Ok(self
                .analysis
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| OrderAnalysis::new(Decimal::ZERO, contract.currency())))
        }
    }

    async fn create_database() -> turso::Database {
        let database = turso::Builder::new_local(":memory:")
            .experimental_custom_types(true)
            .build()
            .await
            .unwrap();

        run_turso_migrations(&database).await.unwrap();

        database
    }

    async fn seed_contract(database: &turso::Database) -> Contract {
        let store = TursoContractStore::new(database.clone());
        let value = ContractValue::new(SAMPLE_SYMBOL.into(), Currency::Usd, SAMPLE_EXCHANGE.into());

        store.create(&value).await.unwrap()
    }

    async fn create_service(client: Arc<StubClient>) -> (BrokerService, Arc<StubClient>) {
        let database = create_database().await;

        seed_contract(&database).await;

        let timer = Arc::new(ClockTimer::new());
        let broker = Arc::new(
            Broker::try_new(
                client.clone(),
                Arc::new(TursoContractStore::new(database.clone())),
                Arc::new(TursoPriceTickStore::new(database.clone())),
                Arc::new(TursoSizeTickStore::new(database.clone())),
                Arc::new(TursoBarStore::new(database.clone())),
                Arc::new(TursoExternalOrderStore::new(
                    database.clone(),
                    timer.clone(),
                )),
                Arc::new(TursoNewsStore::new(database, timer.clone())),
                Arc::new(TransientJobProcessor::new()),
                timer,
            )
            .await
            .unwrap(),
        );

        (BrokerService::new(broker), client)
    }

    async fn create_default_service() -> BrokerService {
        create_service(Arc::new(StubClient::new())).await.0
    }

    fn sample_contract_id() -> proto::ContractId {
        proto::ContractId { value: 1 }
    }

    mod paper {
        use super::*;

        #[tokio::test]
        async fn return_true_for_paper_account() {
            let service = create_default_service().await;

            assert!(
                service
                    .is_paper(Request::new(proto::IsPaperRequest {}))
                    .await
                    .unwrap()
                    .into_inner()
                    .paper,
            );
        }
    }

    mod get_contract {
        use super::*;

        #[tokio::test]
        async fn return_seeded_contract() {
            let service = create_default_service().await;

            let contract = service
                .get_contract(Request::new(proto::GetContractRequest {
                    id: Some(sample_contract_id()),
                }))
                .await
                .unwrap()
                .into_inner()
                .contract
                .unwrap();

            assert_eq!(contract.symbol, SAMPLE_SYMBOL);
            assert_eq!(contract.currency, proto::Currency::Usd as i32);
        }

        #[tokio::test]
        async fn surface_unknown_contract_as_internal_error() {
            let service = create_default_service().await;

            let status = service
                .get_contract(Request::new(proto::GetContractRequest {
                    id: Some(proto::ContractId { value: 999 }),
                }))
                .await
                .unwrap_err();

            assert_eq!(status.code(), tonic::Code::Internal);
        }
    }

    mod list_contracts {
        use super::*;

        #[tokio::test]
        async fn return_seeded_contracts() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .list_contracts(Request::new(proto::ListContractsRequest {
                        ids: vec![sample_contract_id()],
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .contracts
                    .len(),
                1,
            );
        }

        #[tokio::test]
        async fn return_empty_for_no_ids() {
            let service = create_default_service().await;

            assert!(
                service
                    .list_contracts(Request::new(proto::ListContractsRequest { ids: vec![] }))
                    .await
                    .unwrap()
                    .into_inner()
                    .contracts
                    .is_empty(),
            );
        }
    }

    mod subscription_lifecycle {
        use super::*;

        #[tokio::test]
        async fn report_unsubscribed_before_subscription() {
            let service = create_default_service().await;

            assert!(
                !service
                    .is_market_data_subscribed(Request::new(proto::IsMarketDataSubscribedRequest {
                        contract_id: Some(sample_contract_id()),
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .subscribed,
            );
        }

        #[tokio::test]
        async fn report_subscribed_after_subscription() {
            let service = create_default_service().await;

            service
                .subscribe_market_data(Request::new(proto::SubscribeMarketDataRequest {
                    contract_ids: vec![sample_contract_id()],
                }))
                .await
                .unwrap();

            assert!(
                service
                    .is_market_data_subscribed(Request::new(proto::IsMarketDataSubscribedRequest {
                        contract_id: Some(sample_contract_id()),
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .subscribed,
            );
        }

        #[tokio::test]
        async fn list_subscribed_contracts() {
            let service = create_default_service().await;

            service
                .subscribe_market_data(Request::new(proto::SubscribeMarketDataRequest {
                    contract_ids: vec![sample_contract_id()],
                }))
                .await
                .unwrap();

            assert_eq!(
                service
                    .list_subscribed_contracts(Request::new(
                        proto::ListSubscribedContractsRequest {}
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .contracts
                    .len(),
                1,
            );
        }
    }

    mod market_depth {
        use super::*;

        #[tokio::test]
        async fn subscribe_then_unsubscribe() {
            let service = create_default_service().await;

            service
                .subscribe_market_depth(Request::new(proto::SubscribeMarketDepthRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();

            service
                .unsubscribe_market_depth(Request::new(proto::UnsubscribeMarketDepthRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn fail_unsubscribe_without_subscribe() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .unsubscribe_market_depth(Request::new(proto::UnsubscribeMarketDepthRequest {
                        contract_id: Some(sample_contract_id()),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
        }

        #[tokio::test]
        async fn fail_query_before_subscription() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .get_market_depth(Request::new(proto::GetMarketDepthRequest {
                        contract_id: Some(sample_contract_id()),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
        }
    }

    mod market_data {
        use super::*;

        #[tokio::test]
        async fn fail_query_before_subscription() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .get_market_data(Request::new(proto::GetMarketDataRequest {
                        contract_id: Some(sample_contract_id()),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
        }

        #[tokio::test]
        async fn reject_history_request_with_missing_since() {
            let service = create_default_service().await;

            let status = service
                .get_market_data_history(Request::new(proto::GetMarketDataHistoryRequest {
                    contract_id: Some(sample_contract_id()),
                    since: None,
                    price_tick_types: vec![],
                    size_tick_types: vec![],
                }))
                .await
                .unwrap_err();

            assert_eq!(status.code(), tonic::Code::InvalidArgument);
        }

        #[tokio::test]
        async fn fail_history_query_before_subscription() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .get_market_data_history(Request::new(proto::GetMarketDataHistoryRequest {
                        contract_id: Some(sample_contract_id()),
                        since: Some(sample_time().try_into().unwrap()),
                        price_tick_types: vec![],
                        size_tick_types: vec![],
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
        }
    }

    mod news {
        use super::*;

        #[tokio::test]
        async fn return_empty_for_new_broker() {
            let service = create_default_service().await;

            assert!(
                service
                    .list_news_articles(Request::new(proto::ListNewsArticlesRequest {
                        since: Some(sample_time().try_into().unwrap()),
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .articles
                    .is_empty(),
            );
        }

        #[tokio::test]
        async fn reject_news_request_with_missing_since() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .list_news_articles(Request::new(proto::ListNewsArticlesRequest {
                        since: None,
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn fail_contract_news_before_subscription() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .list_contract_news_articles(Request::new(
                        proto::ListContractNewsArticlesRequest {
                            contract_id: Some(sample_contract_id()),
                            since: Some(sample_time().try_into().unwrap()),
                        }
                    ))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
        }

        #[tokio::test]
        async fn return_empty_contract_news_after_subscription() {
            let service = create_default_service().await;

            service
                .subscribe_contract_news(Request::new(proto::SubscribeContractNewsRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();

            assert!(
                service
                    .list_contract_news_articles(Request::new(
                        proto::ListContractNewsArticlesRequest {
                            contract_id: Some(sample_contract_id()),
                            since: Some(sample_time().try_into().unwrap()),
                        }
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .articles
                    .is_empty(),
            );
        }
    }

    mod contracts {
        use super::*;

        #[tokio::test]
        async fn return_contract_from_client() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .search_contracts(Request::new(proto::SearchContractsRequest {
                        symbol: SAMPLE_SYMBOL.into(),
                        currency: proto::Currency::Usd as i32,
                        exchange: Some(SAMPLE_EXCHANGE.into()),
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .contracts
                    .len(),
                1,
            );
        }

        #[tokio::test]
        async fn reject_unspecified_currency() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .search_contracts(Request::new(proto::SearchContractsRequest {
                        symbol: SAMPLE_SYMBOL.into(),
                        currency: 0,
                        exchange: None,
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }
    }

    mod portfolio {
        use super::*;

        #[tokio::test]
        async fn return_cash_balances() {
            let (service, _) = create_service(Arc::new(
                StubClient::new().with_cash(Currency::Usd, Decimal::new(10_000_000, 2)),
            ))
            .await;

            let portfolio = service
                .get_portfolio(Request::new(proto::GetPortfolioRequest {}))
                .await
                .unwrap()
                .into_inner()
                .portfolio
                .unwrap();

            assert_eq!(portfolio.cash.len(), 1);
            assert_eq!(portfolio.cash[0].currency, proto::Currency::Usd as i32);
        }

        #[tokio::test]
        async fn return_positions() {
            let (service, _) = create_service(Arc::new(StubClient::new().with_position(
                SAMPLE_SYMBOL,
                Currency::Usd,
                SAMPLE_EXCHANGE,
                Decimal::new(10, 0),
                Decimal::new(15000, 2),
            )))
            .await;

            assert_eq!(
                service
                    .get_portfolio(Request::new(proto::GetPortfolioRequest {}))
                    .await
                    .unwrap()
                    .into_inner()
                    .portfolio
                    .unwrap()
                    .positions
                    .len(),
                1,
            );
        }
    }

    fn sample_order() -> proto::Order {
        Order::restore(
            Uuid::now_v7(),
            hathaway::ContractId::new(1),
            OrderSide::Buy,
            OrderType::Market,
            Decimal::new(10, 0),
            TimeInForce::Day,
            true,
            sample_time(),
        )
        .try_into()
        .unwrap()
    }

    mod orders {
        use super::*;

        #[tokio::test]
        async fn submit_order() {
            let (service, stub) = create_service(Arc::new(StubClient::new())).await;

            service
                .submit_order(Request::new(proto::SubmitOrderRequest {
                    order: Some(sample_order()),
                }))
                .await
                .unwrap();

            assert_eq!(stub.submitted_count(), 1);
        }

        #[tokio::test]
        async fn fail_cancel_for_unknown_order() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .cancel_order(Request::new(proto::CancelOrderRequest {
                        order_id: Some(Uuid::now_v7().into()),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
        }

        #[tokio::test]
        async fn propagate_cancellation_to_client() {
            let (service, stub) = create_service(Arc::new(StubClient::new())).await;

            let order = sample_order();
            let id = order.id.clone().unwrap();

            service
                .submit_order(Request::new(proto::SubmitOrderRequest {
                    order: Some(order),
                }))
                .await
                .unwrap();

            service
                .cancel_order(Request::new(proto::CancelOrderRequest {
                    order_id: Some(id),
                }))
                .await
                .unwrap();

            assert_eq!(stub.cancelled_ids(), vec!["ext-1".to_owned()]);
        }

        #[tokio::test]
        async fn analyze_order() {
            let (service, _) = create_service(Arc::new(
                StubClient::new()
                    .with_analysis(OrderAnalysis::new(Decimal::new(150, 2), Currency::Usd)),
            ))
            .await;

            let analysis = service
                .analyze_order(Request::new(proto::AnalyzeOrderRequest {
                    order: Some(proto::OrderValue {
                        contract_id: Some(sample_contract_id()),
                        side: proto::OrderSide::Buy as i32,
                        r#type: Some(OrderType::Market.try_into().unwrap()),
                        quantity: Some(Decimal::ONE.try_into().unwrap()),
                        time_in_force: proto::TimeInForce::Day as i32,
                    }),
                }))
                .await
                .unwrap()
                .into_inner()
                .analysis
                .unwrap();

            assert_eq!(
                analysis.commission.unwrap().currency,
                proto::Currency::Usd as i32,
            );
        }

        #[tokio::test]
        async fn reject_analysis_with_unspecified_side() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .analyze_order(Request::new(proto::AnalyzeOrderRequest {
                        order: Some(proto::OrderValue {
                            contract_id: Some(sample_contract_id()),
                            side: 0,
                            r#type: Some(OrderType::Market.try_into().unwrap()),
                            quantity: Some(Decimal::ONE.try_into().unwrap()),
                            time_in_force: proto::TimeInForce::Day as i32,
                        }),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }
    }

    mod order_results {
        use super::*;

        #[tokio::test]
        async fn stream_empty_when_no_results_queued() {
            let service = create_default_service().await;

            let mut stream = service
                .stream_order_results(Request::new(proto::StreamOrderResultsRequest {}))
                .await
                .unwrap()
                .into_inner();

            assert!(stream.next().await.is_none());
        }

        #[tokio::test]
        async fn stream_fulfillment_for_submitted_order() {
            let (service, _) = create_service(Arc::new(StubClient::new().with_order_result((
                "ext-1".into(),
                Ok(OrderFulfillment::new(
                    Decimal::new(15000, 2),
                    Decimal::new(10, 0),
                    Decimal::ZERO,
                    Currency::Usd,
                )),
            ))))
            .await;

            service
                .submit_order(Request::new(proto::SubmitOrderRequest {
                    order: Some(sample_order()),
                }))
                .await
                .unwrap();

            let mut stream = service
                .stream_order_results(Request::new(proto::StreamOrderResultsRequest {}))
                .await
                .unwrap()
                .into_inner();

            let result = stream.next().await.unwrap().unwrap();

            assert!(result.order_id.is_some());
            assert!(matches!(
                result.result,
                Some(proto::stream_order_results_response::Result::Fulfillment(_)),
            ));
        }
    }
}
