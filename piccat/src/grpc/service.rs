//! A broker service.

mod error;

use super::{
    authentication::authenticated_client,
    conversion::{
        DecodeError, decode_currency, decode_order_id, decode_tick_type, decode_timestamp,
        encode_order_result,
    },
    proto,
};
use crate::{Broker, ContractNewsProvider, MarketDataProvider, MarketDepthProvider};
use alloc::sync::Arc;
use core::future::{Future, ready};
use futures::{
    FutureExt, StreamExt,
    future::{BoxFuture, Shared},
    stream::{self, BoxStream},
};
use piccat_core::OrderValue;
use tonic::{Request, Response, Status, async_trait};

/// A gRPC broker service.
pub struct BrokerService {
    broker: Arc<Broker>,
    contract_news_provider: ContractNewsProvider,
    market_data_provider: MarketDataProvider,
    market_depth_provider: MarketDepthProvider,
    shutdown: Shared<BoxFuture<'static, ()>>,
}

impl BrokerService {
    /// Creates a broker service.
    pub fn new(
        broker: Arc<Broker>,
        contract_news_provider: ContractNewsProvider,
        market_data_provider: MarketDataProvider,
        market_depth_provider: MarketDepthProvider,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Self {
        Self {
            broker,
            contract_news_provider,
            market_data_provider,
            market_depth_provider,
            shutdown: shutdown.boxed().shared(),
        }
    }
}

#[async_trait]
impl proto::broker_service_server::BrokerService for BrokerService {
    type StreamBarsStream = BoxStream<'static, Result<proto::StreamBarsResponse, Status>>;
    type StreamOrderResultsStream =
        BoxStream<'static, Result<proto::StreamOrderResultsResponse, Status>>;

    async fn is_paper(
        &self,
        request: Request<proto::IsPaperRequest>,
    ) -> Result<Response<proto::IsPaperResponse>, Status> {
        Ok(Response::new(proto::IsPaperResponse {
            paper: self
                .broker
                .is_paper(authenticated_client(&request)?.account())?,
        }))
    }

    async fn get_contract(
        &self,
        request: Request<proto::GetContractRequest>,
    ) -> Result<Response<proto::GetContractResponse>, Status> {
        Ok(Response::new(proto::GetContractResponse {
            contract: Some(
                self.broker
                    .contract(
                        request
                            .into_inner()
                            .id
                            .ok_or_else(|| Status::invalid_argument("missing field: id"))?
                            .into(),
                    )
                    .await?
                    .try_into()?,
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
                .contracts(
                    &request
                        .into_inner()
                        .ids
                        .into_iter()
                        .map(Into::into)
                        .collect::<Vec<_>>(),
                )
                .await?
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        }))
    }

    async fn find_contracts(
        &self,
        request: Request<proto::FindContractsRequest>,
    ) -> Result<Response<proto::FindContractsResponse>, Status> {
        let request = request.into_inner();

        Ok(Response::new(proto::FindContractsResponse {
            contracts: self
                .broker
                .find_contracts(
                    &request.symbol,
                    decode_currency(request.currency)?,
                    request.exchange.as_deref(),
                )
                .await?
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        }))
    }

    async fn list_trading_days(
        &self,
        request: Request<proto::ListTradingDaysRequest>,
    ) -> Result<Response<proto::ListTradingDaysResponse>, Status> {
        Ok(Response::new(proto::ListTradingDaysResponse {
            days: self
                .broker
                .trading_days(
                    request
                        .into_inner()
                        .contract_id
                        .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                        .into(),
                )
                .await?
                .into_iter()
                .map(Into::into)
                .collect(),
        }))
    }

    async fn is_market_data_subscribed(
        &self,
        request: Request<proto::IsMarketDataSubscribedRequest>,
    ) -> Result<Response<proto::IsMarketDataSubscribedResponse>, Status> {
        let client = authenticated_client(&request)?.id();

        Ok(Response::new(proto::IsMarketDataSubscribedResponse {
            subscribed: self
                .market_data_provider
                .is_subscribed(
                    request
                        .into_inner()
                        .contract_id
                        .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                        .into(),
                    client,
                )
                .await,
        }))
    }

    async fn list_market_data_subscriptions(
        &self,
        request: Request<proto::ListMarketDataSubscriptionsRequest>,
    ) -> Result<Response<proto::ListMarketDataSubscriptionsResponse>, Status> {
        let client = authenticated_client(&request)?.id();

        Ok(Response::new(proto::ListMarketDataSubscriptionsResponse {
            contracts: self
                .broker
                .contracts(&self.market_data_provider.subscriptions(client).await)
                .await?
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        }))
    }

    async fn subscribe_market_data(
        &self,
        request: Request<proto::SubscribeMarketDataRequest>,
    ) -> Result<Response<proto::SubscribeMarketDataResponse>, Status> {
        let client = authenticated_client(&request)?.id();

        self.market_data_provider
            .subscribe(
                &request
                    .into_inner()
                    .contract_ids
                    .into_iter()
                    .map(Into::into)
                    .collect(),
                client,
            )
            .await?;

        Ok(Response::new(proto::SubscribeMarketDataResponse {}))
    }

    async fn unsubscribe_market_data(
        &self,
        request: Request<proto::UnsubscribeMarketDataRequest>,
    ) -> Result<Response<proto::UnsubscribeMarketDataResponse>, Status> {
        let client = authenticated_client(&request)?.id();

        self.market_data_provider
            .unsubscribe(
                request
                    .into_inner()
                    .contract_id
                    .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                    .into(),
                client,
            )
            .await?;

        Ok(Response::new(proto::UnsubscribeMarketDataResponse {}))
    }

    async fn is_market_depth_subscribed(
        &self,
        request: Request<proto::IsMarketDepthSubscribedRequest>,
    ) -> Result<Response<proto::IsMarketDepthSubscribedResponse>, Status> {
        let client = authenticated_client(&request)?.id();

        Ok(Response::new(proto::IsMarketDepthSubscribedResponse {
            subscribed: self
                .market_depth_provider
                .is_subscribed(
                    request
                        .into_inner()
                        .contract_id
                        .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                        .into(),
                    client,
                )
                .await,
        }))
    }

    async fn list_market_depth_subscriptions(
        &self,
        request: Request<proto::ListMarketDepthSubscriptionsRequest>,
    ) -> Result<Response<proto::ListMarketDepthSubscriptionsResponse>, Status> {
        let client = authenticated_client(&request)?.id();

        Ok(Response::new(proto::ListMarketDepthSubscriptionsResponse {
            contracts: self
                .broker
                .contracts(&self.market_depth_provider.subscriptions(client).await)
                .await?
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        }))
    }

    async fn subscribe_market_depth(
        &self,
        request: Request<proto::SubscribeMarketDepthRequest>,
    ) -> Result<Response<proto::SubscribeMarketDepthResponse>, Status> {
        let client = authenticated_client(&request)?.id();

        self.market_depth_provider
            .subscribe(
                request
                    .into_inner()
                    .contract_id
                    .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                    .into(),
                client,
            )
            .await?;

        Ok(Response::new(proto::SubscribeMarketDepthResponse {}))
    }

    async fn unsubscribe_market_depth(
        &self,
        request: Request<proto::UnsubscribeMarketDepthRequest>,
    ) -> Result<Response<proto::UnsubscribeMarketDepthResponse>, Status> {
        let client = authenticated_client(&request)?.id();

        self.market_depth_provider
            .unsubscribe(
                request
                    .into_inner()
                    .contract_id
                    .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                    .into(),
                client,
            )
            .await?;

        Ok(Response::new(proto::UnsubscribeMarketDepthResponse {}))
    }

    async fn list_news_articles(
        &self,
        request: Request<proto::ListNewsArticlesRequest>,
    ) -> Result<Response<proto::ListNewsArticlesResponse>, Status> {
        Ok(Response::new(proto::ListNewsArticlesResponse {
            articles: self
                .broker
                .news_articles(decode_timestamp(
                    request
                        .into_inner()
                        .since
                        .ok_or_else(|| Status::invalid_argument("missing field: since"))?,
                )?)
                .await?
                .into_iter()
                .map(Into::into)
                .collect(),
        }))
    }

    async fn subscribe_contract_news(
        &self,
        request: Request<proto::SubscribeContractNewsRequest>,
    ) -> Result<Response<proto::SubscribeContractNewsResponse>, Status> {
        let client = authenticated_client(&request)?.id();

        self.contract_news_provider
            .subscribe(
                request
                    .into_inner()
                    .contract_id
                    .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                    .into(),
                client,
            )
            .await?;

        Ok(Response::new(proto::SubscribeContractNewsResponse {}))
    }

    async fn unsubscribe_contract_news(
        &self,
        request: Request<proto::UnsubscribeContractNewsRequest>,
    ) -> Result<Response<proto::UnsubscribeContractNewsResponse>, Status> {
        let client = authenticated_client(&request)?.id();

        self.contract_news_provider
            .unsubscribe(
                request
                    .into_inner()
                    .contract_id
                    .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                    .into(),
                client,
            )
            .await?;

        Ok(Response::new(proto::UnsubscribeContractNewsResponse {}))
    }

    async fn list_contract_news_articles(
        &self,
        request: Request<proto::ListContractNewsArticlesRequest>,
    ) -> Result<Response<proto::ListContractNewsArticlesResponse>, Status> {
        let client = authenticated_client(&request)?.id();
        let request = request.into_inner();

        Ok(Response::new(proto::ListContractNewsArticlesResponse {
            articles: self
                .contract_news_provider
                .articles(
                    request
                        .contract_id
                        .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                        .into(),
                    decode_timestamp(
                        request
                            .since
                            .ok_or_else(|| Status::invalid_argument("missing field: since"))?,
                    )?,
                    client,
                )
                .await?
                .into_iter()
                .map(Into::into)
                .collect(),
        }))
    }

    async fn get_portfolio(
        &self,
        request: Request<proto::GetPortfolioRequest>,
    ) -> Result<Response<proto::GetPortfolioResponse>, Status> {
        Ok(Response::new(proto::GetPortfolioResponse {
            portfolio: Some(
                self.broker
                    .portfolio(authenticated_client(&request)?.account())
                    .await?
                    .try_into()?,
            ),
        }))
    }

    async fn get_market_data(
        &self,
        request: Request<proto::GetMarketDataRequest>,
    ) -> Result<Response<proto::GetMarketDataResponse>, Status> {
        let client = authenticated_client(&request)?.id();

        Ok(Response::new(proto::GetMarketDataResponse {
            market_data: Some(
                self.market_data_provider
                    .data(
                        request
                            .into_inner()
                            .contract_id
                            .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                            .into(),
                        client,
                    )
                    .await?
                    .try_into()?,
            ),
        }))
    }

    async fn get_market_data_history(
        &self,
        request: Request<proto::GetMarketDataHistoryRequest>,
    ) -> Result<Response<proto::GetMarketDataHistoryResponse>, Status> {
        let client = authenticated_client(&request)?.id();
        let request = request.into_inner();

        Ok(Response::new(proto::GetMarketDataHistoryResponse {
            history: Some(
                self.market_data_provider
                    .history(
                        request
                            .contract_id
                            .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                            .into(),
                        decode_timestamp(
                            request
                                .since
                                .ok_or_else(|| Status::invalid_argument("missing field: since"))?,
                        )?,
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
                        client,
                    )
                    .await?
                    .try_into()?,
            ),
        }))
    }

    async fn get_latest_bar(
        &self,
        request: Request<proto::GetLatestBarRequest>,
    ) -> Result<Response<proto::GetLatestBarResponse>, Status> {
        let client = authenticated_client(&request)?.id();
        let request = request.into_inner();

        Ok(Response::new(proto::GetLatestBarResponse {
            bar: self
                .market_data_provider
                .latest_bar(
                    request
                        .contract_id
                        .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                        .into(),
                    request
                        .interval
                        .ok_or_else(|| Status::invalid_argument("missing field: interval"))?
                        .try_into()
                        .map_err(DecodeError::from)?,
                    client,
                )
                .await?
                .map(TryInto::try_into)
                .transpose()?,
        }))
    }

    async fn list_bars(
        &self,
        request: Request<proto::ListBarsRequest>,
    ) -> Result<Response<proto::ListBarsResponse>, Status> {
        let client = authenticated_client(&request)?.id();
        let request = request.into_inner();

        Ok(Response::new(proto::ListBarsResponse {
            bars: self
                .market_data_provider
                .bars(
                    request
                        .contract_id
                        .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                        .into(),
                    request
                        .interval
                        .ok_or_else(|| Status::invalid_argument("missing field: interval"))?
                        .try_into()
                        .map_err(DecodeError::from)?,
                    decode_timestamp(
                        request
                            .since
                            .ok_or_else(|| Status::invalid_argument("missing field: since"))?,
                    )?,
                    client,
                )
                .await?
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        }))
    }

    async fn stream_bars(
        &self,
        request: Request<proto::StreamBarsRequest>,
    ) -> Result<Response<Self::StreamBarsStream>, Status> {
        let client = authenticated_client(&request)?.id();
        let request = request.into_inner();

        Ok(Response::new(
            self.market_data_provider
                .stream_bars(
                    request
                        .contract_id
                        .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                        .into(),
                    request
                        .interval
                        .ok_or_else(|| Status::invalid_argument("missing field: interval"))?
                        .try_into()
                        .map_err(DecodeError::from)?,
                    decode_timestamp(
                        request
                            .since
                            .ok_or_else(|| Status::invalid_argument("missing field: since"))?,
                    )?,
                    client,
                )
                .await?
                .map(|bar| {
                    Ok(proto::StreamBarsResponse {
                        bar: Some(bar?.try_into()?),
                    })
                })
                .take_until(self.shutdown.clone())
                .chain(stream::once(ready(Err(Status::unavailable(
                    "server shutting down",
                )))))
                .boxed(),
        ))
    }

    async fn get_market_depth(
        &self,
        request: Request<proto::GetMarketDepthRequest>,
    ) -> Result<Response<proto::GetMarketDepthResponse>, Status> {
        let client = authenticated_client(&request)?.id();

        Ok(Response::new(proto::GetMarketDepthResponse {
            depth: Some(
                self.market_depth_provider
                    .depth(
                        request
                            .into_inner()
                            .contract_id
                            .ok_or_else(|| Status::invalid_argument("missing field: contract_id"))?
                            .into(),
                        client,
                    )
                    .await?
                    .try_into()?,
            ),
        }))
    }

    async fn submit_order(
        &self,
        request: Request<proto::SubmitOrderRequest>,
    ) -> Result<Response<proto::SubmitOrderResponse>, Status> {
        let client = authenticated_client(&request)?.clone();
        let request = request.into_inner();

        Ok(Response::new(proto::SubmitOrderResponse {
            order: Some(
                self.broker
                    .submit_order(
                        decode_order_id(
                            request.order_id.ok_or_else(|| {
                                Status::invalid_argument("missing field: order_id")
                            })?,
                        )?,
                        OrderValue::try_from(
                            request
                                .order
                                .ok_or_else(|| Status::invalid_argument("missing field: order"))?,
                        )?,
                        &request.rationale,
                        &client,
                    )
                    .await?
                    .try_into()?,
            ),
        }))
    }

    async fn get_order_result(
        &self,
        request: Request<proto::GetOrderResultRequest>,
    ) -> Result<Response<proto::GetOrderResultResponse>, Status> {
        let account = authenticated_client(&request)?.account();

        Ok(Response::new(proto::GetOrderResultResponse {
            result: self
                .broker
                .order_result(
                    request
                        .into_inner()
                        .order_id
                        .ok_or_else(|| Status::invalid_argument("missing field: order_id"))?
                        .try_into()?,
                    account,
                )
                .await?
                .map(|(order, result)| encode_order_result(order, result))
                .transpose()?,
        }))
    }

    async fn list_order_results(
        &self,
        request: Request<proto::ListOrderResultsRequest>,
    ) -> Result<Response<proto::ListOrderResultsResponse>, Status> {
        let account = authenticated_client(&request)?.account();
        let request = request.into_inner();

        Ok(Response::new(proto::ListOrderResultsResponse {
            results: self
                .broker
                .order_results(
                    decode_timestamp(
                        request
                            .from
                            .ok_or_else(|| Status::invalid_argument("missing field: from"))?,
                    )?,
                    decode_timestamp(
                        request
                            .to
                            .ok_or_else(|| Status::invalid_argument("missing field: to"))?,
                    )?,
                    account,
                )
                .await?
                .into_iter()
                .map(|(order, result)| encode_order_result(order, Some(result)))
                .collect::<Result<_, _>>()?,
        }))
    }

    async fn stream_order_results(
        &self,
        request: Request<proto::StreamOrderResultsRequest>,
    ) -> Result<Response<Self::StreamOrderResultsStream>, Status> {
        let account = authenticated_client(&request)?.account();

        Ok(Response::new(
            self.broker
                .stream_order_results(
                    decode_timestamp(
                        request
                            .into_inner()
                            .since
                            .ok_or_else(|| Status::invalid_argument("missing field: since"))?,
                    )?,
                    account,
                )
                .await?
                .map(|result| {
                    let (order, result) = result?;

                    Ok(proto::StreamOrderResultsResponse {
                        result: Some(encode_order_result(order, Some(result))?),
                    })
                })
                .take_until(self.shutdown.clone())
                .chain(stream::once(ready(Err(Status::unavailable(
                    "server shutting down",
                )))))
                .boxed(),
        ))
    }

    async fn cancel_order(
        &self,
        request: Request<proto::CancelOrderRequest>,
    ) -> Result<Response<proto::CancelOrderResponse>, Status> {
        let account = authenticated_client(&request)?.account();

        self.broker
            .cancel_order(
                request
                    .into_inner()
                    .order_id
                    .ok_or_else(|| Status::invalid_argument("missing field: order_id"))?
                    .try_into()?,
                account,
            )
            .await?;

        Ok(Response::new(proto::CancelOrderResponse {}))
    }

    async fn analyze_order(
        &self,
        request: Request<proto::AnalyzeOrderRequest>,
    ) -> Result<Response<proto::AnalyzeOrderResponse>, Status> {
        let account = authenticated_client(&request)?.account();

        Ok(Response::new(proto::AnalyzeOrderResponse {
            analysis: Some(
                self.broker
                    .analyze_order(
                        &OrderValue::try_from(
                            request
                                .into_inner()
                                .order
                                .ok_or_else(|| Status::invalid_argument("missing field: order"))?,
                        )?,
                        account,
                    )
                    .await?
                    .try_into()?,
            ),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AccountId, Client,
        external_broker_client::{ExternalBrokerClientError, StubExternalBrokerClient},
        grpc::{conversion::encode_timestamp, proto::broker_service_server::BrokerService as _},
        test::*,
        trade_store::TradeStore,
    };
    use core::future::pending;
    use jiff::Timestamp;
    use piccat_core::{ContractValue, Currency, OrderAnalysis, OrderType, Position};
    use rust_decimal::Decimal;
    use uuid::Uuid;

    const TEST_ACCOUNT: AccountId = LIVE_ACCOUNT;

    fn account_request<T>(message: T) -> Request<T> {
        request_for_account(TEST_ACCOUNT, message)
    }

    fn request_for_account<T>(account: AccountId, message: T) -> Request<T> {
        request_for_client(client_for_account(account), message)
    }

    fn other_client_request<T>(message: T) -> Request<T> {
        request_for_client(
            Client::new(*OTHER_CLIENT, "bar".into(), TEST_ACCOUNT),
            message,
        )
    }

    fn request_for_client<T>(client: Client, message: T) -> Request<T> {
        let mut request = Request::new(message);

        request.extensions_mut().insert(Arc::new(client));

        request
    }

    async fn create_service_with_shutdown(
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> BrokerService {
        let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
            create_broker(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .into(),
            )
            .await;

        BrokerService::new(
            broker,
            contract_news_provider,
            market_data_provider,
            market_depth_provider,
            shutdown,
        )
    }

    mod paper {
        use super::*;

        #[tokio::test]
        async fn return_true_for_paper_account() {
            let (service, _) = create_service(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .with_paper_account(TEST_ACCOUNT)
                    .into(),
            )
            .await;

            assert!(
                service
                    .is_paper(account_request(proto::IsPaperRequest {}))
                    .await
                    .unwrap()
                    .into_inner()
                    .paper,
            );
        }

        #[tokio::test]
        async fn reject_missing_client() {
            assert_eq!(
                create_default_service()
                    .await
                    .is_paper(Request::new(proto::IsPaperRequest {}))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::Unauthenticated,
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

    mod find_contracts {
        use super::*;

        #[tokio::test]
        async fn return_contract_from_client() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .find_contracts(Request::new(proto::FindContractsRequest {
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
                    .find_contracts(Request::new(proto::FindContractsRequest {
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

    mod list_trading_days {
        use super::*;

        #[tokio::test]
        async fn return_days_from_client() {
            let (service, _) = create_service(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .with_trading_days(vec![sample_trading_day()])
                    .into(),
            )
            .await;

            assert_eq!(
                service
                    .list_trading_days(Request::new(proto::ListTradingDaysRequest {
                        contract_id: Some(sample_contract_id()),
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .days,
                [proto::TradingDay::from(sample_trading_day())],
            );
        }

        #[tokio::test]
        async fn reject_missing_contract_id() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .list_trading_days(Request::new(proto::ListTradingDaysRequest {
                        contract_id: None,
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn surface_unknown_contract_as_internal_error() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .list_trading_days(Request::new(proto::ListTradingDaysRequest {
                        contract_id: Some(proto::ContractId { value: 999 }),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::Internal,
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
                    .is_market_data_subscribed(account_request(
                        proto::IsMarketDataSubscribedRequest {
                            contract_id: Some(sample_contract_id()),
                        }
                    ))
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
                .subscribe_market_data(account_request(proto::SubscribeMarketDataRequest {
                    contract_ids: vec![sample_contract_id()],
                }))
                .await
                .unwrap();

            assert!(
                service
                    .is_market_data_subscribed(account_request(
                        proto::IsMarketDataSubscribedRequest {
                            contract_id: Some(sample_contract_id()),
                        }
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .subscribed,
            );
        }

        #[tokio::test]
        async fn list_market_data_subscriptions() {
            let service = create_default_service().await;

            service
                .subscribe_market_data(account_request(proto::SubscribeMarketDataRequest {
                    contract_ids: vec![sample_contract_id()],
                }))
                .await
                .unwrap();

            assert_eq!(
                service
                    .list_market_data_subscriptions(account_request(
                        proto::ListMarketDataSubscriptionsRequest {}
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .contracts
                    .len(),
                1,
            );
        }

        #[tokio::test]
        async fn report_unsubscribed_after_unsubscription() {
            let service = create_default_service().await;

            service
                .subscribe_market_data(account_request(proto::SubscribeMarketDataRequest {
                    contract_ids: vec![sample_contract_id()],
                }))
                .await
                .unwrap();
            service
                .unsubscribe_market_data(account_request(proto::UnsubscribeMarketDataRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();

            assert!(
                !service
                    .is_market_data_subscribed(account_request(
                        proto::IsMarketDataSubscribedRequest {
                            contract_id: Some(sample_contract_id()),
                        }
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .subscribed,
            );
        }

        #[tokio::test]
        async fn propagate_rule_query_failure_of_subscribed_contract() {
            let (service, _) = create_service(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .with_contract_rule(SAMPLE_SYMBOL, Err(ExternalBrokerClientError::new("foo")))
                    .into(),
            )
            .await;

            service
                .subscribe_market_data(account_request(proto::SubscribeMarketDataRequest {
                    contract_ids: vec![sample_contract_id()],
                }))
                .await
                .unwrap();
            service
                .subscribe_market_depth(account_request(proto::SubscribeMarketDepthRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();

            assert_eq!(
                service
                    .list_market_data_subscriptions(account_request(
                        proto::ListMarketDataSubscriptionsRequest {},
                    ))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::Unavailable,
            );
            assert_eq!(
                service
                    .list_market_depth_subscriptions(account_request(
                        proto::ListMarketDepthSubscriptionsRequest {},
                    ))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::Unavailable,
            );
        }

        #[tokio::test]
        async fn fail_unsubscribe_without_subscribe() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .unsubscribe_market_data(account_request(proto::UnsubscribeMarketDataRequest {
                        contract_id: Some(sample_contract_id()),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
        }

        #[tokio::test]
        async fn reject_unsubscription_with_missing_contract_id() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .unsubscribe_market_data(account_request(proto::UnsubscribeMarketDataRequest {
                        contract_id: None,
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }
    }

    mod subscription_clients {
        use super::*;

        async fn create_subscribed_service() -> BrokerService {
            let service = create_default_service().await;

            service
                .subscribe_market_data(account_request(proto::SubscribeMarketDataRequest {
                    contract_ids: vec![sample_contract_id()],
                }))
                .await
                .unwrap();
            service
                .subscribe_market_depth(account_request(proto::SubscribeMarketDepthRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();
            service
                .subscribe_contract_news(account_request(proto::SubscribeContractNewsRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();

            service
        }

        #[tokio::test]
        async fn hide_subscriptions_of_other_client() {
            let service = create_subscribed_service().await;

            assert!(
                !service
                    .is_market_data_subscribed(other_client_request(
                        proto::IsMarketDataSubscribedRequest {
                            contract_id: Some(sample_contract_id()),
                        }
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .subscribed,
            );
            assert!(
                !service
                    .is_market_depth_subscribed(other_client_request(
                        proto::IsMarketDepthSubscribedRequest {
                            contract_id: Some(sample_contract_id()),
                        }
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .subscribed,
            );
            assert_eq!(
                service
                    .list_market_data_subscriptions(other_client_request(
                        proto::ListMarketDataSubscriptionsRequest {},
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .contracts,
                [],
            );
            assert_eq!(
                service
                    .list_market_depth_subscriptions(other_client_request(
                        proto::ListMarketDepthSubscriptionsRequest {},
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .contracts,
                [],
            );
        }

        #[tokio::test]
        async fn fail_unsubscription_of_other_client() {
            let service = create_subscribed_service().await;

            for result in [
                service
                    .unsubscribe_market_data(other_client_request(
                        proto::UnsubscribeMarketDataRequest {
                            contract_id: Some(sample_contract_id()),
                        },
                    ))
                    .await
                    .map(|_| ()),
                service
                    .unsubscribe_market_depth(other_client_request(
                        proto::UnsubscribeMarketDepthRequest {
                            contract_id: Some(sample_contract_id()),
                        },
                    ))
                    .await
                    .map(|_| ()),
                service
                    .unsubscribe_contract_news(other_client_request(
                        proto::UnsubscribeContractNewsRequest {
                            contract_id: Some(sample_contract_id()),
                        },
                    ))
                    .await
                    .map(|_| ()),
            ] {
                assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);
            }

            assert!(
                service
                    .is_market_data_subscribed(account_request(
                        proto::IsMarketDataSubscribedRequest {
                            contract_id: Some(sample_contract_id()),
                        }
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .subscribed,
            );
        }

        #[tokio::test]
        async fn reject_missing_client() {
            assert_eq!(
                create_default_service()
                    .await
                    .subscribe_market_data(Request::new(proto::SubscribeMarketDataRequest {
                        contract_ids: vec![sample_contract_id()],
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::Unauthenticated,
            );
        }
    }

    mod market_depth {
        use super::*;

        #[tokio::test]
        async fn subscribe_then_unsubscribe() {
            let service = create_default_service().await;

            service
                .subscribe_market_depth(account_request(proto::SubscribeMarketDepthRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();

            service
                .unsubscribe_market_depth(account_request(proto::UnsubscribeMarketDepthRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn report_unsubscribed_before_subscription() {
            let service = create_default_service().await;

            assert!(
                !service
                    .is_market_depth_subscribed(account_request(
                        proto::IsMarketDepthSubscribedRequest {
                            contract_id: Some(sample_contract_id()),
                        }
                    ))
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
                .subscribe_market_depth(account_request(proto::SubscribeMarketDepthRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();

            assert!(
                service
                    .is_market_depth_subscribed(account_request(
                        proto::IsMarketDepthSubscribedRequest {
                            contract_id: Some(sample_contract_id()),
                        }
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .subscribed,
            );
        }

        #[tokio::test]
        async fn list_market_depth_subscriptions() {
            let service = create_default_service().await;

            service
                .subscribe_market_depth(account_request(proto::SubscribeMarketDepthRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();

            assert_eq!(
                service
                    .list_market_depth_subscriptions(account_request(
                        proto::ListMarketDepthSubscriptionsRequest {}
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .contracts
                    .len(),
                1,
            );
        }

        #[tokio::test]
        async fn fail_unsubscribe_without_subscribe() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .unsubscribe_market_depth(account_request(
                        proto::UnsubscribeMarketDepthRequest {
                            contract_id: Some(sample_contract_id()),
                        }
                    ))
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
                    .get_market_depth(account_request(proto::GetMarketDepthRequest {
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
                    .get_market_data(account_request(proto::GetMarketDataRequest {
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
                .get_market_data_history(account_request(proto::GetMarketDataHistoryRequest {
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
                    .get_market_data_history(account_request(proto::GetMarketDataHistoryRequest {
                        contract_id: Some(sample_contract_id()),
                        since: Some(encode_timestamp(sample_time())),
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

    mod bars {
        use super::*;
        use core::time::Duration;

        async fn create_subscribed_service() -> BrokerService {
            let service = create_default_service().await;

            service
                .subscribe_market_data(account_request(proto::SubscribeMarketDataRequest {
                    contract_ids: vec![sample_contract_id()],
                }))
                .await
                .unwrap();

            service
        }

        #[tokio::test]
        async fn return_no_latest_bar_after_subscription() {
            assert_eq!(
                create_subscribed_service()
                    .await
                    .get_latest_bar(account_request(proto::GetLatestBarRequest {
                        contract_id: Some(sample_contract_id()),
                        interval: Some(Duration::from_mins(1).try_into().unwrap()),
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .bar,
                None,
            );
        }

        #[tokio::test]
        async fn fail_latest_bar_query_before_subscription() {
            assert_eq!(
                create_default_service()
                    .await
                    .get_latest_bar(account_request(proto::GetLatestBarRequest {
                        contract_id: Some(sample_contract_id()),
                        interval: Some(Duration::from_mins(1).try_into().unwrap()),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
        }

        #[tokio::test]
        async fn reject_latest_bar_request_with_missing_contract_id() {
            assert_eq!(
                create_default_service()
                    .await
                    .get_latest_bar(account_request(proto::GetLatestBarRequest {
                        contract_id: None,
                        interval: Some(Duration::from_mins(1).try_into().unwrap()),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn reject_latest_bar_request_with_missing_interval() {
            assert_eq!(
                create_subscribed_service()
                    .await
                    .get_latest_bar(account_request(proto::GetLatestBarRequest {
                        contract_id: Some(sample_contract_id()),
                        interval: None,
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn reject_latest_bar_request_with_negative_interval() {
            assert_eq!(
                create_subscribed_service()
                    .await
                    .get_latest_bar(account_request(proto::GetLatestBarRequest {
                        contract_id: Some(sample_contract_id()),
                        interval: Some(prost_types::Duration {
                            seconds: -60,
                            nanos: 0,
                        }),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn return_no_bars_after_subscription() {
            assert_eq!(
                create_subscribed_service()
                    .await
                    .list_bars(account_request(proto::ListBarsRequest {
                        contract_id: Some(sample_contract_id()),
                        interval: Some(Duration::from_mins(1).try_into().unwrap()),
                        since: Some(encode_timestamp(sample_time())),
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .bars,
                [],
            );
        }

        #[tokio::test]
        async fn fail_bar_list_query_before_subscription() {
            assert_eq!(
                create_default_service()
                    .await
                    .list_bars(account_request(proto::ListBarsRequest {
                        contract_id: Some(sample_contract_id()),
                        interval: Some(Duration::from_mins(1).try_into().unwrap()),
                        since: Some(encode_timestamp(sample_time())),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
        }

        #[tokio::test]
        async fn reject_bar_list_request_with_missing_since() {
            assert_eq!(
                create_subscribed_service()
                    .await
                    .list_bars(account_request(proto::ListBarsRequest {
                        contract_id: Some(sample_contract_id()),
                        interval: Some(Duration::from_mins(1).try_into().unwrap()),
                        since: None,
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn reject_bar_list_request_with_missing_interval() {
            assert_eq!(
                create_subscribed_service()
                    .await
                    .list_bars(account_request(proto::ListBarsRequest {
                        contract_id: Some(sample_contract_id()),
                        interval: None,
                        since: Some(encode_timestamp(sample_time())),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn reject_bar_list_request_with_negative_interval() {
            assert_eq!(
                create_subscribed_service()
                    .await
                    .list_bars(account_request(proto::ListBarsRequest {
                        contract_id: Some(sample_contract_id()),
                        interval: Some(prost_types::Duration {
                            seconds: -60,
                            nanos: 0,
                        }),
                        since: Some(encode_timestamp(sample_time())),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn reject_bar_list_request_with_invalid_since() {
            assert_eq!(
                create_subscribed_service()
                    .await
                    .list_bars(account_request(proto::ListBarsRequest {
                        contract_id: Some(sample_contract_id()),
                        interval: Some(Duration::from_mins(1).try_into().unwrap()),
                        since: Some(prost_types::Timestamp {
                            seconds: 1,
                            nanos: -1,
                        }),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }
    }

    mod bar_stream {
        use super::*;
        use core::time::Duration;
        use futures::{
            channel::{mpsc::unbounded, oneshot},
            poll,
        };
        use tokio::time::timeout;

        fn request() -> proto::StreamBarsRequest {
            proto::StreamBarsRequest {
                contract_id: Some(sample_contract_id()),
                interval: Some(Duration::from_mins(1).try_into().unwrap()),
                since: Some(encode_timestamp(sample_time())),
            }
        }

        async fn reject(request: proto::StreamBarsRequest) -> tonic::Code {
            create_default_service()
                .await
                .stream_bars(account_request(request))
                .await
                .err()
                .unwrap()
                .code()
        }

        async fn subscribe(service: &BrokerService) {
            service
                .subscribe_market_data(account_request(proto::SubscribeMarketDataRequest {
                    contract_ids: vec![sample_contract_id()],
                }))
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn yield_bar() {
            let (sender, receiver) = unbounded();
            let (service, _) = create_service(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_tick_stream(receiver)
                    .into(),
            )
            .await;

            subscribe(&service).await;

            let time = next_minute();

            for time in [time, time + Duration::from_mins(1)] {
                sender.unbounded_send(Ok(trade(time))).unwrap();
            }

            assert_eq!(
                timeout(
                    Duration::from_secs(5),
                    service
                        .stream_bars(account_request(request()))
                        .await
                        .unwrap()
                        .into_inner()
                        .next(),
                )
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .bar
                .unwrap()
                .opened_at,
                Some(encode_timestamp(time)),
            );
        }

        #[tokio::test]
        async fn end_with_error_on_shutdown() {
            let (sender, receiver) = oneshot::channel::<()>();
            let service = create_service_with_shutdown(receiver.map(|_| ())).await;

            subscribe(&service).await;

            let mut stream = service
                .stream_bars(account_request(request()))
                .await
                .unwrap()
                .into_inner();

            assert!(poll!(stream.next()).is_pending());
            sender.send(()).unwrap();
            assert_eq!(
                stream.next().await.unwrap().unwrap_err().code(),
                tonic::Code::Unavailable,
            );
            assert!(stream.next().await.is_none());
        }

        #[tokio::test]
        async fn end_with_error_after_shutdown() {
            let service = create_service_with_shutdown(ready(())).await;

            subscribe(&service).await;

            assert_eq!(
                service
                    .stream_bars(account_request(request()))
                    .await
                    .unwrap()
                    .into_inner()
                    .next()
                    .await
                    .unwrap()
                    .unwrap_err()
                    .code(),
                tonic::Code::Unavailable,
            );
        }

        #[tokio::test]
        async fn fail_before_subscription() {
            assert_eq!(reject(request()).await, tonic::Code::NotFound);
        }

        #[tokio::test]
        async fn reject_missing_contract_id() {
            assert_eq!(
                reject(proto::StreamBarsRequest {
                    contract_id: None,
                    ..request()
                })
                .await,
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn reject_missing_interval() {
            assert_eq!(
                reject(proto::StreamBarsRequest {
                    interval: None,
                    ..request()
                })
                .await,
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn reject_negative_interval() {
            assert_eq!(
                reject(proto::StreamBarsRequest {
                    interval: Some(prost_types::Duration {
                        seconds: -60,
                        nanos: 0,
                    }),
                    ..request()
                })
                .await,
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn reject_unsupported_interval() {
            assert_eq!(
                reject(proto::StreamBarsRequest {
                    interval: Some(Duration::from_mins(2).try_into().unwrap()),
                    ..request()
                })
                .await,
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn reject_missing_since() {
            assert_eq!(
                reject(proto::StreamBarsRequest {
                    since: None,
                    ..request()
                })
                .await,
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn reject_invalid_since() {
            assert_eq!(
                reject(proto::StreamBarsRequest {
                    since: Some(prost_types::Timestamp {
                        seconds: 1,
                        nanos: -1,
                    }),
                    ..request()
                })
                .await,
                tonic::Code::InvalidArgument,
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
                        since: Some(encode_timestamp(sample_time())),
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
                    .list_contract_news_articles(account_request(
                        proto::ListContractNewsArticlesRequest {
                            contract_id: Some(sample_contract_id()),
                            since: Some(encode_timestamp(sample_time())),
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
                .subscribe_contract_news(account_request(proto::SubscribeContractNewsRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();

            assert!(
                service
                    .list_contract_news_articles(account_request(
                        proto::ListContractNewsArticlesRequest {
                            contract_id: Some(sample_contract_id()),
                            since: Some(encode_timestamp(sample_time())),
                        }
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .articles
                    .is_empty(),
            );
        }

        #[tokio::test]
        async fn fail_contract_news_after_unsubscription() {
            let service = create_default_service().await;

            service
                .subscribe_contract_news(account_request(proto::SubscribeContractNewsRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();
            service
                .unsubscribe_contract_news(account_request(proto::UnsubscribeContractNewsRequest {
                    contract_id: Some(sample_contract_id()),
                }))
                .await
                .unwrap();

            assert_eq!(
                service
                    .list_contract_news_articles(account_request(
                        proto::ListContractNewsArticlesRequest {
                            contract_id: Some(sample_contract_id()),
                            since: Some(encode_timestamp(sample_time())),
                        }
                    ))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
        }

        #[tokio::test]
        async fn fail_contract_news_unsubscription_without_subscription() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .unsubscribe_contract_news(account_request(
                        proto::UnsubscribeContractNewsRequest {
                            contract_id: Some(sample_contract_id()),
                        }
                    ))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
        }

        #[tokio::test]
        async fn reject_contract_news_unsubscription_with_missing_contract_id() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .unsubscribe_contract_news(account_request(
                        proto::UnsubscribeContractNewsRequest { contract_id: None }
                    ))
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
            let (service, _) = create_service(
                StubExternalBrokerClient::new(
                    [(Currency::Usd, Decimal::new(10_000_000, 2))].into(),
                    Default::default(),
                    vec![],
                )
                .into(),
            )
            .await;

            let portfolio = service
                .get_portfolio(account_request(proto::GetPortfolioRequest {}))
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
            let (service, _) = create_service(
                StubExternalBrokerClient::new(
                    Default::default(),
                    [(
                        ContractValue::new(
                            SAMPLE_SYMBOL.into(),
                            Currency::Usd,
                            SAMPLE_EXCHANGE.into(),
                        ),
                        Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
                    )]
                    .into(),
                    vec![],
                )
                .into(),
            )
            .await;

            assert_eq!(
                service
                    .get_portfolio(account_request(proto::GetPortfolioRequest {}))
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

    mod orders {
        use super::*;

        #[tokio::test]
        async fn submit_order() {
            let (service, stub) = create_service(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .into(),
            )
            .await;

            let response = service
                .submit_order(account_request(proto::SubmitOrderRequest {
                    order: Some(sample_order_value().try_into().unwrap()),
                    rationale: "submitting a sample order".into(),
                    order_id: Some(Uuid::now_v7().into()),
                }))
                .await
                .unwrap()
                .into_inner();

            assert_eq!(stub.submitted_orders().await.len(), 1);
            assert!(response.order.is_some());
        }

        #[tokio::test]
        async fn return_resubmitted_order() {
            let (service, stub) = create_service(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .into(),
            )
            .await;
            let id = proto::Uuid::from(Uuid::now_v7());

            for _ in 0..2 {
                assert_eq!(
                    service
                        .submit_order(account_request(proto::SubmitOrderRequest {
                            order: Some(sample_order_value().try_into().unwrap()),
                            rationale: "submitting a sample order".into(),
                            order_id: Some(id.clone()),
                        }))
                        .await
                        .unwrap()
                        .into_inner()
                        .order
                        .unwrap()
                        .id,
                    Some(id.clone()),
                );
            }

            assert_eq!(stub.submitted_orders().await.len(), 1);
        }

        #[tokio::test]
        async fn hide_existing_order() {
            let service = create_default_service().await;
            let id = Uuid::now_v7();
            let request = |rationale: &str| proto::SubmitOrderRequest {
                order: Some(sample_order_value().try_into().unwrap()),
                rationale: rationale.into(),
                order_id: Some(id.into()),
            };

            service
                .submit_order(account_request(request("submitting a sample order")))
                .await
                .unwrap();

            for request in [
                {
                    let mut request = Request::new(request("submitting a sample order"));

                    request.extensions_mut().insert(Arc::new(Client::new(
                        OTHER_CLIENT_ID.parse().unwrap(),
                        "bar".into(),
                        TEST_ACCOUNT,
                    )));

                    request
                },
                account_request(request("changing a rationale")),
            ] {
                let status = service.submit_order(request).await.unwrap_err();

                assert_eq!(status.code(), tonic::Code::AlreadyExists);
                assert_eq!(status.message(), format!("order {id} already exists"));
            }
        }

        #[tokio::test]
        async fn reject_submission_with_invalid_id() {
            let (service, stub) = create_service(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .into(),
            )
            .await;

            for order_id in [
                None,
                Some(Uuid::nil().into()),
                Some(proto::Uuid { value: vec![0; 15] }),
            ] {
                assert_eq!(
                    service
                        .submit_order(account_request(proto::SubmitOrderRequest {
                            order: Some(sample_order_value().try_into().unwrap()),
                            rationale: "submitting a sample order".into(),
                            order_id,
                        }))
                        .await
                        .unwrap_err()
                        .code(),
                    tonic::Code::InvalidArgument,
                );
            }

            assert!(stub.submitted_orders().await.is_empty());
        }

        #[tokio::test]
        async fn fail_cancel_for_unknown_order() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .cancel_order(account_request(proto::CancelOrderRequest {
                        order_id: Some(Uuid::now_v7().into()),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
        }

        #[tokio::test]
        async fn fail_cancel_for_other_account() {
            let (service, stub) = create_service(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .into(),
            )
            .await;

            let order = service
                .submit_order(account_request(proto::SubmitOrderRequest {
                    order: Some(sample_order_value().try_into().unwrap()),
                    rationale: "submitting before cancellation".into(),
                    order_id: Some(Uuid::now_v7().into()),
                }))
                .await
                .unwrap()
                .into_inner()
                .order
                .unwrap();

            assert_eq!(
                service
                    .cancel_order(request_for_account(
                        PAPER_ACCOUNT,
                        proto::CancelOrderRequest { order_id: order.id },
                    ))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::NotFound,
            );
            assert!(stub.cancelled_orders().await.is_empty());
        }

        #[tokio::test]
        async fn propagate_cancellation_to_client() {
            let (service, stub) = create_service(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .into(),
            )
            .await;

            let order = service
                .submit_order(account_request(proto::SubmitOrderRequest {
                    order: Some(sample_order_value().try_into().unwrap()),
                    rationale: "submitting before cancellation".into(),
                    order_id: Some(Uuid::now_v7().into()),
                }))
                .await
                .unwrap()
                .into_inner()
                .order
                .unwrap();

            service
                .cancel_order(account_request(proto::CancelOrderRequest {
                    order_id: order.id,
                }))
                .await
                .unwrap();

            assert_eq!(stub.cancelled_orders().await, vec!["stub-1".to_owned()]);
        }

        #[tokio::test]
        async fn analyze_order() {
            let (service, _) = create_service(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_analysis(Ok(OrderAnalysis::new(Decimal::new(150, 2), Currency::Usd)))
                    .into(),
            )
            .await;

            let analysis = service
                .analyze_order(account_request(proto::AnalyzeOrderRequest {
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
                    .analyze_order(account_request(proto::AnalyzeOrderRequest {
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
        async fn return_pending_result_for_submitted_order() {
            let service = create_default_service().await;
            let order = service
                .submit_order(account_request(proto::SubmitOrderRequest {
                    order: Some(sample_order_value().try_into().unwrap()),
                    rationale: "submitting an order".into(),
                    order_id: Some(Uuid::now_v7().into()),
                }))
                .await
                .unwrap()
                .into_inner()
                .order
                .unwrap();

            let result = service
                .get_order_result(account_request(proto::GetOrderResultRequest {
                    order_id: order.id.clone(),
                }))
                .await
                .unwrap()
                .into_inner()
                .result
                .unwrap();

            assert_eq!(result.order.unwrap().id, order.id);
            assert!(result.result.is_none());
        }

        #[tokio::test]
        async fn return_absent_result_for_unknown_order() {
            let service = create_default_service().await;

            assert!(
                service
                    .get_order_result(account_request(proto::GetOrderResultRequest {
                        order_id: Some(Uuid::now_v7().into()),
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .result
                    .is_none(),
            );
        }

        #[tokio::test]
        async fn return_absent_result_for_other_account() {
            let service = create_default_service().await;
            let order = service
                .submit_order(account_request(proto::SubmitOrderRequest {
                    order: Some(sample_order_value().try_into().unwrap()),
                    rationale: "submitting an order".into(),
                    order_id: Some(Uuid::now_v7().into()),
                }))
                .await
                .unwrap()
                .into_inner()
                .order
                .unwrap();

            assert!(
                service
                    .get_order_result(request_for_account(
                        PAPER_ACCOUNT,
                        proto::GetOrderResultRequest { order_id: order.id },
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .result
                    .is_none(),
            );
        }

        #[tokio::test]
        async fn reject_get_with_missing_order_id() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .get_order_result(account_request(proto::GetOrderResultRequest {
                        order_id: None,
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn return_fulfilled_result() {
            let (
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
                trade_store,
            ) = create_broker(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .into(),
            )
            .await;
            let service = BrokerService::new(
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
                pending(),
            );
            let order = service
                .submit_order(account_request(proto::SubmitOrderRequest {
                    order: Some(sample_order_value().try_into().unwrap()),
                    rationale: "submitting an order".into(),
                    order_id: Some(Uuid::now_v7().into()),
                }))
                .await
                .unwrap()
                .into_inner()
                .order
                .unwrap();

            trade_store
                .update_order_result(
                    order.id.clone().unwrap().try_into().unwrap(),
                    &Ok(sample_fulfillment()),
                )
                .await
                .unwrap();

            assert!(matches!(
                service
                    .get_order_result(account_request(proto::GetOrderResultRequest {
                        order_id: order.id,
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .result
                    .unwrap()
                    .result,
                Some(proto::order_result::Result::Fulfillment(_)),
            ));
        }

        #[tokio::test]
        async fn return_empty_list_without_completed_orders() {
            let service = create_default_service().await;

            assert!(
                service
                    .list_order_results(account_request(proto::ListOrderResultsRequest {
                        from: Some(encode_timestamp(sample_time())),
                        to: Some(encode_timestamp(Timestamp::now())),
                    }))
                    .await
                    .unwrap()
                    .into_inner()
                    .results
                    .is_empty(),
            );
        }

        #[tokio::test]
        async fn reject_list_with_missing_from() {
            let service = create_default_service().await;

            assert_eq!(
                service
                    .list_order_results(account_request(proto::ListOrderResultsRequest {
                        from: None,
                        to: Some(encode_timestamp(Timestamp::now())),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
            );
        }
    }

    mod order_result_stream {
        use super::*;
        use core::{pin::pin, time::Duration};
        use futures::{channel::oneshot, poll};
        use tokio::{sync::Semaphore, task::yield_now, time::timeout};

        const TEST_TIMEOUT: Duration = Duration::from_secs(5);

        async fn reject(request: proto::StreamOrderResultsRequest) -> tonic::Code {
            create_default_service()
                .await
                .stream_order_results(account_request(request))
                .await
                .err()
                .unwrap()
                .code()
        }

        async fn create_service_with_rejection() -> BrokerService {
            create_service(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected")))
                    .into(),
            )
            .await
            .0
        }

        async fn submit_order(
            service: &BrokerService,
        ) -> Result<Response<proto::SubmitOrderResponse>, Status> {
            service
                .submit_order(account_request(proto::SubmitOrderRequest {
                    order: Some(sample_order_value().try_into().unwrap()),
                    rationale: "submitting an order".into(),
                    order_id: Some(Uuid::now_v7().into()),
                }))
                .await
        }

        async fn stream_order_results(
            service: &BrokerService,
            account: AccountId,
        ) -> BoxStream<'static, Result<proto::StreamOrderResultsResponse, Status>> {
            service
                .stream_order_results(request_for_account(
                    account,
                    proto::StreamOrderResultsRequest {
                        since: Some(encode_timestamp(sample_time())),
                    },
                ))
                .await
                .unwrap()
                .into_inner()
        }

        async fn next(
            stream: &mut BoxStream<'static, Result<proto::StreamOrderResultsResponse, Status>>,
        ) -> proto::OrderResult {
            timeout(TEST_TIMEOUT, stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .result
                .unwrap()
        }

        #[tokio::test]
        async fn yield_stored_failure() {
            let service = create_service_with_rejection().await;

            submit_order(&service).await.unwrap_err();

            let mut stream = stream_order_results(&service, TEST_ACCOUNT).await;
            let result = next(&mut stream).await;

            assert!(result.order.is_some());
            assert_eq!(
                result.result,
                Some(proto::order_result::Result::Error("rejected".into())),
            );
            assert!(poll!(stream.next()).is_pending());
        }

        #[tokio::test]
        async fn yield_stored_fulfillment() {
            let (
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
                trade_store,
            ) = create_broker(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .into(),
            )
            .await;
            let service = BrokerService::new(
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
                pending(),
            );
            let order = submit_order(&service)
                .await
                .unwrap()
                .into_inner()
                .order
                .unwrap();

            trade_store
                .update_order_result(
                    order.id.clone().unwrap().try_into().unwrap(),
                    &Ok(sample_fulfillment()),
                )
                .await
                .unwrap();

            let result = next(&mut stream_order_results(&service, TEST_ACCOUNT).await).await;

            assert_eq!(result.order.unwrap().id, order.id);
            assert_eq!(
                result.result,
                Some(proto::order_result::Result::Fulfillment(
                    sample_fulfillment().try_into().unwrap(),
                )),
            );
        }

        #[tokio::test]
        async fn yield_failure_of_rejected_order() {
            let service = create_service_with_rejection().await;
            let mut stream = stream_order_results(&service, TEST_ACCOUNT).await;

            assert!(poll!(stream.next()).is_pending());

            submit_order(&service).await.unwrap_err();

            assert_eq!(
                next(&mut stream).await.result,
                Some(proto::order_result::Result::Error("rejected".into())),
            );
        }

        #[tokio::test]
        async fn skip_results_of_other_account() {
            let service = create_service_with_rejection().await;
            let mut stream = stream_order_results(&service, PAPER_ACCOUNT).await;

            submit_order(&service).await.unwrap_err();

            assert!(poll!(stream.next()).is_pending());
            assert!(poll!(stream_order_results(&service, PAPER_ACCOUNT).await.next()).is_pending());
        }

        #[tokio::test]
        async fn end_with_error_on_shutdown() {
            let (sender, receiver) = oneshot::channel::<()>();
            let service = create_service_with_shutdown(receiver.map(|_| ())).await;
            let mut stream = stream_order_results(&service, TEST_ACCOUNT).await;

            assert!(poll!(stream.next()).is_pending());
            sender.send(()).unwrap();
            assert_eq!(
                stream.next().await.unwrap().unwrap_err().code(),
                tonic::Code::Unavailable,
            );
            assert!(stream.next().await.is_none());
        }

        #[tokio::test]
        async fn replay_failure_stored_after_shutdown() {
            let gate = Arc::new(Semaphore::new(1));
            let stub = Arc::new(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .with_submission_gate(gate.clone())
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected"))),
            );
            let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
                create_broker(stub.clone()).await;
            let (sender, receiver) = oneshot::channel::<()>();
            let service = BrokerService::new(
                broker.clone(),
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
                receiver.map(|_| ()),
            );
            let mut stream = stream_order_results(&service, TEST_ACCOUNT).await;
            let mut submission = pin!(submit_order(&service));

            while stub.submitted_orders().await.is_empty() {
                assert!(poll!(&mut submission).is_pending());
                yield_now().await;
            }

            sender.send(()).unwrap();

            assert_eq!(
                stream.next().await.unwrap().unwrap_err().code(),
                tonic::Code::Unavailable,
            );
            assert!(stream.next().await.is_none());

            gate.add_permits(1);
            submission.await.unwrap_err();

            let order = stub.submitted_orders().await.remove(0);

            assert_eq!(
                broker
                    .stream_order_results(order.created_at(), TEST_ACCOUNT)
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap()
                    .unwrap(),
                (order, Err("rejected".into())),
            );
        }

        #[tokio::test]
        async fn end_with_error_after_shutdown() {
            assert_eq!(
                stream_order_results(&create_service_with_shutdown(ready(())).await, TEST_ACCOUNT)
                    .await
                    .next()
                    .await
                    .unwrap()
                    .unwrap_err()
                    .code(),
                tonic::Code::Unavailable,
            );
        }

        #[tokio::test]
        async fn reject_missing_since() {
            assert_eq!(
                reject(proto::StreamOrderResultsRequest { since: None }).await,
                tonic::Code::InvalidArgument,
            );
        }

        #[tokio::test]
        async fn reject_invalid_since() {
            assert_eq!(
                reject(proto::StreamOrderResultsRequest {
                    since: Some(prost_types::Timestamp {
                        seconds: 1,
                        nanos: -1,
                    }),
                })
                .await,
                tonic::Code::InvalidArgument,
            );
        }
    }
}
