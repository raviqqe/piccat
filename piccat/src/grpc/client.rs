//! A gRPC broker client.

mod arguments;
mod signer_arguments;
mod token_interceptor;

pub use self::arguments::BrokerClientArguments;
use self::{signer_arguments::SignerArguments, token_interceptor::TokenInterceptor};
use super::{
    conversion::{
        DecodeError, EncodeError, decode_completed_order_result, decode_order_result,
        encode_timestamp,
    },
    proto,
};
use crate::ClientError;
use alloc::{collections::BTreeSet, sync::Arc};
use async_trait::async_trait;
use core::time::Duration;
use futures::{StreamExt, stream::BoxStream};
use jiff::Timestamp;
use piccat_core::{
    Bar, Contract, ContractId, Currency, MarketData, MarketDataHistory, MarketDepth, NewsArticle,
    Order, OrderAnalysis, OrderFulfillment, OrderValue, Portfolio, Signer, SignerError, TickType,
    Timer, TradingDay,
};
use tonic::{service::interceptor::InterceptedService, transport::Channel};
use uuid::Uuid;

/// A gRPC broker client.
#[derive(Debug)]
pub struct BrokerClient {
    client: proto::broker_service_client::BrokerServiceClient<
        InterceptedService<Channel, TokenInterceptor>,
    >,
}

impl BrokerClient {
    /// Creates a gRPC broker client.
    pub async fn new(
        channel: Channel,
        signer: Arc<dyn Signer + Send + Sync>,
        timer: Arc<dyn Timer + Send + Sync>,
    ) -> Result<Self, SignerError> {
        Ok(Self {
            client: proto::broker_service_client::BrokerServiceClient::with_interceptor(
                channel,
                TokenInterceptor::new(signer, timer).await?,
            ),
        })
    }
}

#[async_trait]
impl crate::BrokerClient for BrokerClient {
    async fn paper(&self) -> Result<bool, ClientError> {
        Ok(self
            .client
            .clone()
            .is_paper(proto::IsPaperRequest {})
            .await?
            .into_inner()
            .paper)
    }

    async fn contract(&self, contract_id: ContractId) -> Result<Contract, ClientError> {
        Ok(self
            .client
            .clone()
            .get_contract(proto::GetContractRequest {
                id: Some(contract_id.into()),
            })
            .await?
            .into_inner()
            .contract
            .ok_or(DecodeError::MissingField("contract"))?
            .try_into()?)
    }

    async fn contracts(&self, ids: &[ContractId]) -> Result<Vec<Contract>, ClientError> {
        Ok(self
            .client
            .clone()
            .list_contracts(proto::ListContractsRequest {
                ids: ids.iter().copied().map(Into::into).collect(),
            })
            .await?
            .into_inner()
            .contracts
            .into_iter()
            .map(Contract::try_from)
            .collect::<Result<_, _>>()?)
    }

    async fn find_contracts(
        &self,
        symbol: &str,
        currency: Currency,
        exchange: Option<&str>,
    ) -> Result<Vec<Contract>, ClientError> {
        Ok(self
            .client
            .clone()
            .find_contracts(proto::FindContractsRequest {
                symbol: symbol.into(),
                currency: proto::Currency::from(currency) as i32,
                exchange: exchange.map(Into::into),
            })
            .await?
            .into_inner()
            .contracts
            .into_iter()
            .map(Contract::try_from)
            .collect::<Result<_, _>>()?)
    }

    async fn trading_days(&self, contract_id: ContractId) -> Result<Vec<TradingDay>, ClientError> {
        Ok(self
            .client
            .clone()
            .list_trading_days(proto::ListTradingDaysRequest {
                contract_id: Some(contract_id.into()),
            })
            .await?
            .into_inner()
            .days
            .into_iter()
            .map(TradingDay::try_from)
            .collect::<Result<_, _>>()?)
    }

    async fn is_market_data_subscribed(
        &self,
        contract_id: ContractId,
    ) -> Result<bool, ClientError> {
        Ok(self
            .client
            .clone()
            .is_market_data_subscribed(proto::IsMarketDataSubscribedRequest {
                contract_id: Some(contract_id.into()),
            })
            .await?
            .into_inner()
            .subscribed)
    }

    async fn market_data_subscriptions(&self) -> Result<Vec<Contract>, ClientError> {
        Ok(self
            .client
            .clone()
            .list_market_data_subscriptions(proto::ListMarketDataSubscriptionsRequest {})
            .await?
            .into_inner()
            .contracts
            .into_iter()
            .map(Contract::try_from)
            .collect::<Result<_, _>>()?)
    }

    async fn subscribe_market_data(
        &self,
        contract_ids: &BTreeSet<ContractId>,
    ) -> Result<(), ClientError> {
        self.client
            .clone()
            .subscribe_market_data(proto::SubscribeMarketDataRequest {
                contract_ids: contract_ids.iter().copied().map(Into::into).collect(),
            })
            .await?;

        Ok(())
    }

    async fn unsubscribe_market_data(&self, contract_id: ContractId) -> Result<(), ClientError> {
        self.client
            .clone()
            .unsubscribe_market_data(proto::UnsubscribeMarketDataRequest {
                contract_id: Some(contract_id.into()),
            })
            .await?;

        Ok(())
    }

    async fn is_market_depth_subscribed(
        &self,
        contract_id: ContractId,
    ) -> Result<bool, ClientError> {
        Ok(self
            .client
            .clone()
            .is_market_depth_subscribed(proto::IsMarketDepthSubscribedRequest {
                contract_id: Some(contract_id.into()),
            })
            .await?
            .into_inner()
            .subscribed)
    }

    async fn market_depth_subscriptions(&self) -> Result<Vec<Contract>, ClientError> {
        Ok(self
            .client
            .clone()
            .list_market_depth_subscriptions(proto::ListMarketDepthSubscriptionsRequest {})
            .await?
            .into_inner()
            .contracts
            .into_iter()
            .map(Contract::try_from)
            .collect::<Result<_, _>>()?)
    }

    async fn subscribe_market_depth(&self, contract_id: ContractId) -> Result<(), ClientError> {
        self.client
            .clone()
            .subscribe_market_depth(proto::SubscribeMarketDepthRequest {
                contract_id: Some(contract_id.into()),
            })
            .await?;

        Ok(())
    }

    async fn unsubscribe_market_depth(&self, contract_id: ContractId) -> Result<(), ClientError> {
        self.client
            .clone()
            .unsubscribe_market_depth(proto::UnsubscribeMarketDepthRequest {
                contract_id: Some(contract_id.into()),
            })
            .await?;

        Ok(())
    }

    async fn news_articles(&self, since: Timestamp) -> Result<Vec<NewsArticle>, ClientError> {
        Ok(self
            .client
            .clone()
            .list_news_articles(proto::ListNewsArticlesRequest {
                since: Some(encode_timestamp(since)),
            })
            .await?
            .into_inner()
            .articles
            .into_iter()
            .map(NewsArticle::try_from)
            .collect::<Result<_, _>>()?)
    }

    async fn subscribe_contract_news(&self, contract_id: ContractId) -> Result<(), ClientError> {
        self.client
            .clone()
            .subscribe_contract_news(proto::SubscribeContractNewsRequest {
                contract_id: Some(contract_id.into()),
            })
            .await?;

        Ok(())
    }

    async fn unsubscribe_contract_news(&self, contract_id: ContractId) -> Result<(), ClientError> {
        self.client
            .clone()
            .unsubscribe_contract_news(proto::UnsubscribeContractNewsRequest {
                contract_id: Some(contract_id.into()),
            })
            .await?;

        Ok(())
    }

    async fn contract_news_articles(
        &self,
        contract_id: ContractId,
        since: Timestamp,
    ) -> Result<Vec<NewsArticle>, ClientError> {
        Ok(self
            .client
            .clone()
            .list_contract_news_articles(proto::ListContractNewsArticlesRequest {
                contract_id: Some(contract_id.into()),
                since: Some(encode_timestamp(since)),
            })
            .await?
            .into_inner()
            .articles
            .into_iter()
            .map(NewsArticle::try_from)
            .collect::<Result<_, _>>()?)
    }

    async fn portfolio(&self) -> Result<Portfolio, ClientError> {
        Ok(self
            .client
            .clone()
            .get_portfolio(proto::GetPortfolioRequest {})
            .await?
            .into_inner()
            .portfolio
            .ok_or(DecodeError::MissingField(
                "get_portfolio_response.portfolio",
            ))?
            .try_into()?)
    }

    async fn market_data(&self, contract_id: ContractId) -> Result<MarketData, ClientError> {
        Ok(self
            .client
            .clone()
            .get_market_data(proto::GetMarketDataRequest {
                contract_id: Some(contract_id.into()),
            })
            .await?
            .into_inner()
            .market_data
            .ok_or(DecodeError::MissingField(
                "get_market_data_response.market_data",
            ))?
            .try_into()?)
    }

    async fn market_data_history(
        &self,
        contract_id: ContractId,
        since: Timestamp,
        price_tick_types: &[TickType],
        size_tick_types: &[TickType],
    ) -> Result<MarketDataHistory, ClientError> {
        Ok(self
            .client
            .clone()
            .get_market_data_history(proto::GetMarketDataHistoryRequest {
                contract_id: Some(contract_id.into()),
                since: Some(encode_timestamp(since)),
                price_tick_types: price_tick_types
                    .iter()
                    .copied()
                    .map(|tick_type| proto::TickType::from(tick_type) as i32)
                    .collect(),
                size_tick_types: size_tick_types
                    .iter()
                    .copied()
                    .map(|tick_type| proto::TickType::from(tick_type) as i32)
                    .collect(),
            })
            .await?
            .into_inner()
            .history
            .ok_or(DecodeError::MissingField(
                "get_market_data_history_response.history",
            ))?
            .try_into()?)
    }

    async fn latest_bar(
        &self,
        contract_id: ContractId,
        interval: Duration,
    ) -> Result<Option<Bar>, ClientError> {
        Ok(self
            .client
            .clone()
            .get_latest_bar(proto::GetLatestBarRequest {
                contract_id: Some(contract_id.into()),
                interval: Some(interval.try_into().map_err(EncodeError::from)?),
            })
            .await?
            .into_inner()
            .bar
            .map(TryInto::try_into)
            .transpose()?)
    }

    async fn bars(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: Timestamp,
    ) -> Result<Vec<Bar>, ClientError> {
        Ok(self
            .client
            .clone()
            .list_bars(proto::ListBarsRequest {
                contract_id: Some(contract_id.into()),
                interval: Some(interval.try_into().map_err(EncodeError::from)?),
                since: Some(encode_timestamp(since)),
            })
            .await?
            .into_inner()
            .bars
            .into_iter()
            .map(TryInto::try_into)
            .collect::<Result<_, _>>()?)
    }

    async fn stream_bars(
        &self,
        contract_id: ContractId,
        interval: Duration,
        since: Timestamp,
    ) -> Result<BoxStream<'static, Result<Bar, ClientError>>, ClientError> {
        Ok(self
            .client
            .clone()
            .stream_bars(proto::StreamBarsRequest {
                contract_id: Some(contract_id.into()),
                interval: Some(interval.try_into().map_err(EncodeError::from)?),
                since: Some(encode_timestamp(since)),
            })
            .await?
            .into_inner()
            .map(|response| {
                Ok(response?
                    .bar
                    .ok_or(DecodeError::MissingField("bar"))?
                    .try_into()?)
            })
            .boxed())
    }

    async fn market_depth(&self, contract_id: ContractId) -> Result<MarketDepth, ClientError> {
        Ok(self
            .client
            .clone()
            .get_market_depth(proto::GetMarketDepthRequest {
                contract_id: Some(contract_id.into()),
            })
            .await?
            .into_inner()
            .depth
            .ok_or(DecodeError::MissingField("depth"))?
            .try_into()?)
    }

    async fn submit_order(
        &self,
        id: Uuid,
        order: &OrderValue,
        rationale: &str,
    ) -> Result<Order, ClientError> {
        Ok(self
            .client
            .clone()
            .submit_order(proto::SubmitOrderRequest {
                order: Some(order.try_into()?),
                rationale: rationale.into(),
                order_id: Some(id.into()),
            })
            .await?
            .into_inner()
            .order
            .ok_or(DecodeError::MissingField("order"))?
            .try_into()?)
    }

    async fn order_result(
        &self,
        order_id: Uuid,
    ) -> Result<Option<(Order, Option<Result<OrderFulfillment, String>>)>, ClientError> {
        Ok(self
            .client
            .clone()
            .get_order_result(proto::GetOrderResultRequest {
                order_id: Some(order_id.into()),
            })
            .await?
            .into_inner()
            .result
            .map(decode_order_result)
            .transpose()?)
    }

    async fn order_results(
        &self,
        from: Timestamp,
        to: Timestamp,
    ) -> Result<Vec<(Order, Result<OrderFulfillment, String>)>, ClientError> {
        Ok(self
            .client
            .clone()
            .list_order_results(proto::ListOrderResultsRequest {
                from: Some(encode_timestamp(from)),
                to: Some(encode_timestamp(to)),
            })
            .await?
            .into_inner()
            .results
            .into_iter()
            .map(decode_completed_order_result)
            .collect::<Result<_, _>>()?)
    }

    async fn stream_order_results(
        &self,
        since: Timestamp,
    ) -> Result<
        BoxStream<'static, Result<(Order, Result<OrderFulfillment, String>), ClientError>>,
        ClientError,
    > {
        Ok(self
            .client
            .clone()
            .stream_order_results(proto::StreamOrderResultsRequest {
                since: Some(encode_timestamp(since)),
            })
            .await?
            .into_inner()
            .map(|response| {
                Ok(decode_completed_order_result(
                    response?
                        .result
                        .ok_or(DecodeError::MissingField("result"))?,
                )?)
            })
            .boxed())
    }

    async fn cancel_order(&self, order_id: Uuid) -> Result<(), ClientError> {
        self.client
            .clone()
            .cancel_order(proto::CancelOrderRequest {
                order_id: Some(order_id.into()),
            })
            .await?;

        Ok(())
    }

    async fn analyze_order(&self, order: &OrderValue) -> Result<OrderAnalysis, ClientError> {
        Ok(self
            .client
            .clone()
            .analyze_order(proto::AnalyzeOrderRequest {
                order: Some(order.try_into()?),
            })
            .await?
            .into_inner()
            .analysis
            .ok_or(DecodeError::MissingField("analysis"))?
            .try_into()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Broker, BrokerClient as _, ContractNewsProvider, MarketDataProvider, MarketDepthProvider,
        external_broker_client::{ExternalBrokerClientError, StubExternalBrokerClient},
        grpc::{Authenticator, BrokerService, create_server},
        test::{
            LIVE_ACCOUNT, SAMPLE_EXCHANGE, SAMPLE_SYMBOL, create_authenticator,
            create_authenticator_with_key, create_broker, create_default_service, next_minute,
            sample_contract, sample_fulfillment, sample_order_value, sample_time,
            sample_trading_day, trade,
        },
        trade_store::TradeStore,
    };
    use core::future::{Future, pending};
    use futures::FutureExt;
    use piccat_core::{
        ClockTimer, LocalSigner, Money,
        test::{ED25519_KEY, ML_DSA_65_KEY},
    };
    use rust_decimal::Decimal;
    use tokio::{spawn, task::JoinHandle};
    use tonic::transport::{Server, server::TcpIncoming};

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    fn status_code(error: Option<ClientError>) -> tonic::Code {
        let Some(ClientError::Status(status)) = error else {
            panic!("expected a status error");
        };

        status.code()
    }

    async fn connect(
        broker: Broker,
        contract_news_provider: ContractNewsProvider,
        market_data_provider: MarketDataProvider,
        market_depth_provider: MarketDepthProvider,
    ) -> BrokerClient {
        connect_service(
            BrokerService::new(
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
                pending(),
            ),
            pending(),
        )
        .await
        .0
    }

    async fn connect_service(
        service: BrokerService,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> (BrokerClient, JoinHandle<()>) {
        connect_service_with_key(service, create_authenticator(), &ED25519_KEY, shutdown).await
    }

    async fn connect_service_with_key(
        service: BrokerService,
        authenticator: Authenticator,
        key: &[u8],
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> (BrokerClient, JoinHandle<()>) {
        let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let address = incoming.local_addr().unwrap();

        let server = spawn(async move {
            Server::builder()
                .add_service(create_server(service, authenticator))
                .serve_with_incoming_shutdown(incoming, shutdown)
                .await
                .unwrap();
        });

        (
            BrokerClient::new(
                Channel::from_shared(format!("http://{address}"))
                    .unwrap()
                    .connect()
                    .await
                    .unwrap(),
                Arc::new(LocalSigner::from_pem(key).unwrap()),
                Arc::new(ClockTimer::new()),
            )
            .await
            .unwrap(),
            server,
        )
    }

    async fn connect_with_shutdown(
        stream_shutdown: impl Future<Output = ()> + Send + 'static,
        server_shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> (BrokerClient, JoinHandle<()>) {
        let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
            create_broker(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .into(),
            )
            .await;

        connect_service(
            BrokerService::new(
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
                stream_shutdown,
            ),
            server_shutdown,
        )
        .await
    }

    async fn connect_default() -> BrokerClient {
        let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
            create_broker(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .into(),
            )
            .await;

        connect(
            broker,
            contract_news_provider,
            market_data_provider,
            market_depth_provider,
        )
        .await
    }

    mod authentication {
        use super::*;

        // Tokens of ML-DSA-65 are several kilobytes long, and servers limit sizes of metadata.
        #[tokio::test(flavor = "multi_thread")]
        async fn authenticate_with_every_key_algorithm() {
            for key in [&ED25519_KEY, &ML_DSA_65_KEY] {
                assert!(
                    !connect_service_with_key(
                        create_default_service().await,
                        create_authenticator_with_key(key),
                        key,
                        pending(),
                    )
                    .await
                    .0
                    .paper()
                    .await
                    .unwrap()
                );
            }
        }
    }

    mod paper {
        use super::*;

        #[tokio::test(flavor = "multi_thread")]
        async fn return_true_for_paper_account() {
            let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
                create_broker(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .with_paper_account(LIVE_ACCOUNT)
                        .into(),
                )
                .await;
            let client = connect(
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
            )
            .await;

            assert!(client.paper().await.unwrap());
        }
    }

    mod contracts {
        use super::*;

        #[tokio::test(flavor = "multi_thread")]
        async fn get_seeded_contract() {
            assert_eq!(
                connect_default()
                    .await
                    .contract(ContractId::new(1))
                    .await
                    .unwrap(),
                sample_contract(),
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn surface_unknown_contract_as_status_error() {
            let ClientError::Status(status) = connect_default()
                .await
                .contract(ContractId::new(999))
                .await
                .unwrap_err()
            else {
                panic!("expected a status error");
            };

            assert_eq!(status.code(), tonic::Code::Internal);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn surface_rule_query_failure_as_status_error() {
            let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
                create_broker(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .with_contract_rule(
                            SAMPLE_SYMBOL,
                            Err(ExternalBrokerClientError::new("foo")),
                        )
                        .into(),
                )
                .await;
            let ClientError::Status(status) = connect(
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
            )
            .await
            .contract(ContractId::new(1))
            .await
            .unwrap_err() else {
                panic!("expected a status error");
            };

            assert_eq!(status.code(), tonic::Code::Unavailable);
            assert_eq!(
                status.message(),
                "rule of contract 1 (AAPL, USD/SMART): foo",
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn list_seeded_contracts() {
            assert_eq!(
                connect_default()
                    .await
                    .contracts(&[ContractId::new(1)])
                    .await
                    .unwrap(),
                [sample_contract()],
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn find_contracts() {
            assert_eq!(
                connect_default()
                    .await
                    .find_contracts(SAMPLE_SYMBOL, Currency::Usd, Some(SAMPLE_EXCHANGE))
                    .await
                    .unwrap(),
                [sample_contract()],
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn list_trading_days() {
            let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
                create_broker(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .with_trading_days(vec![sample_trading_day()])
                        .into(),
                )
                .await;

            assert_eq!(
                connect(
                    broker,
                    contract_news_provider,
                    market_data_provider,
                    market_depth_provider,
                )
                .await
                .trading_days(ContractId::new(1))
                .await
                .unwrap(),
                [sample_trading_day()],
            );
        }
    }

    mod market_data {
        use super::*;

        #[tokio::test(flavor = "multi_thread")]
        async fn subscribe_then_report_subscription() {
            let client = connect_default().await;

            client
                .subscribe_market_data(&[ContractId::new(1)].into())
                .await
                .unwrap();

            assert!(
                client
                    .is_market_data_subscribed(ContractId::new(1))
                    .await
                    .unwrap(),
            );
            assert_eq!(
                client.market_data_subscriptions().await.unwrap(),
                [sample_contract()],
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn subscribe_then_unsubscribe() {
            let client = connect_default().await;

            client
                .subscribe_market_data(&[ContractId::new(1)].into())
                .await
                .unwrap();
            client
                .unsubscribe_market_data(ContractId::new(1))
                .await
                .unwrap();

            assert!(
                !client
                    .is_market_data_subscribed(ContractId::new(1))
                    .await
                    .unwrap(),
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn fail_unsubscription_before_subscription() {
            let ClientError::Status(status) = connect_default()
                .await
                .unsubscribe_market_data(ContractId::new(1))
                .await
                .unwrap_err()
            else {
                panic!("expected a status error");
            };

            assert_eq!(status.code(), tonic::Code::NotFound);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn report_unsubscribed_before_subscription() {
            assert!(
                !connect_default()
                    .await
                    .is_market_data_subscribed(ContractId::new(1))
                    .await
                    .unwrap(),
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn fail_query_before_subscription() {
            let ClientError::Status(status) = connect_default()
                .await
                .market_data(ContractId::new(1))
                .await
                .unwrap_err()
            else {
                panic!("expected a status error");
            };

            assert_eq!(status.code(), tonic::Code::NotFound);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn fail_history_query_before_subscription() {
            let ClientError::Status(status) = connect_default()
                .await
                .market_data_history(
                    ContractId::new(1),
                    sample_time(),
                    &[TickType::Last],
                    &[TickType::Volume],
                )
                .await
                .unwrap_err()
            else {
                panic!("expected a status error");
            };

            assert_eq!(status.code(), tonic::Code::NotFound);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn return_no_bars_after_subscription() {
            let client = connect_default().await;

            client
                .subscribe_market_data(&[ContractId::new(1)].into())
                .await
                .unwrap();

            assert_eq!(
                client
                    .latest_bar(ContractId::new(1), Duration::from_mins(1))
                    .await
                    .unwrap(),
                None,
            );
            assert_eq!(
                client
                    .bars(ContractId::new(1), Duration::from_mins(1), sample_time())
                    .await
                    .unwrap(),
                [],
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn fail_latest_bar_query_before_subscription() {
            let ClientError::Status(status) = connect_default()
                .await
                .latest_bar(ContractId::new(1), Duration::from_mins(1))
                .await
                .unwrap_err()
            else {
                panic!("expected a status error");
            };

            assert_eq!(status.code(), tonic::Code::NotFound);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn fail_bar_list_query_before_subscription() {
            let ClientError::Status(status) = connect_default()
                .await
                .bars(ContractId::new(1), Duration::from_mins(1), sample_time())
                .await
                .unwrap_err()
            else {
                panic!("expected a status error");
            };

            assert_eq!(status.code(), tonic::Code::NotFound);
        }
    }

    mod bar_stream {
        use super::*;
        use futures::channel::{mpsc::unbounded, oneshot};
        use tokio::time::timeout;

        const INTERVAL: Duration = Duration::from_mins(1);

        async fn stream_bars(
            client: &BrokerClient,
        ) -> BoxStream<'static, Result<Bar, ClientError>> {
            client
                .stream_bars(ContractId::new(1), INTERVAL, sample_time())
                .await
                .unwrap()
        }

        async fn next(
            stream: &mut BoxStream<'static, Result<Bar, ClientError>>,
        ) -> Result<Bar, ClientError> {
            timeout(TEST_TIMEOUT, stream.next()).await.unwrap().unwrap()
        }

        async fn subscribe(client: &BrokerClient) {
            client
                .subscribe_market_data(&[ContractId::new(1)].into())
                .await
                .unwrap();
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn yield_bars_until_unsubscription() {
            let (sender, receiver) = unbounded();
            let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
                create_broker(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .enqueue_tick_stream(receiver)
                        .into(),
                )
                .await;
            let client = connect(
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
            )
            .await;

            subscribe(&client).await;

            let time = next_minute();
            let mut stream = stream_bars(&client).await;

            sender.unbounded_send(Ok(trade(time))).unwrap();

            for index in 1..4 {
                sender
                    .unbounded_send(Ok(trade(time + index * INTERVAL)))
                    .unwrap();

                assert_eq!(
                    next(&mut stream).await.unwrap().opened_at(),
                    time + (index - 1) * INTERVAL,
                );
            }

            client
                .unsubscribe_market_data(ContractId::new(1))
                .await
                .unwrap();

            assert_eq!(
                status_code(next(&mut stream).await.err()),
                tonic::Code::NotFound,
            );
            assert!(stream.next().await.is_none());
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn end_with_error_on_shutdown() {
            let (sender, receiver) = oneshot::channel::<()>();
            let shutdown = receiver.map(|_| ()).shared();
            let (client, server) = connect_with_shutdown(shutdown.clone(), shutdown).await;

            subscribe(&client).await;

            let mut stream = stream_bars(&client).await;

            sender.send(()).unwrap();

            assert_eq!(
                status_code(next(&mut stream).await.err()),
                tonic::Code::Unavailable,
            );
            timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn release_stream_on_drop() {
            let (sender, receiver) = oneshot::channel::<()>();
            let (client, server) = connect_with_shutdown(pending(), receiver.map(|_| ())).await;

            subscribe(&client).await;
            drop(stream_bars(&client).await);
            sender.send(()).unwrap();

            // The server waits for open streams.
            timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn fail_before_subscription() {
            assert_eq!(
                status_code(
                    connect_default()
                        .await
                        .stream_bars(ContractId::new(1), INTERVAL, sample_time())
                        .await
                        .err()
                ),
                tonic::Code::NotFound,
            );
        }
    }

    mod market_depth {
        use super::*;

        #[tokio::test(flavor = "multi_thread")]
        async fn subscribe_then_unsubscribe() {
            let client = connect_default().await;

            client
                .subscribe_market_depth(ContractId::new(1))
                .await
                .unwrap();
            client
                .unsubscribe_market_depth(ContractId::new(1))
                .await
                .unwrap();
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn subscribe_then_report_subscription() {
            let client = connect_default().await;

            client
                .subscribe_market_depth(ContractId::new(1))
                .await
                .unwrap();

            assert!(
                client
                    .is_market_depth_subscribed(ContractId::new(1))
                    .await
                    .unwrap(),
            );
            assert_eq!(
                client.market_depth_subscriptions().await.unwrap(),
                [sample_contract()],
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn report_unsubscribed_before_subscription() {
            assert!(
                !connect_default()
                    .await
                    .is_market_depth_subscribed(ContractId::new(1))
                    .await
                    .unwrap(),
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn fail_query_before_subscription() {
            let ClientError::Status(status) = connect_default()
                .await
                .market_depth(ContractId::new(1))
                .await
                .unwrap_err()
            else {
                panic!("expected a status error");
            };

            assert_eq!(status.code(), tonic::Code::NotFound);
        }
    }

    mod news {
        use super::*;

        #[tokio::test(flavor = "multi_thread")]
        async fn return_empty_for_new_broker() {
            assert!(
                connect_default()
                    .await
                    .news_articles(sample_time())
                    .await
                    .unwrap()
                    .is_empty(),
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn subscribe_then_return_empty_contract_news() {
            let client = connect_default().await;

            client
                .subscribe_contract_news(ContractId::new(1))
                .await
                .unwrap();

            assert!(
                client
                    .contract_news_articles(ContractId::new(1), sample_time())
                    .await
                    .unwrap()
                    .is_empty(),
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn subscribe_then_unsubscribe_contract_news() {
            let client = connect_default().await;

            client
                .subscribe_contract_news(ContractId::new(1))
                .await
                .unwrap();
            client
                .unsubscribe_contract_news(ContractId::new(1))
                .await
                .unwrap();

            let ClientError::Status(status) = client
                .contract_news_articles(ContractId::new(1), sample_time())
                .await
                .unwrap_err()
            else {
                panic!("expected a status error");
            };

            assert_eq!(status.code(), tonic::Code::NotFound);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn fail_contract_news_unsubscription_before_subscription() {
            let ClientError::Status(status) = connect_default()
                .await
                .unsubscribe_contract_news(ContractId::new(1))
                .await
                .unwrap_err()
            else {
                panic!("expected a status error");
            };

            assert_eq!(status.code(), tonic::Code::NotFound);
        }
    }

    mod portfolio {
        use super::*;

        #[tokio::test(flavor = "multi_thread")]
        async fn return_cash_balances() {
            let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
                create_broker(
                    StubExternalBrokerClient::new(
                        [(Currency::Usd, Decimal::new(10_000_000, 2))].into(),
                        Default::default(),
                        vec![],
                    )
                    .into(),
                )
                .await;
            let client = connect(
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
            )
            .await;

            assert_eq!(client.portfolio().await.unwrap().cash().len(), 1);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn return_settled_cash_and_buying_power() {
            let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
                create_broker(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .with_settled_cash(Money::new(Decimal::new(80_000, 0), Currency::Usd))
                        .with_buying_power(Money::new(Decimal::new(320_000, 0), Currency::Usd))
                        .into(),
                )
                .await;
            let portfolio = connect(
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
            )
            .await
            .portfolio()
            .await
            .unwrap();

            assert_eq!(
                portfolio.settled_cash(),
                Some(Money::new(Decimal::new(80_000, 0), Currency::Usd)),
            );
            assert_eq!(
                portfolio.buying_power(),
                Money::new(Decimal::new(320_000, 0), Currency::Usd),
            );
        }
    }

    mod orders {
        use super::*;

        #[tokio::test(flavor = "multi_thread")]
        async fn submit_then_query_pending_result() {
            let client = connect_default().await;

            let order = client
                .submit_order(Uuid::now_v7(), &sample_order_value(), "submitting an order")
                .await
                .unwrap();

            let (returned, result) = client.order_result(order.id()).await.unwrap().unwrap();

            assert_eq!(returned.id(), order.id());
            assert!(result.is_none());
            assert!(
                client
                    .order_results(sample_time(), Timestamp::now())
                    .await
                    .unwrap()
                    .is_empty(),
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn query_unknown_order_result_as_absent() {
            assert!(
                connect_default()
                    .await
                    .order_result(Uuid::now_v7())
                    .await
                    .unwrap()
                    .is_none(),
            );
        }

        #[tokio::test(flavor = "multi_thread")]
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
            let client = connect(
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
            )
            .await;

            let order = client
                .submit_order(Uuid::now_v7(), &sample_order_value(), "submitting an order")
                .await
                .unwrap();

            trade_store
                .update_order_result(order.id(), &Ok(sample_fulfillment()))
                .await
                .unwrap();

            let (returned, result) = client.order_result(order.id()).await.unwrap().unwrap();

            assert_eq!(returned.id(), order.id());
            assert_eq!(result.unwrap().unwrap(), sample_fulfillment());
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn analyze_order() {
            let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
                create_broker(
                    StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                        .enqueue_analysis(Ok(OrderAnalysis::new(
                            Decimal::new(150, 2),
                            Currency::Usd,
                        )))
                        .into(),
                )
                .await;
            let client = connect(
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
            )
            .await;

            assert_eq!(
                client
                    .analyze_order(&sample_order_value())
                    .await
                    .unwrap()
                    .commission_currency(),
                Currency::Usd,
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn fail_cancel_for_unknown_order() {
            let ClientError::Status(status) = connect_default()
                .await
                .cancel_order(Uuid::now_v7())
                .await
                .unwrap_err()
            else {
                panic!("expected a status error");
            };

            assert_eq!(status.code(), tonic::Code::NotFound);
        }
    }

    mod order_result_stream {
        use super::*;
        use futures::channel::oneshot;
        use tokio::{sync::Semaphore, task::yield_now, time::timeout};
        use tokio_util::sync::CancellationToken;

        type OrderResultStream =
            BoxStream<'static, Result<(Order, Result<OrderFulfillment, String>), ClientError>>;

        async fn stream_order_results(client: &BrokerClient) -> OrderResultStream {
            client.stream_order_results(sample_time()).await.unwrap()
        }

        async fn next(
            stream: &mut OrderResultStream,
        ) -> Result<(Order, Result<OrderFulfillment, String>), ClientError> {
            timeout(TEST_TIMEOUT, stream.next()).await.unwrap().unwrap()
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn yield_stored_and_live_results() {
            let (
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
                trade_store,
            ) = create_broker(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .enqueue_submission(Ok(()))
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected")))
                    .into(),
            )
            .await;
            let client = connect(
                broker,
                contract_news_provider,
                market_data_provider,
                market_depth_provider,
            )
            .await;
            let order = client
                .submit_order(Uuid::now_v7(), &sample_order_value(), "submitting an order")
                .await
                .unwrap();

            trade_store
                .update_order_result(order.id(), &Ok(sample_fulfillment()))
                .await
                .unwrap();

            let mut stream = stream_order_results(&client).await;
            let (stored, result) = next(&mut stream).await.unwrap();

            assert_eq!(stored.id(), order.id());
            assert_eq!(result, Ok(sample_fulfillment()));

            client
                .submit_order(Uuid::now_v7(), &sample_order_value(), "expecting rejection")
                .await
                .unwrap_err();

            let (rejected, result) = next(&mut stream).await.unwrap();

            assert_ne!(rejected.id(), order.id());
            assert_eq!(result, Err("rejected".into()));
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn end_with_error_on_shutdown() {
            let (sender, receiver) = oneshot::channel::<()>();
            let shutdown = receiver.map(|_| ()).shared();
            let (client, server) = connect_with_shutdown(shutdown.clone(), shutdown).await;
            let mut stream = stream_order_results(&client).await;

            sender.send(()).unwrap();

            assert_eq!(
                status_code(next(&mut stream).await.err()),
                tonic::Code::Unavailable,
            );
            timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn yield_result_stored_during_shutdown() {
            let gate = Arc::new(Semaphore::new(1));
            let stub = Arc::new(
                StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                    .with_submission_gate(gate.clone())
                    .enqueue_submission(Err(ExternalBrokerClientError::new("rejected"))),
            );
            let (broker, contract_news_provider, market_data_provider, market_depth_provider, _) =
                create_broker(stub.clone()).await;
            let shutdown = CancellationToken::new();
            let stream_shutdown = CancellationToken::new();
            let (client, server) = connect_service(
                BrokerService::new(
                    broker.clone(),
                    contract_news_provider,
                    market_data_provider,
                    market_depth_provider,
                    stream_shutdown.clone().cancelled_owned(),
                ),
                shutdown.clone().cancelled_owned(),
            )
            .await;
            let mut stream = stream_order_results(&client).await;
            let id = Uuid::now_v7();
            let submission = spawn(async move {
                client
                    .submit_order(id, &sample_order_value(), "shutting down")
                    .await
            });

            while stub.submitted_orders().await.is_empty() {
                yield_now().await;
            }

            shutdown.cancel();

            let completion = spawn(async move {
                broker.wait_for_submissions().await;
                stream_shutdown.cancel();
            });

            assert!(
                timeout(Duration::from_millis(100), stream.next())
                    .await
                    .is_err()
            );

            gate.add_permits(1);

            let (order, result) = next(&mut stream).await.unwrap();

            assert_eq!(order.id(), id);
            assert_eq!(result, Err("rejected".into()));
            assert_eq!(
                status_code(next(&mut stream).await.err()),
                tonic::Code::Unavailable,
            );
            submission.await.unwrap().unwrap_err();
            completion.await.unwrap();
            timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn release_stream_on_drop() {
            let (sender, receiver) = oneshot::channel::<()>();
            let (client, server) = connect_with_shutdown(pending(), receiver.map(|_| ())).await;

            drop(stream_order_results(&client).await);
            sender.send(()).unwrap();

            // The server waits for open streams.
            timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
        }
    }
}
