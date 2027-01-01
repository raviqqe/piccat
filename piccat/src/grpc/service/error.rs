use crate::{
    BrokerError, ContractNewsError, MarketDataError, MarketDepthError,
    subscription_manager::SubscriptionManagerError,
};
use tonic::Status;

impl From<BrokerError> for Status {
    fn from(error: BrokerError) -> Self {
        match error {
            BrokerError::AccountNotFound(_) | BrokerError::OrderNotFound(_) => {
                Self::not_found(error.to_string())
            }
            BrokerError::ContractNotAvailable(_)
            | BrokerError::OrderAlreadyCompleted(_)
            | BrokerError::Portfolio(_) => Self::failed_precondition(error.to_string()),
            BrokerError::Client(_) | BrokerError::ContractRule { .. } => {
                Self::unavailable(error.to_string())
            }
            BrokerError::OrderOutcomeStreamLagged => Self::aborted(error.to_string()),
            BrokerError::BarBuilder(_)
            | BrokerError::Decimal(_)
            | BrokerError::Job(_)
            | BrokerError::Join(_)
            | BrokerError::Store(_) => Self::internal(error.to_string()),
        }
    }
}

impl From<ContractNewsError> for Status {
    fn from(error: ContractNewsError) -> Self {
        match error {
            ContractNewsError::ContractNotSubscribed(_) => Self::not_found(error.to_string()),
            ContractNewsError::SubscriptionLimitReached(_) => {
                Self::resource_exhausted(error.to_string())
            }
            ContractNewsError::Client(_) => Self::unavailable(error.to_string()),
            ContractNewsError::Job(_)
            | ContractNewsError::Join(_)
            | ContractNewsError::Store(_) => Self::internal(error.to_string()),
        }
    }
}

impl From<MarketDataError> for Status {
    fn from(error: MarketDataError) -> Self {
        match error {
            MarketDataError::SubscriptionManager(error) => error.into(),
            MarketDataError::Client(_) => Self::unavailable(error.to_string()),
            MarketDataError::UnsupportedInterval(_) => Self::invalid_argument(error.to_string()),
            MarketDataError::BarCalculator(_) | MarketDataError::Store(_) => {
                Self::internal(error.to_string())
            }
        }
    }
}

impl From<MarketDepthError> for Status {
    fn from(error: MarketDepthError) -> Self {
        match error {
            MarketDepthError::ContractNotSubscribed(_) => Self::not_found(error.to_string()),
            MarketDepthError::SubscriptionLimitReached(_) => {
                Self::resource_exhausted(error.to_string())
            }
            MarketDepthError::Client(_) => Self::unavailable(error.to_string()),
            MarketDepthError::Job(_) | MarketDepthError::Join(_) | MarketDepthError::Store(_) => {
                Self::internal(error.to_string())
            }
        }
    }
}

impl From<SubscriptionManagerError> for Status {
    fn from(error: SubscriptionManagerError) -> Self {
        match error {
            SubscriptionManagerError::ContractNotSubscribed(_) => {
                Self::not_found(error.to_string())
            }
            SubscriptionManagerError::LimitReached(_) => {
                Self::resource_exhausted(error.to_string())
            }
            SubscriptionManagerError::Client(_) => Self::unavailable(error.to_string()),
            SubscriptionManagerError::Job(_)
            | SubscriptionManagerError::Join(_)
            | SubscriptionManagerError::Store(_) => Self::internal(error.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AccountId, bar_builder::BarBuilderError, bar_calculator::BarCalculatorError,
        external_broker_client::ExternalBrokerClientError,
    };
    use core::time::Duration;
    use piccat_core::{ContractId, ContractValue, Currency, JobError, PortfolioError, StoreError};
    use uuid::Uuid;

    #[test]
    fn map_order_not_found_to_not_found() {
        let status = Status::from(BrokerError::OrderNotFound(Uuid::now_v7()));

        assert_eq!(status.code(), tonic::Code::NotFound);
    }

    #[test]
    fn map_contract_not_available_to_failed_precondition() {
        let status = Status::from(BrokerError::ContractNotAvailable(ContractValue::new(
            "AAPL".into(),
            Currency::Usd,
            "SMART".into(),
        )));

        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    }

    #[test]
    fn map_contract_rule_to_unavailable() {
        let status = Status::from(BrokerError::ContractRule {
            id: ContractId::new(1),
            value: ContractValue::new("AAPL".into(), Currency::Usd, "SMART".into()),
            error: ExternalBrokerClientError::new("refused"),
        });

        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    #[test]
    fn map_order_already_completed_to_failed_precondition() {
        let status = Status::from(BrokerError::OrderAlreadyCompleted(Uuid::now_v7()));

        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    }

    #[test]
    fn map_account_not_found_to_not_found() {
        let status = Status::from(BrokerError::AccountNotFound(AccountId::new(1)));

        assert_eq!(status.code(), tonic::Code::NotFound);
    }

    #[test]
    fn map_portfolio_error_to_failed_precondition() {
        let status = Status::from(BrokerError::Portfolio(
            PortfolioError::PositionCurrencyMissing(ContractId::new(7)),
        ));

        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    }

    #[test]
    fn map_client_error_to_unavailable() {
        let status = Status::from(BrokerError::Client(ExternalBrokerClientError::new(
            "refused",
        )));

        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    #[test]
    fn map_order_outcome_stream_lagged_to_aborted() {
        let status = Status::from(BrokerError::OrderOutcomeStreamLagged);

        assert_eq!(status.code(), tonic::Code::Aborted);
    }

    #[test]
    fn map_bar_builder_error_to_internal() {
        let status = Status::from(BrokerError::BarBuilder(BarBuilderError::OutOfOrder(
            "2026-05-21T14:37:30Z".parse().unwrap(),
        )));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_decimal_error_to_internal() {
        let status = Status::from(BrokerError::Decimal("number too large".into()));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_job_error_to_internal() {
        let status = Status::from(BrokerError::Job(JobError::Job("boom".into())));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_join_error_to_internal() {
        let status = Status::from(BrokerError::Join("cancelled".into()));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_store_error_to_internal() {
        let status = Status::from(BrokerError::Store("connection lost".into()));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn preserve_message() {
        let status = Status::from(BrokerError::ContractNotAvailable(ContractValue::new(
            "AAPL".into(),
            Currency::Usd,
            "SMART".into(),
        )));

        assert_eq!(status.message(), "contract AAPL (USD/SMART) not available");
    }

    #[test]
    fn map_market_depth_contract_not_subscribed_to_not_found() {
        let status = Status::from(MarketDepthError::ContractNotSubscribed(ContractId::new(1)));

        assert_eq!(status.code(), tonic::Code::NotFound);
    }

    #[test]
    fn map_market_depth_subscription_limit_reached_to_resource_exhausted() {
        let status = Status::from(MarketDepthError::SubscriptionLimitReached(3));

        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    }

    #[test]
    fn map_market_depth_client_error_to_unavailable() {
        let status = Status::from(MarketDepthError::Client(ExternalBrokerClientError::new(
            "refused",
        )));

        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    #[test]
    fn map_market_depth_job_error_to_internal() {
        let status = Status::from(MarketDepthError::Job(JobError::Job("boom".into())));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_market_depth_join_error_to_internal() {
        let status = Status::from(MarketDepthError::Join("cancelled".into()));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_market_depth_store_error_to_internal() {
        let status = Status::from(MarketDepthError::Store(StoreError::new("connection lost")));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_market_data_subscription_manager_error_to_resource_exhausted() {
        let status = Status::from(MarketDataError::SubscriptionManager(
            SubscriptionManagerError::LimitReached(40),
        ));

        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert_eq!(status.message(), "subscription limit of 40 reached");
    }

    #[test]
    fn map_market_data_client_error_to_unavailable() {
        let status = Status::from(MarketDataError::Client(ExternalBrokerClientError::new(
            "refused",
        )));

        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    #[test]
    fn map_market_data_unsupported_interval_to_invalid_argument() {
        let status = Status::from(MarketDataError::UnsupportedInterval(Duration::from_mins(2)));

        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn map_market_data_bar_calculator_error_to_internal() {
        let status = Status::from(MarketDataError::BarCalculator(BarCalculatorError::Store(
            StoreError::new("boom"),
        )));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_market_data_store_error_to_internal() {
        let status = Status::from(MarketDataError::Store(StoreError::new("connection lost")));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_contract_news_subscription_limit_reached_to_resource_exhausted() {
        let status = Status::from(ContractNewsError::SubscriptionLimitReached(20));

        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    }

    #[test]
    fn map_subscription_manager_contract_not_subscribed_to_not_found() {
        let status = Status::from(SubscriptionManagerError::ContractNotSubscribed(
            ContractId::new(1),
        ));

        assert_eq!(status.code(), tonic::Code::NotFound);
    }

    #[test]
    fn map_subscription_manager_limit_reached_to_resource_exhausted() {
        let status = Status::from(SubscriptionManagerError::LimitReached(3));

        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    }

    #[test]
    fn map_subscription_manager_client_error_to_unavailable() {
        let status = Status::from(SubscriptionManagerError::Client(
            ExternalBrokerClientError::new("refused"),
        ));

        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    #[test]
    fn map_subscription_manager_job_error_to_internal() {
        let status = Status::from(SubscriptionManagerError::Job(JobError::Job("boom".into())));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_subscription_manager_join_error_to_internal() {
        let status = Status::from(SubscriptionManagerError::Join("cancelled".into()));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_subscription_manager_store_error_to_internal() {
        let status = Status::from(SubscriptionManagerError::Store(StoreError::new(
            "connection lost",
        )));

        assert_eq!(status.code(), tonic::Code::Internal);
    }
}
