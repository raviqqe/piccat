use crate::BrokerError;
use tonic::Status;

impl From<BrokerError> for Status {
    fn from(error: BrokerError) -> Self {
        match error {
            BrokerError::AccountNotFound(_)
            | BrokerError::ContractNewsNotSubscribed(_)
            | BrokerError::ContractNotSubscribed(_)
            | BrokerError::ExternalOrderNotFound(_)
            | BrokerError::OrderNotFound(_) => Self::not_found(error.to_string()),
            BrokerError::ContractNotAvailable(_)
            | BrokerError::OrderAlreadyCompleted(_)
            | BrokerError::Portfolio(_) => Self::failed_precondition(error.to_string()),
            BrokerError::Client(_) => Self::unavailable(error.to_string()),
            BrokerError::BarBuilder(_)
            | BrokerError::Decimal(_)
            | BrokerError::Job(_)
            | BrokerError::Join(_)
            | BrokerError::NewsStreamEnded
            | BrokerError::OrderResultStreamEnded
            | BrokerError::Store(_) => Self::internal(error.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bar_builder::BarBuilderError, external_broker_client::ExternalBrokerClientError};
    use chrono::TimeZone;
    use mafty::{ContractId, ContractValue, Currency, JobError, PortfolioError};
    use uuid::Uuid;

    #[test]
    fn map_contract_news_not_subscribed_to_not_found() {
        let status = Status::from(BrokerError::ContractNewsNotSubscribed(ContractId::new(1)));

        assert_eq!(status.code(), tonic::Code::NotFound);
    }

    #[test]
    fn map_contract_not_subscribed_to_not_found() {
        let status = Status::from(BrokerError::ContractNotSubscribed(ContractId::new(1)));

        assert_eq!(status.code(), tonic::Code::NotFound);
    }

    #[test]
    fn map_external_order_not_found_to_not_found() {
        let status = Status::from(BrokerError::ExternalOrderNotFound("ext-1".into()));

        assert_eq!(status.code(), tonic::Code::NotFound);
    }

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
    fn map_order_already_completed_to_failed_precondition() {
        let status = Status::from(BrokerError::OrderAlreadyCompleted(Uuid::now_v7()));

        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    }

    #[test]
    fn map_account_not_found_to_not_found() {
        let status = Status::from(BrokerError::AccountNotFound(Uuid::now_v7()));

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
    fn map_bar_builder_error_to_internal() {
        let status = Status::from(BrokerError::BarBuilder(BarBuilderError::OutOfOrder(
            chrono::Utc
                .with_ymd_and_hms(2026, 5, 21, 14, 37, 30)
                .unwrap(),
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
    fn map_news_stream_ended_to_internal() {
        let status = Status::from(BrokerError::NewsStreamEnded);

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_order_result_stream_ended_to_internal() {
        let status = Status::from(BrokerError::OrderResultStreamEnded);

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn map_store_error_to_internal() {
        let status = Status::from(BrokerError::Store("connection lost".into()));

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn preserve_message() {
        let status = Status::from(BrokerError::ContractNotSubscribed(ContractId::new(42)));

        assert_eq!(status.message(), "contract 42 not subscribed");
    }
}
