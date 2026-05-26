use hathaway::BrokerError;

/// Maps a broker error to a gRPC status.
// TODO Use `impl From`.
pub fn broker_error_to_status(error: BrokerError) -> tonic::Status {
    match error {
        BrokerError::ContractNewsNotSubscribed(_)
        | BrokerError::ContractNotSubscribed(_)
        | BrokerError::ExternalOrderNotFound(_)
        | BrokerError::OrderNotFound(_) => tonic::Status::not_found(error.to_string()),
        BrokerError::ContractNotAvailable(_) | BrokerError::OrderAlreadyCompleted(_) => {
            tonic::Status::failed_precondition(error.to_string())
        }
        BrokerError::BarBuilder(_)
        | BrokerError::Client(_)
        | BrokerError::Decimal(_)
        | BrokerError::Job(_)
        | BrokerError::Join(_)
        | BrokerError::NewsStreamEnded
        | BrokerError::OrderResultStreamEnded
        | BrokerError::Portfolio(_)
        | BrokerError::Store(_) => tonic::Status::internal(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hathaway::ContractId;

    #[test]
    fn map_contract_not_subscribed_to_not_found() {
        let status = broker_error_to_status(BrokerError::ContractNotSubscribed(ContractId::new(1)));

        assert_eq!(status.code(), tonic::Code::NotFound);
    }

    #[test]
    fn map_store_error_to_internal() {
        let status = broker_error_to_status(BrokerError::Store("connection lost".into()));

        assert_eq!(status.code(), tonic::Code::Internal);
    }
}
