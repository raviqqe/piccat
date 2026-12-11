use crate::external_broker_client::ExternalBrokerClientError;
use ibapi::notices::Notice;
use tracing::{info, warn};

pub fn process_notice(notice: &Notice, context: &str) -> Result<(), ExternalBrokerClientError> {
    if notice.is_error() {
        return Err(ExternalBrokerClientError::new(format!(
            "{context} error {}: {}",
            notice.code, notice.message,
        )));
    } else if notice.is_cancellation()
        || notice.is_system_message()
        || notice.is_warning()
        || notice.is_data_advisory()
    {
        warn!(
            code = notice.code,
            message = notice.message.as_str(),
            "{context} warning",
        );
    } else {
        info!(
            code = notice.code,
            message = notice.message.as_str(),
            "{context} notice",
        );
    }

    Ok(())
}
