use crate::broker_client::BrokerClientError;
use ibapi::messages::Notice;
use tracing::{info, warn};

const DELAYED_DATA_NOTICE_CODES: [i32; 2] = [10089, 10167];

pub fn process_notice(notice: &Notice, context: &str) -> Result<(), BrokerClientError> {
    if notice.is_error() {
        return Err(BrokerClientError::new(format!(
            "{context} error {}: {}",
            notice.code, notice.message,
        )));
    } else if notice.is_cancellation()
        || notice.is_system_message()
        || notice.is_warning()
        || DELAYED_DATA_NOTICE_CODES.contains(&notice.code)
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
