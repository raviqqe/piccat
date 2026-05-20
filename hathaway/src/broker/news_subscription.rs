use crate::broker_client::BrokerClientError;
use chrono::{DateTime, Utc};

pub struct NewsSubscription {
    subscribed_at: DateTime<Utc>,
    error: Option<BrokerClientError>,
}

impl NewsSubscription {
    pub const fn new(subscribed_at: DateTime<Utc>) -> Self {
        Self {
            subscribed_at,
            error: None,
        }
    }

    pub const fn subscribed_at(&self) -> DateTime<Utc> {
        self.subscribed_at
    }

    pub const fn error(&self) -> Option<&BrokerClientError> {
        self.error.as_ref()
    }

    pub fn set_error(&mut self, error: BrokerClientError) {
        self.error = Some(error);
    }
}
