use crate::broker_client::BrokerClientError;
use chrono::{DateTime, Utc};
use tokio::task::AbortHandle;

pub struct MarketDataSubscription {
    subscribed_at: DateTime<Utc>,
    handle: Option<AbortHandle>,
    error: Option<BrokerClientError>,
}

impl MarketDataSubscription {
    pub const fn new(subscribed_at: DateTime<Utc>) -> Self {
        Self {
            subscribed_at,
            handle: None,
            error: None,
        }
    }

    pub const fn subscribed_at(&self) -> DateTime<Utc> {
        self.subscribed_at
    }

    pub const fn error(&self) -> Option<&BrokerClientError> {
        self.error.as_ref()
    }

    pub fn set_handle(&mut self, handle: AbortHandle) {
        self.handle = Some(handle);
    }

    pub fn set_error(&mut self, error: BrokerClientError) {
        self.error = Some(error);
    }

    #[cfg(test)]
    pub fn is_finished(&self) -> bool {
        self.handle.as_ref().is_some_and(AbortHandle::is_finished)
    }
}

impl Drop for MarketDataSubscription {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}
