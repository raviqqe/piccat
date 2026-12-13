use crate::external_broker_client::ExternalBrokerClientError;
use tokio::{sync::OwnedSemaphorePermit, task::AbortHandle};

pub struct MarketDataSubscription {
    permit: Option<OwnedSemaphorePermit>,
    handle: Option<AbortHandle>,
    error: Option<ExternalBrokerClientError>,
}

impl MarketDataSubscription {
    pub const fn new(permit: OwnedSemaphorePermit) -> Self {
        Self {
            permit: Some(permit),
            handle: None,
            error: None,
        }
    }

    pub const fn error(&self) -> Option<&ExternalBrokerClientError> {
        self.error.as_ref()
    }

    pub fn set_handle(&mut self, handle: AbortHandle) {
        self.handle = Some(handle);
    }

    pub fn set_error(&mut self, error: ExternalBrokerClientError) {
        self.permit = None;
        self.error = Some(error);
    }
}

impl Drop for MarketDataSubscription {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}
