use crate::external_broker_client::ExternalBrokerClientError;
use tokio::{
    sync::{OwnedSemaphorePermit, watch},
    task::AbortHandle,
};

pub struct MarketDataSubscription {
    permit: Option<OwnedSemaphorePermit>,
    handle: Option<AbortHandle>,
    error: Option<ExternalBrokerClientError>,
    bar_receiver: watch::Receiver<Option<ExternalBrokerClientError>>,
}

impl MarketDataSubscription {
    pub const fn new(
        permit: OwnedSemaphorePermit,
        bar_receiver: watch::Receiver<Option<ExternalBrokerClientError>>,
    ) -> Self {
        Self {
            permit: Some(permit),
            handle: None,
            error: None,
            bar_receiver,
        }
    }

    pub const fn error(&self) -> Option<&ExternalBrokerClientError> {
        self.error.as_ref()
    }

    pub fn bar_receiver(&self) -> watch::Receiver<Option<ExternalBrokerClientError>> {
        self.bar_receiver.clone()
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
