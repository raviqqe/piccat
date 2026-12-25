use crate::external_broker_client::ExternalBrokerClientError;
use alloc::sync::{Arc, Weak};
use tokio::{
    sync::{OwnedSemaphorePermit, watch},
    task::AbortHandle,
};

pub struct MarketDataSubscription {
    permit: Option<OwnedSemaphorePermit>,
    handle: Option<AbortHandle>,
    sender: Arc<watch::Sender<Option<ExternalBrokerClientError>>>,
}

impl MarketDataSubscription {
    pub fn new(permit: OwnedSemaphorePermit) -> Self {
        Self {
            permit: Some(permit),
            handle: None,
            sender: watch::Sender::new(None).into(),
        }
    }

    pub fn error(&self) -> Option<ExternalBrokerClientError> {
        self.sender.borrow().clone()
    }

    pub fn sender(&self) -> Weak<watch::Sender<Option<ExternalBrokerClientError>>> {
        Arc::downgrade(&self.sender)
    }

    pub fn receiver(&self) -> watch::Receiver<Option<ExternalBrokerClientError>> {
        self.sender.subscribe()
    }

    pub fn set_handle(&mut self, handle: AbortHandle) {
        self.handle = Some(handle);
    }

    pub fn set_error(&mut self, error: ExternalBrokerClientError) {
        self.permit = None;
        self.sender.send_replace(Some(error));
    }
}

impl Drop for MarketDataSubscription {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}
