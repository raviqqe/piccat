use crate::external_broker_client::ExternalBrokerClientError;
use pickat_core::MarketDepth;
use tokio::{sync::OwnedSemaphorePermit, task::AbortHandle};

pub struct MarketDepthSubscription {
    depth: MarketDepth,
    permit: Option<OwnedSemaphorePermit>,
    handle: Option<AbortHandle>,
    error: Option<ExternalBrokerClientError>,
}

impl MarketDepthSubscription {
    pub const fn new(depth: MarketDepth, permit: OwnedSemaphorePermit) -> Self {
        Self {
            depth,
            permit: Some(permit),
            handle: None,
            error: None,
        }
    }

    pub const fn depth(&self) -> &MarketDepth {
        &self.depth
    }

    pub const fn depth_mut(&mut self) -> &mut MarketDepth {
        &mut self.depth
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

impl Drop for MarketDepthSubscription {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}
