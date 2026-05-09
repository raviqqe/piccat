use crate::{MarketDepth, broker_client::BrokerClientError};
use tokio::task::AbortHandle;

pub struct MarketDepthSubscription {
    depth: MarketDepth,
    handle: Option<AbortHandle>,
    error: Option<BrokerClientError>,
}

impl MarketDepthSubscription {
    pub const fn new(depth: MarketDepth) -> Self {
        Self {
            depth,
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

impl Drop for MarketDepthSubscription {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}
