use crate::broker_client::BrokerClientError;
use tokio::task::AbortHandle;

pub struct NewsSubscription {
    handle: Option<AbortHandle>,
    error: Option<BrokerClientError>,
}

impl NewsSubscription {
    pub const fn new() -> Self {
        Self {
            handle: None,
            error: None,
        }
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
}

impl Drop for NewsSubscription {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}
