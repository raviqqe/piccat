use crate::external_broker_client::ExternalBrokerClientError;
use tokio::task::AbortHandle;

pub struct NewsSubscription {
    handle: Option<AbortHandle>,
    error: Option<ExternalBrokerClientError>,
}

impl NewsSubscription {
    pub const fn new() -> Self {
        Self {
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
