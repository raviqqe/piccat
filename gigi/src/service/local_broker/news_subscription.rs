use crate::broker_client::BrokerClientError;

pub struct NewsSubscription {
    error: Option<BrokerClientError>,
}

impl NewsSubscription {
    pub const fn new() -> Self {
        Self { error: None }
    }

    pub const fn error(&self) -> Option<&BrokerClientError> {
        self.error.as_ref()
    }

    pub fn set_error(&mut self, error: BrokerClientError) {
        self.error = Some(error);
    }
}
