//! Utilities.

use super::{
    BrokerService,
    authentication::{AuthenticationService, Authenticator},
    proto::broker_service_server::BrokerServiceServer,
};

/// Creates a server.
pub fn create_server(
    service: BrokerService,
    authenticator: Authenticator,
) -> AuthenticationService<BrokerServiceServer<BrokerService>> {
    AuthenticationService::new(BrokerServiceServer::new(service), authenticator.into())
}
