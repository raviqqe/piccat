//! Client authentication.

mod authenticator;
mod error;
mod service;

pub use self::{
    authenticator::Authenticator,
    service::{AuthenticationService, authenticated_client},
};
