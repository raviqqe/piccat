//! Gigi.

extern crate alloc;

mod conversion;
mod error;
mod proto;
mod service;

pub use self::{
    error::{ConversionError, broker_error_to_status},
    proto::broker_server::BrokerServer,
    service::{BrokerService, OrderResultStream},
};
