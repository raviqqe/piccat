//! Gigi.

extern crate alloc;

mod client;
mod conversion;
mod proto;
mod service;
#[cfg(test)]
mod test;

pub use self::{
    client::{BrokerClient, ClientError},
    proto::broker_server::BrokerServer,
    service::BrokerService,
};
