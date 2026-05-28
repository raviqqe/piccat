//! A total value calculator error.

use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use gigi::ClientError;
use mafty::PortfolioError;

/// A total value calculator error.
#[derive(Debug)]
pub enum TotalValueError {
    /// A broker client error.
    Broker(ClientError),
    /// A portfolio error.
    Portfolio(PortfolioError),
}

impl Display for TotalValueError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Broker(error) => write!(formatter, "broker: {error}"),
            Self::Portfolio(error) => write!(formatter, "portfolio: {error}"),
        }
    }
}

impl Error for TotalValueError {}

impl From<ClientError> for TotalValueError {
    fn from(error: ClientError) -> Self {
        Self::Broker(error)
    }
}

impl From<PortfolioError> for TotalValueError {
    fn from(error: PortfolioError) -> Self {
        Self::Portfolio(error)
    }
}
