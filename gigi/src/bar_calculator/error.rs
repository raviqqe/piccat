//! A bar calculator error.

use crate::bar_builder::BarBuilderError;
use core::{
    error::Error,
    fmt::{self, Display, Formatter},
};
use mafty::store::StoreError;

/// A bar calculator error.
#[derive(Debug, Eq, PartialEq)]
pub enum BarCalculatorError {
    /// A bar builder error.
    Builder(BarBuilderError),
    /// A store error.
    Store(StoreError),
}

impl Display for BarCalculatorError {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        match self {
            Self::Builder(error) => write!(formatter, "{error}"),
            Self::Store(error) => write!(formatter, "{error}"),
        }
    }
}

impl Error for BarCalculatorError {}

impl From<BarBuilderError> for BarCalculatorError {
    fn from(error: BarBuilderError) -> Self {
        Self::Builder(error)
    }
}

impl From<StoreError> for BarCalculatorError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}
