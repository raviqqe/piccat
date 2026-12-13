//! A bar calculator error.

use crate::bar_builder::BarBuilderError;
use piccat_core::store::StoreError;
use thiserror::Error;

/// A bar calculator error.
#[derive(Debug, Eq, Error, PartialEq)]
pub enum BarCalculatorError {
    /// A bar builder error.
    #[error(transparent)]
    Builder(#[from] BarBuilderError),
    /// A store error.
    #[error(transparent)]
    Store(#[from] StoreError),
}
