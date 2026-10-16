//! An algorithm error.

use stak::engine::EngineError;
use thiserror::Error;

/// An algorithm error.
#[derive(Debug, Error)]
pub enum AlgorithmError {
    /// A bar index out of range.
    #[error("bar index out of range: {0}")]
    BarIndex(i64),
    /// A decimal error.
    #[error(transparent)]
    Decimal(#[from] rust_decimal::Error),
    /// A Scheme engine error.
    #[error("engine: {0}")]
    Engine(String),
}

impl From<EngineError> for AlgorithmError {
    fn from(error: EngineError) -> Self {
        Self::Engine(error.to_string())
    }
}

impl From<stak::vm::Error> for AlgorithmError {
    fn from(error: stak::vm::Error) -> Self {
        Self::Engine(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_bar_index() {
        assert_eq!(
            AlgorithmError::BarIndex(42).to_string(),
            "bar index out of range: 42"
        );
    }

    #[test]
    fn display_engine_error() {
        assert_eq!(
            AlgorithmError::Engine("halt 1".into()).to_string(),
            "engine: halt 1"
        );
    }
}
