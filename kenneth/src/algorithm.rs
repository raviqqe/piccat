//! An algorithm.

mod error;
mod input;
mod output;

pub use self::{
    error::AlgorithmError,
    input::AlgorithmInput,
    output::{AlgorithmOutput, TargetPosition},
};

/// A trading algorithm.
///
/// An algorithm decides a target position of a security from its recent bars and the current
/// portfolio. It does not perform any side effects by itself so that it can run against
/// arbitrary inputs, such as historical bars in backtests.
pub trait Algorithm {
    /// Returns a name.
    fn name(&self) -> &str;

    /// Runs an algorithm.
    fn run(&self, input: &AlgorithmInput) -> Result<AlgorithmOutput, AlgorithmError>;
}
