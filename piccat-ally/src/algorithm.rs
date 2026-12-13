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
/// portfolio.
pub trait Algorithm {
    /// Returns a name.
    fn name(&self) -> &str;

    /// Runs an algorithm.
    fn run(&self, input: &AlgorithmInput) -> Result<AlgorithmOutput, AlgorithmError>;
}
