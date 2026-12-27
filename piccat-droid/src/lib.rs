#![doc = include_str!("../README.md")]
#![cfg_attr(all(doc, not(doctest)), feature(doc_cfg))]

extern crate alloc;

mod algorithm;
mod error;
mod dynamic_algorithm;
mod static_algorithm;
#[cfg(test)]
mod test;
mod trader;

pub use self::{
    algorithm::{Algorithm, AlgorithmError, AlgorithmInput, AlgorithmOutput, TargetPosition},
    error::Error,
    dynamic_algorithm::DynamicAlgorithm,
    static_algorithm::{static_algorithm, static_algorithm_names},
    trader::{Trader, TraderConfig},
};
