#![doc = include_str!("../README.md")]
#![cfg_attr(all(doc, not(doctest)), feature(doc_cfg))]

extern crate alloc;

mod algorithm;
mod error;
mod scheme_algorithm;
mod static_algorithm;
#[cfg(test)]
mod test;
mod trader;

pub use self::{
    algorithm::{Algorithm, AlgorithmError, AlgorithmInput, AlgorithmOutput, TargetPosition},
    error::Error,
    scheme_algorithm::SchemeAlgorithm,
    static_algorithm::{static_algorithm, static_algorithm_names},
    trader::{Trader, TraderConfig},
};
