//! Job processors.

mod error;
mod permanent_job_processor;
mod transient_job_processor;

pub use self::{
    error::JobError, permanent_job_processor::PermanentJobProcessor,
    transient_job_processor::TransientJobProcessor,
};
