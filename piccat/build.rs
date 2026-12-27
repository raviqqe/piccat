//! A build script.

use core::error::Error;
use glob::glob;
use std::{env, path::PathBuf};

fn main() -> Result<(), Box<dyn Error>> {
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .file_descriptor_set_path(PathBuf::from(env::var("OUT_DIR")?).join("descriptor_set.bin"))
        .compile_protos(
            &glob("proto/piccat/v1/*.proto")?.collect::<Result<Vec<_>, _>>()?,
            &["proto".into()],
        )?;

    Ok(())
}
