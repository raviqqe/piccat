//! A build script.

use core::error::Error;
use glob::glob;

fn main() -> Result<(), Box<dyn Error>> {
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .compile_protos(
            &glob("proto/pickat/v1/*.proto")?.collect::<Result<Vec<_>, _>>()?,
            &["proto".into()],
        )?;

    Ok(())
}
