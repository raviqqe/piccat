//! A build script.

use core::error::Error;

fn main() -> Result<(), Box<dyn Error>> {
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .compile_protos(
            &glob::glob("proto/*.proto")?.collect::<Result<Vec<_>, _>>()?,
            &["proto".into()],
        )?;

    Ok(())
}
