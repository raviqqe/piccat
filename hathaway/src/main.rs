//! Hathaway.

use clap::Parser;
use core::error::Error;

#[derive(clap::Parser)]
#[command(about, version)]
struct Arguments {}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let _ = Arguments::parse();

    println!("Hello, world!");

    Ok(())
}
