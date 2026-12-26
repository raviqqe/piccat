//! A build script.

use core::error::Error;
use glob::glob;
use stak_build::build_r7rs;
use std::{env, fs};
use tempfile::tempdir_in;

fn main() -> Result<(), Box<dyn Error>> {
    let directory = env::current_dir()?;
    let sources = tempdir_in(env::var("OUT_DIR")?)?;
    let procedures = fs::read_to_string("decimal.scm")?;

    println!("cargo::rerun-if-changed=decimal.scm");

    // The embedded compiler cannot read includes. Give each program the decimal procedures.
    for path in glob("src/**/*.scm")? {
        let path = path?;
        let parent = path.parent().unwrap();

        println!("cargo::rerun-if-changed={}", parent.display());

        fs::create_dir_all(sources.path().join(parent))?;
        fs::write(
            sources.path().join(&path),
            [procedures.as_str(), &fs::read_to_string(&path)?].concat(),
        )?;
    }

    env::set_current_dir(sources.path())?;
    let result = build_r7rs();
    env::set_current_dir(directory)?;

    result?;

    Ok(())
}
