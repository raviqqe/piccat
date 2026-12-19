//! The health checker.

use clap::Parser;
use piccat_core::health_check;
use std::io;

#[derive(clap::Parser)]
#[command(about, version)]
struct Arguments {
    /// A health check port.
    #[arg(long, env, default_value_t = health_check::DEFAULT_PORT)]
    health_check_port: u16,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    health_check::probe(Arguments::parse().health_check_port).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{CommandFactory, FromArgMatches, error::ErrorKind};
    use core::iter::once;

    // Ignore environment variables so that ambient ones do not affect the tests.
    fn parse_arguments(options: impl IntoIterator<Item = String>) -> Result<Arguments, ErrorKind> {
        Arguments::command()
            .mut_args(|argument| argument.env(None))
            .try_get_matches_from(once("piccat-health".to_owned()).chain(options))
            .and_then(|matches| Arguments::from_arg_matches(&matches))
            .map_err(|error| error.kind())
    }

    #[test]
    fn verify_arguments() {
        Arguments::command().debug_assert();
    }

    #[test]
    fn use_default_port() {
        assert_eq!(
            parse_arguments([]).unwrap().health_check_port,
            health_check::DEFAULT_PORT
        );
    }

    #[test]
    fn parse_port() {
        assert_eq!(
            parse_arguments(["--health-check-port=42".to_owned()])
                .unwrap()
                .health_check_port,
            42
        );
    }

    #[test]
    fn reject_out_of_range_port() {
        assert_eq!(
            parse_arguments(["--health-check-port=65536".to_owned()]).err(),
            Some(ErrorKind::ValueValidation)
        );
    }
}
