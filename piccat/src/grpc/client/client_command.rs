//! A client command.

use super::SignerArguments;
use crate::ClientError;
use clap::{ArgMatches, Args, Command, CommandFactory, FromArgMatches, Parser, error::Result};

const CLIENT_ID_SUBCOMMAND: &str = "client-id";

/// A command of a client process.
pub enum ClientCommand<T> {
    /// Prints a client ID.
    ClientId(SignerArguments),
    /// Runs a client.
    Run(T),
}

impl<T> ClientCommand<T> {
    /// Prints a client ID if it is requested, or returns arguments of a client to run.
    pub async fn execute(self) -> Result<Option<T>, ClientError> {
        Ok(match self {
            Self::ClientId(arguments) => {
                println!("{}", arguments.client_id().await?);

                None
            }
            Self::Run(arguments) => Some(arguments),
        })
    }
}

impl<T: Parser> Parser for ClientCommand<T> {}

impl<T: CommandFactory> CommandFactory for ClientCommand<T> {
    fn command() -> Command {
        add_subcommand(T::command())
    }

    fn command_for_update() -> Command {
        add_subcommand(T::command_for_update())
    }
}

impl<T: FromArgMatches> FromArgMatches for ClientCommand<T> {
    fn from_arg_matches(matches: &ArgMatches) -> Result<Self> {
        Ok(
            if let Some(matches) = matches.subcommand_matches(CLIENT_ID_SUBCOMMAND) {
                Self::ClientId(SignerArguments::from_arg_matches(matches)?)
            } else {
                Self::Run(T::from_arg_matches(matches)?)
            },
        )
    }

    fn update_from_arg_matches(&mut self, matches: &ArgMatches) -> Result<()> {
        *self = Self::from_arg_matches(matches)?;

        Ok(())
    }
}

fn add_subcommand(command: Command) -> Command {
    command
        .subcommand_negates_reqs(true)
        .subcommand(SignerArguments::augment_args(
            Command::new(CLIENT_ID_SUBCOMMAND).about("Prints a client ID"),
        ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::error::ErrorKind;

    #[derive(clap::Parser)]
    struct Arguments {
        #[arg(long)]
        foo: String,
    }

    // Ignore environment variables so that ambient ones do not affect the tests.
    fn parse(arguments: &[&str]) -> Result<ClientCommand<Arguments>, ErrorKind> {
        ClientCommand::<Arguments>::command()
            .mut_subcommand(CLIENT_ID_SUBCOMMAND, |command| {
                command.mut_args(|argument| argument.env(None))
            })
            .try_get_matches_from(["piccat"].iter().chain(arguments))
            .and_then(|matches| ClientCommand::from_arg_matches(&matches))
            .map_err(|error| error.kind())
    }

    #[test]
    fn verify_command() {
        ClientCommand::<Arguments>::command().debug_assert();
    }

    #[test]
    fn run_client() {
        assert!(matches!(
            parse(&["--foo=bar"]),
            Ok(ClientCommand::Run(Arguments { foo })) if foo == "bar",
        ));
    }

    #[test]
    fn print_client_id_without_other_arguments() {
        assert!(matches!(
            parse(&["client-id", "--piccat-key-path=foo.pem"]),
            Ok(ClientCommand::ClientId(_)),
        ));
    }

    #[test]
    fn require_arguments_of_client() {
        assert_eq!(parse(&[]).err(), Some(ErrorKind::MissingRequiredArgument));
    }

    #[test]
    fn require_key_for_client_id() {
        assert_eq!(
            parse(&["client-id"]).err(),
            Some(ErrorKind::MissingRequiredArgument)
        );
    }

    mod execution {
        use super::*;
        use piccat_core::{SignerError, test::ED25519_KEY};
        use tempfile::NamedTempFile;
        use tokio::fs::write;

        #[tokio::test]
        async fn return_arguments_of_client() {
            assert_eq!(
                parse(&["--foo=bar"])
                    .unwrap()
                    .execute()
                    .await
                    .unwrap()
                    .unwrap()
                    .foo,
                "bar",
            );
        }

        #[tokio::test]
        async fn return_nothing_for_client_id() {
            let file = NamedTempFile::new().unwrap();

            write(file.path(), &*ED25519_KEY).await.unwrap();

            assert!(
                parse(&[
                    "client-id",
                    &format!("--piccat-key-path={}", file.path().display()),
                ])
                .unwrap()
                .execute()
                .await
                .unwrap()
                .is_none()
            );
        }

        #[tokio::test]
        async fn fail_on_missing_key_file() {
            assert!(matches!(
                parse(&["client-id", "--piccat-key-path=missing.pem"])
                    .unwrap()
                    .execute()
                    .await,
                Err(ClientError::Signer(SignerError::Read(_))),
            ));
        }
    }
}
