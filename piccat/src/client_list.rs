//! A client list.

mod client;
mod error;
mod serialized;

use self::serialized::SerializedClientList;
pub use self::{client::Client, error::ClientListError};
use crate::{ClientId, external_broker_client::ExternalBrokerClient};
use alloc::{
    collections::{BTreeMap, btree_map::Entry},
    sync::Arc,
};
use toml::from_str;

/// A client list.
pub struct ClientList {
    clients: BTreeMap<ClientId, Arc<Client>>,
}

impl ClientList {
    /// Parses a client list.
    pub fn parse(
        source: &str,
        broker_client: &(dyn ExternalBrokerClient + Send + Sync),
    ) -> Result<Self, ClientListError> {
        let mut clients = BTreeMap::<_, Arc<Client>>::new();

        for (label, client) in from_str::<SerializedClientList>(source)?.clients {
            let id = client
                .id
                .parse()
                .map_err(|_| ClientListError::InvalidClientId(label.clone()))?;
            let account = client
                .account
                .broker
                .parse()
                .ok()
                .and_then(|broker| broker_client.account(broker, &client.account.id))
                .ok_or_else(|| ClientListError::UnknownAccount(label.clone()))?;

            match clients.entry(id) {
                Entry::Vacant(entry) => {
                    entry.insert(Client::new(id, label, account).into());
                }
                Entry::Occupied(entry) => {
                    return Err(ClientListError::DuplicateClientId(
                        entry.get().label().into(),
                        label,
                    ));
                }
            }
        }

        if clients.is_empty() {
            return Err(ClientListError::Empty);
        }

        Ok(Self { clients })
    }

    /// Returns a client.
    pub fn client(&self, id: &ClientId) -> Option<&Arc<Client>> {
        self.clients.get(id)
    }

    /// Returns clients.
    pub fn clients(&self) -> impl Iterator<Item = &Client> {
        self.clients.values().map(AsRef::as_ref)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        external_broker_client::StubExternalBrokerClient,
        test::{LIVE_ACCOUNT, OTHER_CLIENT_ID, PAPER_ACCOUNT, SAMPLE_CLIENT_ID},
    };

    fn parse(source: &str) -> Result<ClientList, ClientListError> {
        ClientList::parse(
            source,
            &StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .with_paper_account(PAPER_ACCOUNT),
        )
    }

    fn client(label: &str, id: &str, broker: &str, account: &str) -> String {
        format!(
            r#"
            [clients.{label}]
            id = "{id}"
            account = {{ broker = "{broker}", id = "{account}" }}
            "#
        )
    }

    #[test]
    fn parse_clients() {
        let list = parse(
            &[
                client("foo", SAMPLE_CLIENT_ID, "stub", "1"),
                client("bar", OTHER_CLIENT_ID, "stub", "2"),
            ]
            .concat(),
        )
        .unwrap();

        assert_eq!(list.clients().count(), 2);

        for (label, id, account) in [
            ("foo", SAMPLE_CLIENT_ID, LIVE_ACCOUNT),
            ("bar", OTHER_CLIENT_ID, PAPER_ACCOUNT),
        ] {
            let id = id.parse().unwrap();

            assert_eq!(
                **list.client(&id).unwrap(),
                Client::new(id, label.into(), account),
            );
        }
    }

    #[test]
    fn share_account() {
        let list = parse(
            &[
                client("foo", SAMPLE_CLIENT_ID, "stub", "1"),
                client("bar", OTHER_CLIENT_ID, "stub", "1"),
            ]
            .concat(),
        )
        .unwrap();

        assert!(
            list.clients()
                .all(|client| client.account() == LIVE_ACCOUNT)
        );
    }

    #[test]
    fn return_none_for_unknown_client() {
        assert_eq!(
            parse(&client("foo", SAMPLE_CLIENT_ID, "stub", "1"))
                .unwrap()
                .client(&OTHER_CLIENT_ID.parse().unwrap()),
            None,
        );
    }

    #[test]
    fn reject_empty_list() {
        assert_eq!(parse("[clients]").err(), Some(ClientListError::Empty));
    }

    #[test]
    fn reject_missing_clients() {
        assert!(matches!(
            parse(""),
            Err(ClientListError::Parse(error)) if error.message().contains("missing"),
        ));
    }

    #[test]
    fn reject_duplicate_client_id() {
        assert_eq!(
            parse(
                &[
                    client("foo", SAMPLE_CLIENT_ID, "stub", "1"),
                    client("bar", SAMPLE_CLIENT_ID, "stub", "2"),
                ]
                .concat(),
            )
            .err(),
            Some(ClientListError::DuplicateClientId(
                "bar".into(),
                "foo".into()
            )),
        );
    }

    #[test]
    fn reject_duplicate_label() {
        assert!(matches!(
            parse(
                &[
                    client("foo", SAMPLE_CLIENT_ID, "stub", "1"),
                    client("foo", OTHER_CLIENT_ID, "stub", "1"),
                ]
                .concat(),
            ),
            Err(ClientListError::Parse(error)) if error.message().contains("duplicate"),
        ));
    }

    #[test]
    fn reject_invalid_client_id() {
        assert_eq!(
            parse(&client("foo", "bar", "stub", "1")).err(),
            Some(ClientListError::InvalidClientId("foo".into())),
        );
    }

    #[test]
    fn reject_unknown_account() {
        for (broker, account) in [
            ("stub", "3"),
            ("stub", ""),
            ("interactive_brokers", "1"),
            ("foo", "1"),
        ] {
            assert_eq!(
                parse(&client("foo", SAMPLE_CLIENT_ID, broker, account)).err(),
                Some(ClientListError::UnknownAccount("foo".into())),
            );
        }
    }

    #[test]
    fn reject_unknown_field() {
        for source in [
            format!("foo = 1\n{}", client("foo", SAMPLE_CLIENT_ID, "stub", "1")),
            format!("{}\nfoo = 1", client("foo", SAMPLE_CLIENT_ID, "stub", "1")),
            format!(
                r#"
                [clients.foo]
                id = "{SAMPLE_CLIENT_ID}"
                account = {{ broker = "stub", id = "1", foo = 1 }}
                "#
            ),
        ] {
            assert!(matches!(
                parse(&source),
                Err(ClientListError::Parse(error)) if error.message().contains("unknown"),
            ));
        }
    }

    #[test]
    fn hide_other_clients_from_parse_error() {
        for source in ["[clients.bar]\nid = 1", "[clients.bar]\nid ="] {
            let error =
                parse(&[&client("foo", SAMPLE_CLIENT_ID, "stub", "U1234567"), source].concat())
                    .err()
                    .unwrap();

            assert!(matches!(error, ClientListError::Parse(_)));

            for message in [error.to_string(), format!("{error:?}")] {
                assert!(!message.contains(SAMPLE_CLIENT_ID));
                assert!(!message.contains("U1234567"));
            }
        }
    }
}
