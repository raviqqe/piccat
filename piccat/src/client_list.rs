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
use piccat_core::PublicKey;
use toml::from_str;

/// A client list.
pub struct ClientList {
    clients: BTreeMap<ClientId, (Arc<Client>, PublicKey)>,
}

impl ClientList {
    /// Parses a client list.
    pub fn parse(
        source: &str,
        broker_client: &(dyn ExternalBrokerClient + Send + Sync),
    ) -> Result<Self, ClientListError> {
        let mut clients = BTreeMap::<_, (Arc<Client>, _)>::new();

        for (label, client) in from_str::<SerializedClientList>(source)?.clients {
            let key = PublicKey::from_pem(client.public_key.as_bytes())
                .map_err(|_| ClientListError::InvalidPublicKey(label.clone()))?;
            let id = ClientId::from(&key);
            let account = client
                .account
                .broker
                .parse()
                .ok()
                .and_then(|broker| broker_client.account(broker, &client.account.id))
                .ok_or_else(|| ClientListError::UnknownAccount(label.clone()))?;

            match clients.entry(id) {
                Entry::Vacant(entry) => {
                    entry.insert((Client::new(id, label, account).into(), key));
                }
                Entry::Occupied(entry) => {
                    let (client, _) = entry.get();

                    return Err(ClientListError::DuplicateClientId(
                        client.label().into(),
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
        self.clients.get(id).map(|(client, _)| client)
    }

    /// Returns a public key of a client.
    pub fn public_key(&self, id: &ClientId) -> Option<&PublicKey> {
        self.clients.get(id).map(|(_, key)| key)
    }

    /// Returns clients.
    pub fn clients(&self) -> impl Iterator<Item = &Client> {
        self.clients.values().map(|(client, _)| client.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        external_broker_client::StubExternalBrokerClient,
        test::{LIVE_ACCOUNT, OTHER_CLIENT_ID, PAPER_ACCOUNT, SAMPLE_CLIENT_ID},
    };
    use piccat_core::{
        LocalSigner, Signer,
        test::{ECDSA_P256_KEY, ED25519_KEY, encode_public_key},
    };

    fn parse(source: &str) -> Result<ClientList, ClientListError> {
        ClientList::parse(
            source,
            &StubExternalBrokerClient::new(Default::default(), Default::default(), vec![])
                .with_paper_account(PAPER_ACCOUNT),
        )
    }

    fn client(label: &str, key: &[u8], broker: &str, account: &str) -> String {
        format!(
            r#"
            [clients.{label}]
            public_key = """{}"""
            account = {{ broker = "{broker}", id = "{account}" }}
            "#,
            encode_public_key(key),
        )
    }

    #[test]
    fn parse_clients() {
        let list = parse(
            &[
                client("foo", &ECDSA_P256_KEY, "stub", "1"),
                client("bar", &ED25519_KEY, "stub", "2"),
            ]
            .concat(),
        )
        .unwrap();

        assert_eq!(list.clients().count(), 2);

        for (label, key, account) in [
            ("foo", &ECDSA_P256_KEY, LIVE_ACCOUNT),
            ("bar", &ED25519_KEY, PAPER_ACCOUNT),
        ] {
            let signer = LocalSigner::from_pem(key).unwrap();
            let id = signer.public_key().into();

            assert_eq!(
                **list.client(&id).unwrap(),
                Client::new(id, label.into(), account),
            );
            assert_eq!(list.public_key(&id), Some(signer.public_key()));
        }
    }

    #[test]
    fn share_account() {
        let list = parse(
            &[
                client("foo", &ECDSA_P256_KEY, "stub", "1"),
                client("bar", &ED25519_KEY, "stub", "1"),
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
        let list = parse(&client("foo", &ED25519_KEY, "stub", "1")).unwrap();
        let id = OTHER_CLIENT_ID.parse().unwrap();

        assert_eq!(list.client(&id), None);
        assert_eq!(list.public_key(&id), None);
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
                    client("foo", &ED25519_KEY, "stub", "1"),
                    client("bar", &ED25519_KEY, "stub", "2"),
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
                    client("foo", &ECDSA_P256_KEY, "stub", "1"),
                    client("foo", &ED25519_KEY, "stub", "1"),
                ]
                .concat(),
            ),
            Err(ClientListError::Parse(error)) if error.message().contains("duplicate"),
        ));
    }

    #[test]
    fn reject_invalid_public_key() {
        for key in [
            "",
            "foo",
            SAMPLE_CLIENT_ID,
            str::from_utf8(&ED25519_KEY).unwrap(),
            &encode_public_key(&ED25519_KEY).repeat(2),
        ] {
            assert_eq!(
                parse(&format!(
                    r#"
                    [clients.foo]
                    public_key = """{key}"""
                    account = {{ broker = "stub", id = "1" }}
                    "#
                ))
                .err(),
                Some(ClientListError::InvalidPublicKey("foo".into())),
            );
        }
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
                parse(&client("foo", &ED25519_KEY, broker, account)).err(),
                Some(ClientListError::UnknownAccount("foo".into())),
            );
        }
    }

    #[test]
    fn reject_unknown_field() {
        for source in [
            format!("foo = 1\n{}", client("foo", &ED25519_KEY, "stub", "1")),
            format!("{}\nfoo = 1", client("foo", &ED25519_KEY, "stub", "1")),
            format!(
                r#"
                [clients.foo]
                public_key = """{}"""
                account = {{ broker = "stub", id = "1", foo = 1 }}
                "#,
                encode_public_key(&ED25519_KEY),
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
        for source in [
            "[clients.bar]\npublic_key = 1",
            "[clients.bar]\npublic_key =",
        ] {
            let error = parse(&[&client("foo", &ED25519_KEY, "stub", "U1234567"), source].concat())
                .err()
                .unwrap();

            assert!(matches!(error, ClientListError::Parse(_)));

            for message in [error.to_string(), format!("{error:?}")] {
                assert!(!message.contains("PUBLIC KEY"));
                assert!(!message.contains("U1234567"));
            }
        }
    }
}
