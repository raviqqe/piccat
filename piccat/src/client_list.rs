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
                .map_err(|error| ClientListError::InvalidPublicKey(label.clone(), error))?;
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

                    return Err(ClientListError::DuplicatePublicKey(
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

    /// Returns a client and its public key.
    pub fn client(&self, id: &ClientId) -> Option<&(Arc<Client>, PublicKey)> {
        self.clients.get(id)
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
        LocalSigner, PublicKeyError, Signer,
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

    fn parse_client(public_key: &str) -> Result<ClientList, ClientListError> {
        parse(&format!(
            r#"
            [clients.foo]
            public_key = """{public_key}"""
            account = {{ broker = "stub", id = "1" }}
            "#
        ))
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
            let (client, key) = list.client(&id).unwrap();

            assert_eq!(**client, Client::new(id, label.into(), account));
            assert_eq!(key, signer.public_key());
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
        assert_eq!(
            parse(&client("foo", &ED25519_KEY, "stub", "1"))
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
    fn reject_duplicate_public_key() {
        assert_eq!(
            parse(
                &[
                    client("foo", &ED25519_KEY, "stub", "1"),
                    client("bar", &ED25519_KEY, "stub", "2"),
                ]
                .concat(),
            )
            .err(),
            Some(ClientListError::DuplicatePublicKey(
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
    fn reject_unsupported_public_key() {
        for key in [
            "",
            "foo",
            SAMPLE_CLIENT_ID,
            str::from_utf8(&ED25519_KEY).unwrap(),
            &encode_public_key(&ED25519_KEY).repeat(2),
        ] {
            assert_eq!(
                parse_client(key).err(),
                Some(ClientListError::InvalidPublicKey(
                    "foo".into(),
                    PublicKeyError::UnsupportedKey,
                )),
            );
        }
    }

    #[test]
    fn reject_malformed_public_key() {
        for key in [
            "-----BEGIN PUBLIC KEY-----\n",
            "-----BEGIN PUBLIC KEY-----\n<public key>\n-----END PUBLIC KEY-----\n",
        ] {
            assert!(matches!(
                parse_client(key),
                Err(ClientListError::InvalidPublicKey(label, PublicKeyError::Pem(_)))
                    if label == "foo",
            ));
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
