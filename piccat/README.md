# Piccat

The broker.

## Client authentication

Piccat accepts calls only from registered clients. Each client signs short-lived tokens with its own private key, and Piccat verifies them with the public key registered for the client. Do not share a key between processes.

Tokens are JSON Web Tokens (JWT) signed with the `EdDSA` algorithm for Ed25519 keys or the `ES256` algorithm for ECDSA P-256 keys. Each token has the `piccat-client+jwt` type, the client ID of its client in the `kid` header parameter, and the `iat` and `exp` claims at most 5 minutes apart. A client ID is the `ni` URI of RFC 6920 with the SHA-256 digest of a public key in the DER encoding of its subject public key info, such as `ni:///sha-256;<digest>`. Piccat rejects tokens with the `aud` claim. The `iat` and `exp` claims are whole seconds. Piccat rejects tokens longer than 1,024 characters. Clients send tokens as `Bearer <token>` in the `authorization` metadata.

Tokens in plain text can be copied and reused until they expire. Use TLS unless clients and Piccat run on the same trusted network.

Clients log a warning when they send tokens in plain text to another host, and an error when they fail to refresh tokens. Both logs come from the `piccat` crate, so include it in `RUST_LOG`, such as `piccat=warn,piccat_agent=info`. Only errors are logged when `RUST_LOG` is unset.

### Creating a key

Piccat supports Ed25519 and ECDSA P-256 keys. Create one of them with OpenSSL. LibreSSL 3.3, the `openssl` command of macOS, does not support Ed25519 keys: its `genpkey` and `pkey` commands fail with them, and the command that prints a client ID prints a wrong ID.

```sh
openssl genpkey -algorithm ed25519 -out key.pem
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 \
  -pkeyopt ec_param_enc:named_curve -out key.pem
```

Clients built with the `aws` feature can also use keys in AWS KMS with the key specs of `ECC_NIST_EDWARDS25519` and `ECC_NIST_P256` and the key usage of `SIGN_VERIFY`. They need permissions for the `kms:GetPublicKey` and `kms:Sign` actions.

### Registering a client

Print the public key of a client.

```sh
openssl pkey -in key.pem -pubout
```

For a key in AWS KMS, use the following command instead.

```sh
aws kms get-public-key --key-id <key ID> --query PublicKey --output text |
  openssl base64 -d -A | openssl pkey -pubin -inform DER
```

Then, add the client with the public key to the client list, which is a secret in the TOML format. Piccat reads it at startup from the `CLIENT_LIST` environment variable or, with the `aws` feature, from the AWS Secrets Manager secret named by the `CLIENT_LIST_SECRET_NAME` environment variable.

```toml
[clients.my_agent]
public_key = """
-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEAGb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE=
-----END PUBLIC KEY-----
"""
account = { broker = "interactive_brokers", id = "U1234567" }
```

Labels of clients, such as `my_agent`, appear only in logs. Several clients can use the same account.

Finally, restart Piccat, and start the client with its key.

Use a different key for each deployment of Piccat. Otherwise, one deployment accepts tokens for another if the same client is registered in both.

### Printing a client ID

Clients in this repository derive their client IDs from their keys. Print the client ID of a key to write another client or to find a client in logs of Piccat.

```sh
printf 'ni:///sha-256;%s\n' "$(openssl pkey -in key.pem -pubout -outform DER |
  openssl dgst -sha256 -binary | openssl base64 -A | tr +/ -_ | tr -d =)"
```

For a key in AWS KMS, use `aws kms get-public-key --key-id <key ID> --query PublicKey --output text | openssl base64 -d -A` in place of the `openssl pkey` command.

### Development with Docker Compose

Create a key at `piccat-agent.pem` in the root directory of the repository, and set the client list in `.env`.

```sh
CLIENT_LIST='
[clients.agent]
public_key = """
-----BEGIN PUBLIC KEY-----
<public key>
-----END PUBLIC KEY-----
"""
account = { broker = "interactive_brokers", id = "<account number>" }
'
```
