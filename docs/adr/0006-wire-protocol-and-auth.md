# ADR 0006: Length-prefixed binary protocol, HMAC challenge-response, prefix ACLs

Status: accepted. Layouts are in docs/PROTOCOL.md.

## Decision

- Every message is a frame: 4-byte big-endian length, then the payload. The
  reader checks the length against a limit before allocating.
- A connection begins with a handshake in which the server sends a nonce and the
  client answers with an HMAC-SHA-256 over its identity and both nonces; the server
  returns a proof, so the client also authenticates the server. Secrets are never
  sent. Broker to broker connections use a cluster key.
- Authorization is per user: operations `produce`, `consume`, `group`, `admin`
  on resources named by exact name or prefix pattern (`app.*`). `admin: true`
  grants everything.
- TLS is optional and orthogonal: it protects confidentiality and integrity of the
  stream, the handshake authenticates the peers.
- A broker refuses to start without an auth file unless `-insecure-anonymous` is
  given, and refuses a multi-broker cluster without a cluster key.

## Consequences

- Without TLS the stream is readable and modifiable on the wire; only the secrets
  are protected. SECURITY.md states this.
- Secrets are stored in the auth file in clear (they are the HMAC keys). The file
  must be mode 0600 and managed like any credential.
- There is no credential rotation without restarting brokers.
