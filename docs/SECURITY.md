# Security model

This describes what the code does and what was verified. It is not an
independent audit; none has been done.

## Assets and assumptions

- Assets: the records in topics, the committed offsets, the credentials in the
  auth file, availability of the cluster.
- Brokers run on hosts the operator controls. The data directory and the auth file
  are readable only by the broker's user (files are created 0600, directories 0700).
- The network between clients and brokers, and between brokers, is untrusted unless
  TLS is on. The HTTP health and metrics port is not authenticated and must be
  bound to a private interface or firewalled.

## Authentication

- A mutual challenge-response handshake (PROTOCOL.md): HMAC-SHA-256 with a per-user
  secret over both sides' nonces. The password is never sent. The client verifies
  the server's proof, so a client with a secret only continues with a server that
  knows it. Comparison is constant time (`hmac.Equal`); an unknown user costs the
  same work as a known one.
- Brokers authenticate to each other with the shared cluster key (at least 16
  characters). Anonymous peers are never admitted.
- A broker refuses to start without an auth file unless `-insecure-anonymous` is
  given, and anonymous mode is refused for a cluster of more than one broker.
  Anonymous mode logs a warning at start.
- Verified by tests: wrong secret, unknown user, missing credentials, a client
  without a secret against a server that requires one, handshake timeout, malformed
  hello frames (`internal/wire`, `internal/node`).

## Authorization

Per user, per operation (`produce`, `consume`, `group`, `admin`), per resource
(exact name, prefix pattern or `*`). Every request type is checked in
`internal/node/conn.go` before it reaches the broker core; a denied request gets
`forbidden` and is counted in `streamforge_forbidden_requests_total`. Metadata
lists only topics the user can touch. `status` needs `admin` on `*`. Verified by
`TestAuthenticationAndAccessControl` (`internal/node`), which runs a real TCP
cluster with an admin, a restricted application user and a read-only user and
checks that produce to another prefix, create topic, reassign, status, produce as
the read-only user and joining a group on another resource are each answered
`forbidden`, and by `TestAccessControl` (`internal/wire`) for the pattern rules.
Not every API is attempted as every user; the checks in `conn.go` are one switch
and were reviewed by reading, not generated.

## Transport

TLS 1.2 or newer through `crypto/tls`, enabled by `-tls-cert` and `-tls-key`;
it covers client and broker to broker connections, and `-tls-client-ca` requires
client certificates. Without TLS, record data is visible and modifiable on the
network; only the credentials are protected by the handshake. Tested with a
generated certificate (`internal/node`, `internal/tlsutil`). Certificate
rotation requires a restart.

## Resource exhaustion and malformed input

- Frames are length checked before allocation (64 MiB default; 4096 for the
  handshake). Counts inside messages are checked against the remaining bytes.
- Per broker memory accounting for unresolved produce bytes with load shedding,
  per client id rate limit, connection limit, per connection in-flight and response
  queue limits, handshake and write timeouts, slow client disconnect.
- Every decoder rejects truncated and trailing input. `wire.FuzzDecoders`,
  `record.FuzzDecode`, `seglog.FuzzOpenArbitrarySegment`, `codec.FuzzReader`,
  `raft.FuzzUnmarshalMessage` and `cluster.FuzzUnmarshalCommand` exist. Only their
  seed corpora run in a normal `go test`; longer fuzz runs are listed per run in
  docs/TESTING.md.
- Stored data is checksummed (CRC-32C) and verified on read and by a periodic scrub.
  CRC-32C detects accidental corruption; it is not a defence against a malicious
  party with write access to the data directory.

## Known weaknesses

- Secrets are stored in clear in the auth file (they are the HMAC keys) and held
  in memory. Rotation needs a restart of every broker.
- No audit log; denied requests are only counted.
- No per-connection encryption of the stream without TLS; no certificate revocation
  checking beyond what `crypto/tls` does.
- The metrics and health port has no authentication.
- No static analysis tool beyond `go vet` was run, and no dependency audit is
  needed because there are no dependencies. No penetration test was done.
- Denial of service by an authenticated user with `produce` rights is limited by the
  rate limit only if `-produce-bytes-per-sec` is set (off by default).

## Reporting

This is a private repository under review. Report problems to the repository
owner, AndMaverick LLC.
