# ADR 0001: Go standard library only, one module

Status: accepted. Applies to the whole tree.

## Context

stream.forge is meant to be reviewed, reproduced and operated by people who did
not write it. A broker holds other people's data, so every dependency is code that
has to be audited and kept patched, and a transitive dependency tree makes an
SBOM and a licence review much larger than the product.

## Decision

The module `streamforge` (go 1.24) has no `require` lines. Compression is
`compress/flate` and `compress/gzip`, checksums are `hash/crc32` (Castagnoli),
authentication is `crypto/hmac` with SHA-256, TLS is `crypto/tls`, logs are
`log/slog`, metrics are text written by hand in the Prometheus exposition
format, tests use `testing`. `tools/measure.sh` fails if `go.mod` gains a
dependency.

## Consequences

- The SBOM (`sbom.cdx.json`) lists only the Go toolchain's standard library.
- Some things are less convenient than with a library: the metrics endpoint is
  hand-written and has no histograms, there is no structured configuration file
  format beyond JSON for users, flags are plain `flag`.
- Security fixes to the standard library arrive with a Go toolchain update; the
  Dockerfile pins the toolchain version.
