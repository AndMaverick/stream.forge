# Deployment

What is verified: a three broker cluster of separate processes on one host
(`test/e2e`, `bench/sfbench`), and a single broker. What is not: the Docker image
build, the compose file's startup, and any multi-host deployment (see
LIMITATIONS.md). The files below are provided and were checked only as far as
stated.

## Sizing rules that follow from the design

- A cluster of N brokers tolerates the loss of a minority: 3 brokers tolerate 1,
  5 tolerate 2. One or two brokers give no fault tolerance (two cannot form a
  majority without both). Topics need `replication factor <= brokers`.
- The broker list is fixed when the cluster is created (ADR 0010).
- Every broker needs a data disk with honest fsync, ideally not shared with other
  heavy writers. Disk and CPU sizing numbers are unmeasured beyond docs/BENCHMARKS.md.
- Keep the broker clocks roughly in step (retention and group session timeouts use
  wall clock) but correctness of replication does not depend on clock agreement.

## From source

```
go build -o /usr/local/bin/streamforged ./cmd/streamforged
go build -o /usr/local/bin/sfctl        ./cmd/sfctl
```

Go 1.24 or newer, no network access needed (no dependencies). Add
`-ldflags "-X main.Version=1.2.3"` to stamp a version.

## Three brokers with systemd

1. Create a user and directories:
   `useradd -r streamforge; mkdir -p /var/lib/streamforge /etc/streamforge; chown streamforge: /var/lib/streamforge`.
2. Write `/etc/streamforge/auth.json` (see docs/API.md, template in
   `deploy/auth.example.json`), identical on every broker, `chmod 0600`, owned by
   `streamforge`. Use a random cluster key and strong secrets.
3. Create `/etc/streamforge/broker-N.env` for each broker N (1, 2, 3):

   ```
   SF_ID=1
   SF_LISTEN=0.0.0.0:9092
   SF_PEERS=1=kafka1.internal:9092,2=kafka2.internal:9092,3=kafka3.internal:9092
   SF_HTTP=10.0.0.11:9093
   SF_AUTH_FILE=/etc/streamforge/auth.json
   SF_TLS_CERT=/etc/streamforge/tls/server.pem
   SF_TLS_KEY=/etc/streamforge/tls/server.key
   SF_TLS_CA=/etc/streamforge/tls/ca.pem
   ```

   Certificates must name the hosts used in `SF_PEERS` (brokers verify each other).
4. Install `deploy/streamforged.service` as `streamforged@.service` and run
   `systemctl enable --now streamforged@1` (and 2, 3 on their hosts).
5. Wait for `curl http://HOST:9093/readyz` to return `ready` on each, then create
   topics: `sfctl -brokers kafka1.internal:9092 -user admin -secret-file ... -tls-ca ... topics create orders -partitions 6 -rf 3`.

The unit sends SIGTERM on stop, which hands over leadership and syncs state;
`TimeoutStopSec=30` allows for it.

## Docker and compose

`Dockerfile` builds two static binaries into a distroless, non-root image;
configuration is by `SF_*` environment variables; data is the `/data` volume.
`docker-compose.yml` starts three brokers and an `sfctl` tool container on one
host, for trying the product out:

```
mkdir -p secrets && cp deploy/auth.example.json secrets/auth.json   # edit the secrets
printf '%s' 'the admin secret from auth.json' > secrets/admin.secret
docker compose up --build -d
docker compose run --rm sfctl topics create orders -partitions 3 -rf 3
```

Status of verification: `docker compose config` accepts the compose file, and the
binaries the Dockerfile builds start and serve (see the quick start in README.md).
The image itself was NOT built and the containers were NOT started on the build
machine (no container daemon was available). The CI workflow contains a job that
builds the image and checks that it refuses to start without authentication and
serves `/readyz`; it has not been run.

## Network and security checklist

- Open the client port (default 9092) between clients and brokers and among brokers.
- Bind `SF_HTTP` to a private interface; it is not authenticated.
- Turn on TLS for any network you do not fully control (SECURITY.md).
- Do not use `-insecure-anonymous` outside a laptop.

## Upgrades

There is one release line and no compatibility promise between builds. Upgrade a
cluster by a rolling restart: stop one broker with SIGTERM, replace the binary,
start it, wait for `/readyz` and for `sfctl status` on it to show its partitions
caught up (commit equals applied, log end equal to the leader's), then the next.
Rolling restarts of this kind were exercised with SIGKILL in
`TestRollingSIGKILL`; upgrades between different builds were not tested, because
no second build exists.
