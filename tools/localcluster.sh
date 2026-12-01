#!/usr/bin/env bash
# Starts a three broker stream.forge cluster on this machine (ports 19092 to
# 19094, health on 19192 to 19194) with authentication, in $DIR (default
# /tmp/streamforge-local). For trying the product out, not for production.
#
#   tools/localcluster.sh start      build, create credentials, start the brokers
#   tools/localcluster.sh stop       stop them gracefully (SIGTERM)
#   tools/localcluster.sh kill ID    SIGKILL one broker, to watch failover
#   tools/localcluster.sh up ID      start a stopped or killed broker again
#   tools/localcluster.sh clean      stop everything and delete $DIR
#
# After start, use:  export SF_BROKERS=127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094 SF_USER=admin SF_SECRET=local-admin-secret
set -eu
cd "$(dirname "$0")/.."
DIR=${DIR:-/tmp/streamforge-local}
PEERS="1=127.0.0.1:19092,2=127.0.0.1:19093,3=127.0.0.1:19094"

launch() {
  id=$1
  nohup "$DIR/bin/streamforged" -id "$id" -data "$DIR/data/$id" -listen "127.0.0.1:1909$((1+id))" -http "127.0.0.1:1919$((1+id))" \
    -peers "$PEERS" -auth-file "$DIR/auth.json" -log-format text >> "$DIR/log-$id.txt" 2>&1 &
  echo $! > "$DIR/pid-$id"
}

case "${1:-}" in
start)
  mkdir -p "$DIR/bin" "$DIR/data"
  go build -o "$DIR/bin/streamforged" ./cmd/streamforged
  go build -o "$DIR/bin/sfctl" ./cmd/sfctl
  cat > "$DIR/auth.json" <<JSON
{"cluster_key": "local-cluster-key-0123456789", "users": [{"name": "admin", "secret": "local-admin-secret", "admin": true}]}
JSON
  chmod 600 "$DIR/auth.json"
  for id in 1 2 3; do launch "$id"; done
  for id in 1 2 3; do
    for _ in $(seq 100); do curl -sf "http://127.0.0.1:1919$((1+id))/readyz" > /dev/null && break; sleep 0.1; done
  done
  echo "cluster ready; sfctl is $DIR/bin/sfctl"
  echo "export SF_BROKERS=127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094 SF_USER=admin SF_SECRET=local-admin-secret"
  ;;
stop)
  for id in 1 2 3; do [ -f "$DIR/pid-$id" ] && kill -TERM "$(cat "$DIR/pid-$id")" 2>/dev/null || true; done
  ;;
kill)
  kill -KILL "$(cat "$DIR/pid-$2")"
  ;;
up)
  launch "$2"
  ;;
clean)
  "$0" stop || true
  sleep 1
  rm -rf "$DIR"
  ;;
*)
  sed -n 2,12p "$0"; exit 2
  ;;
esac
