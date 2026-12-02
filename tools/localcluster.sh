#!/usr/bin/env bash
# Starts a three broker stream.forge cluster on this machine (ports 19092 to
# 19094, health on 19192 to 19194) with authentication, in $DIR (default
# /tmp/streamforge-local). For trying the product out, not for production.
#
#   tools/localcluster.sh start      build, create credentials, start the brokers,
#                                    wait until every broker reports ready
#   tools/localcluster.sh stop       stop them gracefully (SIGTERM), wait for them
#   tools/localcluster.sh kill ID    SIGKILL one broker, to watch failover
#   tools/localcluster.sh up ID      start a stopped or killed broker again and
#                                    wait until it reports ready
#   tools/localcluster.sh clean      stop everything and delete $DIR
#
# start and up exit nonzero, and say why, when a broker dies or does not report
# ready within READY_TIMEOUT seconds (default 60); they never print "ready"
# otherwise. Other settings: DIR, PORT_BASE (broker N listens on PORT_BASE+N and
# serves health on PORT_BASE+100+N; default 19091), STOP_TIMEOUT (seconds a
# broker gets to stop before SIGKILL, default 20).
#
# After start, use:  export SF_BROKERS=127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094 SF_USER=admin SF_SECRET=local-admin-secret
set -eu
umask 077
cd "$(dirname "$0")/.."
DIR=${DIR:-/tmp/streamforge-local}
PORT_BASE=${PORT_BASE:-19091}
READY_TIMEOUT=${READY_TIMEOUT:-60}
STOP_TIMEOUT=${STOP_TIMEOUT:-20}
IDS="1 2 3"
PEERS="1=127.0.0.1:$((PORT_BASE + 1)),2=127.0.0.1:$((PORT_BASE + 2)),3=127.0.0.1:$((PORT_BASE + 3))"
BROKERS="127.0.0.1:$((PORT_BASE + 1)),127.0.0.1:$((PORT_BASE + 2)),127.0.0.1:$((PORT_BASE + 3))"

die() { echo "localcluster: $*" >&2; exit 1; }

valid_id() { case "${1:-}" in 1 | 2 | 3) return 0 ;; esac; die "broker id must be 1, 2 or 3"; }

# running PID: the process exists and is not a zombie (a killed broker whose
# parent is gone can stay a zombie when nothing reaps it).
running() {
  kill -0 "$1" 2> /dev/null || return 1
  case "$(ps -o stat= -p "$1" 2> /dev/null)" in Z*) return 1 ;; esac
  return 0
}

# alive ID: the process recorded for broker ID is running.
alive() {
  [ -f "$DIR/pid-$1" ] && running "$(cat "$DIR/pid-$1")"
}

# listening PORT: something accepts connections on 127.0.0.1:PORT.
listening() {
  (exec 3<> "/dev/tcp/127.0.0.1/$1") 2> /dev/null
}

launch() {
  id=$1
  nohup "$DIR/bin/streamforged" -id "$id" -data "$DIR/data/$id" -listen "127.0.0.1:$((PORT_BASE + id))" -http "127.0.0.1:$((PORT_BASE + 100 + id))" \
    -peers "$PEERS" -auth-file "$DIR/auth.json" -log-format text >> "$DIR/log-$id.txt" 2>&1 &
  echo $! > "$DIR/pid-$id"
}

# wait_ready ID: returns 0 only when broker ID answers /readyz with success.
# It returns 1 when the process has exited or READY_TIMEOUT seconds have passed.
wait_ready() {
  id=$1
  deadline=$((SECONDS + READY_TIMEOUT))
  while :; do
    if ! alive "$id"; then
      echo "localcluster: broker $id exited before it became ready; end of $DIR/log-$id.txt:" >&2
      tail -n 20 "$DIR/log-$id.txt" >&2 || true
      return 1
    fi
    if curl -sf --max-time 2 "http://127.0.0.1:$((PORT_BASE + 100 + id))/readyz" > /dev/null 2>&1; then
      return 0
    fi
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "localcluster: broker $id was not ready after ${READY_TIMEOUT}s; end of $DIR/log-$id.txt:" >&2
      tail -n 20 "$DIR/log-$id.txt" >&2 || true
      return 1
    fi
    sleep 0.1
  done
}

# stop_broker ID SIGNAL: signal one broker and wait for it to exit; a broker
# that outlives STOP_TIMEOUT is killed.
stop_broker() {
  id=$1
  sig=$2
  alive "$id" || { rm -f "$DIR/pid-$id"; return 0; }
  pid=$(cat "$DIR/pid-$id")
  kill "-$sig" "$pid" 2> /dev/null || true
  deadline=$((SECONDS + STOP_TIMEOUT))
  while running "$pid"; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "localcluster: broker $id ignored SIG$sig for ${STOP_TIMEOUT}s, killing it" >&2
      kill -KILL "$pid" 2> /dev/null || true
      sleep 0.2
      break
    fi
    sleep 0.1
  done
  rm -f "$DIR/pid-$id"
}

stop_all() {
  for id in $IDS; do
    if alive "$id"; then kill -TERM "$(cat "$DIR/pid-$id")" 2> /dev/null || true; fi
  done
  for id in $IDS; do stop_broker "$id" TERM; done
}

need_dir() {
  [ -d "$DIR" ] || die "$DIR does not exist; run start first"
}

case "${1:-}" in
start)
  command -v curl > /dev/null || die "curl is required to check readiness"
  mkdir -p "$DIR/bin" "$DIR/data"
  [ -O "$DIR" ] || die "$DIR is not owned by you; set DIR to a directory of your own"
  for id in $IDS; do
    if alive "$id"; then die "broker $id is already running (pid $(cat "$DIR/pid-$id")); run stop or clean first"; fi
    for port in $((PORT_BASE + id)) $((PORT_BASE + 100 + id)); do
      if listening "$port"; then die "port $port is already in use"; fi
    done
  done
  go build -o "$DIR/bin/streamforged" ./cmd/streamforged
  go build -o "$DIR/bin/sfctl" ./cmd/sfctl
  cat > "$DIR/auth.json" << JSON
{"cluster_key": "local-cluster-key-0123456789", "users": [{"name": "admin", "secret": "local-admin-secret", "admin": true}]}
JSON
  chmod 600 "$DIR/auth.json"
  for id in $IDS; do launch "$id"; done
  for id in $IDS; do
    if ! wait_ready "$id"; then
      echo "localcluster: cluster is NOT ready; stopping the brokers it started" >&2
      stop_all
      exit 1
    fi
  done
  echo "cluster ready; sfctl is $DIR/bin/sfctl"
  echo "export SF_BROKERS=$BROKERS SF_USER=admin SF_SECRET=local-admin-secret"
  ;;
stop)
  stop_all
  ;;
kill)
  valid_id "${2:-}"
  alive "$2" || die "broker $2 is not running"
  stop_broker "$2" KILL
  ;;
up)
  valid_id "${2:-}"
  need_dir
  [ -x "$DIR/bin/streamforged" ] || die "no broker binary in $DIR/bin; run start first"
  if alive "$2"; then die "broker $2 is already running"; fi
  launch "$2"
  if ! wait_ready "$2"; then
    echo "localcluster: broker $2 is NOT ready; stopping it" >&2
    stop_broker "$2" TERM
    exit 1
  fi
  echo "broker $2 ready"
  ;;
clean)
  stop_all
  case "$DIR" in "" | / | "$HOME") die "refusing to delete $DIR" ;; esac
  rm -rf "$DIR"
  ;;
*)
  sed -n 2,20p "$0"
  exit 2
  ;;
esac
