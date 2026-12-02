#!/usr/bin/env bash
# Measures how publishers ride through a broker failure.
#
#   bench/failover/run.sh <liftbridge-binary> <scenario> <out-dir>
#
# Scenarios (the partition leader of an RF 3 stream on a local 3-node cluster,
# except standalone):
#   kill9       kill -9 the leader, leave it down
#   stop        kill -STOP the leader for 40s, then kill -CONT
#   restart     kill -9 the leader, start it again 10s later
#   standalone  one node: kill -9 it, start it again 5s later
#
# Two publishers run side by side for the whole run, at 20 publishes/s with
# AckPolicy ALL and a 3s timeout per publish: "client" (the Go client in
# client/, one Connect) and "raw" (raw gRPC trying each server in turn). The
# report gives each one's recovery time after the event. Ports 39292-39294
# (client) and 39393-39395 (routes) must be free. Every process is killed by a
# watchdog after 4 minutes.
set -euo pipefail

BIN=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
SCENARIO=$2
OUT=$(mkdir -p "$3" && cd "$3" && pwd)
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
DURATION=${DURATION:-70s}

rm -rf "$OUT"/data-* "$OUT"/*.log "$OUT"/*.csv
(cd "$ROOT" && go build -o "$OUT/failover" ./bench/failover)
FO=$OUT/failover

for port in 39292 39293 39294 39393 39394 39395; do
  if lsof -nP -iTCP:$port -sTCP:LISTEN >/dev/null 2>&1; then
    echo "port $port is in use" >&2; exit 1
  fi
done

# pid_<id> holds each node's pid (bash 3.2 has no associative arrays).
pid() { eval "echo \${pid_$1:-}"; }
node_cfg() { # id index [seeds]
  local id=$1 i=$2 seeds=${3:-127.0.0.1:39393, 127.0.0.1:39394, 127.0.0.1:39395}
  cat > "$OUT/$id.yaml" <<EOF
port: $((39292 + i))
data.dir: $OUT/data-$id
logging.level: info
clustering:
  server.id: $id
  listen: 127.0.0.1:$((39393 + i))
  seeds: [$seeds]
  secret: failover-bench
EOF
}
start() { # id [extra flags]
  local id=$1; shift
  "$BIN" --config "$OUT/$id.yaml" "$@" >> "$OUT/$id.log" 2>&1 &
  eval "pid_$id=$!"
}
cleanup() {
  for id in a b c; do
    p=$(pid $id); [ -z "$p" ] && continue
    kill -CONT "$p" 2>/dev/null || true; kill -9 "$p" 2>/dev/null || true
  done
  [ -n "${WD:-}" ] && kill "$WD" 2>/dev/null || true
}
trap cleanup EXIT
# The watchdog doesn't hold the script's output open (a caller reading it
# would wait for the watchdog to expire).
( sleep 240; pkill -9 -f "$OUT/" ) >/dev/null 2>&1 & WD=$!

wait_leader() {
  for _ in $(seq 1 60); do
    grep -q "metadata leader" "$OUT"/*.log 2>/dev/null && return 0
    sleep 0.5
  done
  echo "no metadata leader" >&2; return 1
}

if [ "$SCENARIO" = standalone ]; then
  # A seed waits for the other seeds to answer before bootstrapping: a single
  # node lists only itself.
  node_cfg a 0 127.0.0.1:39393
  SERVERS=localhost:39292
  RF=1
  start a --raft-bootstrap-seed
else
  node_cfg a 0; node_cfg b 1; node_cfg c 2
  SERVERS=localhost:39292,localhost:39293,localhost:39294
  RF=3
  start a --raft-bootstrap-seed; sleep 2; start b; start c
fi
wait_leader
sleep 2
"$FO" -mode create -servers "$SERVERS" -rf "$RF"
LEADER=$("$FO" -mode leader -servers "$SERVERS")
echo "[setup] scenario=$SCENARIO partition leader=$LEADER"

"$FO" -mode client -servers "$SERVERS" -duration "$DURATION" -out "$OUT/client.csv" &
PC=$!
"$FO" -mode raw -servers "$SERVERS" -duration "$DURATION" -out "$OUT/raw.csv" &
PR=$!
sleep 10

EVENT=$(python3 -c 'import time; print(time.time_ns())')
case $SCENARIO in
  kill9)
    kill -9 "$(pid "$LEADER")"; echo "[event] kill -9 $LEADER" ;;
  stop)
    kill -STOP "$(pid "$LEADER")"; echo "[event] kill -STOP $LEADER"
    sleep 40; kill -CONT "$(pid "$LEADER")"; echo "[event] kill -CONT $LEADER (+40s)" ;;
  restart)
    kill -9 "$(pid "$LEADER")"; echo "[event] kill -9 $LEADER"
    sleep 10; start "$LEADER"; echo "[event] restarted $LEADER (+10s)" ;;
  standalone)
    kill -9 "$(pid a)"; echo "[event] kill -9 a"
    sleep 5; start a --raft-bootstrap-seed; echo "[event] restarted a (+5s)" ;;
  *) echo "unknown scenario $SCENARIO" >&2; exit 1 ;;
esac

wait $PC $PR || true
"$FO" -mode report -event "$EVENT" -logs "client=$OUT/client.csv,raw=$OUT/raw.csv"
echo "[logs] panics=$(cat "$OUT"/*.log | grep -ci panic || true)"
