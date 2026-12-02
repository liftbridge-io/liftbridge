#!/usr/bin/env bash
# Runs the benchmark scenario matrix (see bench/README.md) and writes
# results.jsonl, rss.jsonl, env.json and summary.md to the output directory.
#
#   bench/run-matrix.sh [--reps N] [--quick] [--bin PATH] [--bin-label NAME]
#                       [--out DIR] [--only S1,C2,...] [--rep-offset N]
#
# --bin        liftbridge binary to benchmark (default: built from this checkout)
# --quick      1 rep, 3 s scenarios: a smoke test of the harness
# --rep-offset numbers reps from N+1 (compare.sh interleaves builds this way)
#
# Open-loop rates are fixed so builds are measured at the same offered load:
# S4_RATES (default "50000 80000") and E1_RATE (default 25000) msg/s.
set -u
ROOT=$(cd "$(dirname "$0")/.." && pwd)
REPS=5 QUICK=0 BIN="" BIN_LABEL="" OUT="" ONLY="" REP_OFFSET=0
while [ $# -gt 0 ]; do
  case "$1" in
    --reps) REPS=$2; shift 2 ;;
    --quick) QUICK=1; shift ;;
    --bin) BIN=$2; shift 2 ;;
    --bin-label) BIN_LABEL=$2; shift 2 ;;
    --out) OUT=$2; shift 2 ;;
    --only) ONLY=",$2,"; shift 2 ;;
    --rep-offset) REP_OFFSET=$2; shift 2 ;;
    *) echo "unknown argument $1" >&2; exit 2 ;;
  esac
done
S4_RATES=${S4_RATES:-50000 80000}
E1_RATE=${E1_RATE:-25000}
DUR=20s READN=2000000
if [ $QUICK = 1 ]; then REPS=1 DUR=3s READN=20000; fi
WORK=$(mktemp -d -t lbbench)
mkdir -p "$WORK/logs"
CONF=$ROOT/bench/server.conf
PIDS=""

cleanup() {
  for p in $PIDS; do pkill -9 -P "$p" 2>/dev/null; kill -9 "$p" 2>/dev/null; done
  if [ -n "${OUT:-}" ] && [ -d "$OUT" ]; then
    mkdir -p "$OUT/logs" && cp "$WORK"/logs/*.log "$OUT/logs/" 2>/dev/null
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

echo "building..." >&2
SHA=$(git -C "$ROOT" rev-parse --short HEAD)
DIRTY=$(git -C "$ROOT" status --porcelain --untracked-files=no | grep -q . && echo true || echo false)
if [ -z "$BIN" ]; then
  (cd "$ROOT" && go build -o "$WORK/liftbridge" .) || exit 1
  BIN=$WORK/liftbridge
  BIN_LABEL=${BIN_LABEL:-$SHA}
fi
BIN_SHA=$(shasum -a 256 "$BIN" | cut -c1-12)
BIN_LABEL=${BIN_LABEL:-$BIN_SHA}
OUT=${OUT:-$ROOT/bench/results/$(date +%Y%m%d-%H%M%S)-$BIN_LABEL}
mkdir -p "$OUT"
(cd "$ROOT" && go build -o "$WORK/producer" ./bench/producer && go build -o "$WORK/consumer" ./bench/consumer) || exit 1
PRODUCER=$WORK/producer CONSUMER=$WORK/consumer

for port in 9292 9293 9294 9393 9394 9395; do
  if lsof -nP -iTCP:$port -sTCP:LISTEN >/dev/null 2>&1; then
    echo "port $port is in use (a stray Liftbridge would capture the nodes)" >&2; exit 1
  fi
done

if [ ! -f "$OUT/env.json" ]; then
cat > "$OUT/env.json" <<EOF
{"bin_label":"$BIN_LABEL","bin_sha256":"$BIN_SHA","harness_sha":"$SHA","harness_dirty":$DIRTY,
 "date":"$(date -u +%Y-%m-%dT%H:%M:%SZ)","go":"$(go version | cut -d' ' -f3)",
 "client":"$(cd "$ROOT" && git log -1 --format=%h -- client)",
 "os":"$(uname -sr)","cpu":"$(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m)",
 "ncpu":$(sysctl -n hw.ncpu 2>/dev/null || nproc),
 "power":"$(pmset -g batt 2>/dev/null | head -1 | sed "s/.*'\(.*\)'.*/\1/")",
 "thermal":"$(pmset -g therm 2>/dev/null | tr '\n' ' ' | sed 's/"//g')",
 "reps":$REPS,"duration":"$DUR","quick":$QUICK,"s4_rates":"$S4_RATES","e1_rate":$E1_RATE}
EOF
fi

# start_node ID PORT ARGS...: starts a server under /usr/bin/time -l (peak RSS).
start_node() {
  local id=$1 port=$2; shift 2
  /usr/bin/time -l "$BIN" -c "$CONF" --id "$id" --port "$port" --data-dir "$WORK/data/$SESSION/$id" "$@" \
    > "$WORK/logs/$SESSION-$id.log" 2> "$WORK/logs/$SESSION-$id.time" &
  PIDS="$PIDS $!"
}

# server_cpu: total CPU seconds of the running servers.
server_cpu() {
  local times=""
  for p in $(pgrep -f "$BIN -c $CONF" 2>/dev/null); do
    times="$times $(ps -o time= -p "$p" 2>/dev/null | tr -d ' ')"
  done
  python3 -c "
import sys
total = 0.0
for t in sys.argv[1:]:
    s = 0.0
    for x in t.replace('-', ':').split(':'):
        s = s * 60 + float(x)
    total += s
print(round(total, 3))" $times
}

wait_ready() { # wait_ready RF BROKERS
  for _ in $(seq 1 60); do
    if "$PRODUCER" -s localhost:9292 --create-only --delete-after -rf "$1" --expect-brokers "$2" \
        --stream-prefix ready >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "topology not ready" >&2; return 1
}

start_topology() { # single | cluster3
  TOPOLOGY=$1 SESSION=$1-r$REP PIDS=""
  # Every node runs NATS internally and meshes over loopback routes.
  local seeds="127.0.0.1:9393,127.0.0.1:9394,127.0.0.1:9395" secret="bench-$$"
  if [ "$1" = single ]; then
    # A seed waits for the other seeds to answer before bootstrapping: a
    # single node lists only itself.
    seeds="127.0.0.1:9393"
  fi
  start_node n1 9292 --raft-bootstrap-seed --clustering-listen 127.0.0.1:9393 --clustering-seeds "$seeds" --clustering-secret "$secret"
  if [ "$1" = cluster3 ]; then
    sleep 2
    start_node n2 9293 --clustering-listen 127.0.0.1:9394 --clustering-seeds "$seeds" --clustering-secret "$secret"
    start_node n3 9294 --clustering-listen 127.0.0.1:9395 --clustering-seeds "$seeds" --clustering-secret "$secret"
    wait_ready 3 3
  else
    wait_ready 1 1
  fi
}

stop_topology() {
  # BSD /usr/bin/time ignores SIGINT: signal the server under it.
  for p in $PIDS; do pkill -INT -P "$p" 2>/dev/null; done
  for _ in $(seq 1 30); do
    alive=0
    for p in $PIDS; do kill -0 "$p" 2>/dev/null && alive=1; done
    [ $alive = 0 ] && break
    sleep 1
  done
  for p in $PIDS; do pkill -9 -P "$p" 2>/dev/null; wait "$p" 2>/dev/null; done
  for f in "$WORK"/logs/$SESSION-*.time; do
    rss=$(awk '/maximum resident set size/ {print $1}' "$f")
    echo "{\"rep\":$REP,\"topology\":\"$TOPOLOGY\",\"node\":\"$(basename "$f" .time)\",\"peak_rss_bytes\":${rss:-0}}" >> "$OUT/rss.jsonl"
  done
  # Each session starts from empty data dirs (and the disk doesn't fill up).
  rm -rf "$WORK/data/$SESSION"
  PIDS=""
}

want() { [ -z "$ONLY" ] || case "$ONLY" in *",$1,"*) return 0 ;; *) return 1 ;; esac; }

# record LABEL JSON CPU_BEFORE: appends one result line.
record() {
  local cpu_after; cpu_after=$(server_cpu)
  if [ -z "$2" ]; then
    echo "{\"rep\":$REP,\"topology\":\"$TOPOLOGY\",\"label\":\"$1\",\"failed\":true}" >> "$OUT/results.jsonl"
    echo "  $1: FAILED" >&2; return
  fi
  echo "{\"rep\":$REP,\"topology\":\"$TOPOLOGY\",\"label\":\"$1\",\"server_cpu_s\":$(python3 -c "print(round($cpu_after-$3,3))"),\"result\":$2}" >> "$OUT/results.jsonl"
  echo "  $1: $(echo "$2" | python3 -c 'import json,sys; r=json.load(sys.stdin); print("%.0f msg/s  p50 %dus  p99 %dus  errors %d" % (r["msgs_per_s"], r["lat_p50_us"], r["lat_p99_us"], r["errors"]))')" >&2
}

prod() { # prod LABEL ARGS...: one producer run on a fresh stream, deleted after
  local label=$1; shift
  want "$label" || return 0
  local before; before=$(server_cpu)
  local out; out=$("$PRODUCER" -s localhost:9292 --duration "$DUR" --label "$label" --delete-after "$@" 2>> "$WORK/logs/bench.log")
  record "$label" "$out" "$before"
  LAST=$out
}

# prod2 LABEL ARGS...: two producer processes on one stream (shows whether one
# client process is the bottleneck); records each process and their sum.
prod2() {
  local label=$1; shift
  want "$label" || return 0
  local stream; stream=$("$PRODUCER" -s localhost:9292 --create-only --stream-prefix "$label" "$@" 2>> "$WORK/logs/bench.log")
  [ -z "$stream" ] && { record "$label" "" 0; return; }
  local before; before=$(server_cpu)
  "$PRODUCER" -s localhost:9292 --duration "$DUR" --label "$label-a" --use-stream "$stream" "$@" > "$WORK/p2a.json" 2>> "$WORK/logs/bench.log" &
  local pa=$!
  "$PRODUCER" -s localhost:9292 --duration "$DUR" --label "$label-b" --use-stream "$stream" "$@" > "$WORK/p2b.json" 2>> "$WORK/logs/bench.log"
  wait $pa
  local sum; sum=$(python3 -c "
import json
a, b = (json.load(open(f)) for f in ('$WORK/p2a.json', '$WORK/p2b.json'))
r = dict(a); r['label'] = '$label'
for k in ('attempted', 'acked', 'errors', 'msgs_per_s', 'mb_per_s', 'client_cpu_s'):
    r[k] = a[k] + b[k]
for k in ('lat_p50_us', 'lat_p99_us', 'lat_p999_us', 'lat_max_us'):
    r[k] = max(a[k], b[k])
r['notes'] = ['2 producer processes; latency = worse of the two']
print(json.dumps(r))" 2>/dev/null)
  record "$label" "$sum" "$before"
  "$PRODUCER" -s localhost:9292 --create-only --use-stream "$stream" --delete-after >/dev/null 2>&1
}

for REP in $(seq $((REP_OFFSET + 1)) $((REP_OFFSET + REPS))); do
  echo "rep $REP: single" >&2
  if start_topology single; then
    prod S1 -p 1 -ms 256 -c 1
    prod S2 -p 1 -ms 256 -c 64
    prod2 S2x2 -p 1 -ms 256 -c 64
    prod S3 -p 1 -ms 4096 -c 64
    for rate in $S4_RATES; do
      prod "S4-$((rate / 1000))k" -p 1 -ms 256 -c 256 --rate "$rate"
    done
    prod S5-64K -p 1 -ms 65536 -c 8
    prod S5-512K -p 1 -ms 524288 -c 8
    prod S5-900K -p 1 -ms 921600 -c 8
    prod S6 -p 64 -ms 256 -c 64
    if want R1; then
      stream=$("$PRODUCER" -s localhost:9292 --create-only -p 6 --stream-prefix r1 2>> "$WORK/logs/bench.log")
      "$PRODUCER" -s localhost:9292 --use-stream "$stream" -ms 256 -c 64 --messages $READN --label R1-load \
        >> "$WORK/logs/bench.log" 2>&1
      before=$(server_cpu)
      out=$("$CONSUMER" -s localhost:9292 --stream "$stream" --messages $READN --label R1 2>> "$WORK/logs/bench.log")
      record R1 "$out" "$before"
    fi
  fi
  stop_topology

  echo "rep $REP: cluster3" >&2
  if start_topology cluster3; then
    # n1 hosts NATS; pin the leader to n2 so local/remote compare like with like.
    prod CL -p 1 -ms 256 -c 16 --routing local --leader-node n2
    prod CR -p 1 -ms 256 -c 16 --routing remote --leader-node n2
    prod C1 -p 1 -rf 3 -ms 256 -c 1 --ack-policy all --routing local --leader-node n2
    prod C2 -p 6 -rf 3 -ms 256 -c 64 --ack-policy all
    prod2 C2x2 -p 6 -rf 3 -ms 256 -c 64 --ack-policy all
    prod C3 -p 6 -rf 3 -ms 524288 -c 8 --ack-policy all
    if want E1; then
      stream=$("$PRODUCER" -s localhost:9292 --create-only -p 6 -rf 3 --stream-prefix e2e 2>> "$WORK/logs/bench.log")
      before=$(server_cpu)
      "$CONSUMER" -s localhost:9292 --stream "$stream" --e2e --duration "$(( ${DUR%s} + 6 ))s" --label E1 \
        > "$WORK/e1.json" 2>> "$WORK/logs/bench.log" &
      CPID=$!
      sleep 1
      out=$("$PRODUCER" -s localhost:9292 --duration "$DUR" --label E1-load --use-stream "$stream" -ms 256 -c 256 \
        --ack-policy all --rate "$E1_RATE" --e2e 2>> "$WORK/logs/bench.log")
      wait $CPID
      record E1 "$(cat "$WORK/e1.json")" "$before"
      echo "{\"rep\":$REP,\"topology\":\"$TOPOLOGY\",\"label\":\"E1-load\",\"result\":${out:-null}}" >> "$OUT/results.jsonl"
    fi
  fi
  stop_topology
done

python3 "$ROOT/bench/summarize.py" "$OUT" > "$OUT/summary.md"
echo "results: $OUT" >&2
cat "$OUT/summary.md"
