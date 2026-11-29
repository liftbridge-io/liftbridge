#!/usr/bin/env bash
# Runs the benchmark scenario matrix (docs: bench/README.md) and writes
# results.jsonl, env.json and summary.md to the output directory.
#
#   bench/run-matrix.sh [--reps N] [--quick] [--bin PATH] [--out DIR] [--only S1,C2,...]
#
# --bin   liftbridge binary to benchmark (default: built from this checkout)
# --quick 1 rep, 3 s scenarios: a smoke test of the harness
set -u
ROOT=$(cd "$(dirname "$0")/.." && pwd)
REPS=5 QUICK=0 BIN="" OUT="" ONLY=""
while [ $# -gt 0 ]; do
  case "$1" in
    --reps) REPS=$2; shift 2 ;;
    --quick) QUICK=1; shift ;;
    --bin) BIN=$2; shift 2 ;;
    --out) OUT=$2; shift 2 ;;
    --only) ONLY=",$2,"; shift 2 ;;
    *) echo "unknown argument $1" >&2; exit 2 ;;
  esac
done
DUR=20s READN=200000
if [ $QUICK = 1 ]; then REPS=1 DUR=3s READN=20000; fi
SHA=$(git -C "$ROOT" rev-parse --short HEAD)
OUT=${OUT:-$ROOT/bench/results/$(date +%Y%m%d-%H%M%S)-$SHA}
WORK=$(mktemp -d -t lbbench)
mkdir -p "$OUT" "$WORK/logs"
CONF=$ROOT/bench/server.conf
PIDS=""

cleanup() {
  for p in $PIDS; do pkill -9 -P "$p" 2>/dev/null; kill -9 "$p" 2>/dev/null; done
  rm -rf "$WORK"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

echo "building..." >&2
if [ -z "$BIN" ]; then
  (cd "$ROOT" && go build -o "$WORK/liftbridge" .) || exit 1
  BIN=$WORK/liftbridge
fi
(cd "$ROOT" && go build -o "$WORK/producer" ./bench/producer && go build -o "$WORK/consumer" ./bench/consumer) || exit 1
PRODUCER=$WORK/producer CONSUMER=$WORK/consumer

for port in 4222 9292 9293 9294; do
  if lsof -nP -iTCP:$port -sTCP:LISTEN >/dev/null 2>&1; then
    echo "port $port is in use (a stray NATS or Liftbridge would capture the nodes)" >&2; exit 1
  fi
done

cat > "$OUT/env.json" <<EOF
{"sha":"$SHA","date":"$(date -u +%Y-%m-%dT%H:%M:%SZ)","go":"$(go version | cut -d' ' -f3)",
 "go_liftbridge":"$(cd "$ROOT" && go list -m -f '{{.Version}}' github.com/liftbridge-io/go-liftbridge/v2)",
 "os":"$(uname -sr)","cpu":"$(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m)",
 "ncpu":$(sysctl -n hw.ncpu 2>/dev/null || nproc),
 "power":"$(pmset -g batt 2>/dev/null | head -1 | sed "s/.*'\(.*\)'.*/\1/")",
 "thermal":"$(pmset -g therm 2>/dev/null | tr '\n' ' ' | sed 's/"//g')",
 "reps":$REPS,"duration":"$DUR","quick":$QUICK}
EOF

# start_node ID PORT ARGS...: starts a server under /usr/bin/time -l (peak RSS).
start_node() {
  local id=$1 port=$2; shift 2
  /usr/bin/time -l "$BIN" -c "$CONF" --id "$id" --port "$port" --data-dir "$WORK/data/$SESSION/$id" "$@" \
    > "$WORK/logs/$SESSION-$id.log" 2> "$WORK/logs/$SESSION-$id.time" &
  PIDS="$PIDS $!"
}

# server_cpu: total CPU seconds of the running servers.
server_cpu() {
  local total=0 t
  for p in $(pgrep -f "$BIN -c $CONF" 2>/dev/null); do
    t=$(ps -o time= -p "$p" 2>/dev/null | tr -d ' ')
    [ -n "$t" ] && total=$(python3 -c "
t='$t'; parts=[float(x) for x in t.replace('-',':').split(':')]
s=0
for x in parts: s=s*60+x
print($total+s)")
  done
  echo "$total"
}

wait_ready() { # wait_ready RF
  for _ in $(seq 1 60); do
    if "$PRODUCER" -s localhost:9292 --create-only -rf "$1" --stream-prefix ready >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "cluster not ready" >&2; exit 1
}

start_topology() { # single | cluster3
  TOPOLOGY=$1 SESSION=$1-r$REP PIDS=""
  start_node n1 9292 --embedded-nats --raft-bootstrap-seed
  if [ "$1" = cluster3 ]; then
    sleep 2
    start_node n2 9293 --nats-servers nats://127.0.0.1:4222
    start_node n3 9294 --nats-servers nats://127.0.0.1:4222
    wait_ready 3
  else
    wait_ready 1
  fi
}

stop_topology() {
  # BSD /usr/bin/time ignores SIGINT: signal the server under it.
  for p in $PIDS; do pkill -INT -P "$p" 2>/dev/null; done
  for p in $PIDS; do wait "$p" 2>/dev/null; done
  for f in "$WORK"/logs/$SESSION-*.time; do
    rss=$(awk '/maximum resident set size/ {print $1}' "$f")
    echo "{\"rep\":$REP,\"topology\":\"$TOPOLOGY\",\"node\":\"$(basename "$f" .time)\",\"peak_rss_bytes\":${rss:-0}}" >> "$OUT/rss.jsonl"
  done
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

prod() { # prod LABEL ARGS...
  local label=$1; shift
  want "$label" || return 0
  local before; before=$(server_cpu)
  local out; out=$("$PRODUCER" -s localhost:9292 --duration "$DUR" --label "$label" "$@" 2>> "$WORK/logs/bench.log")
  record "$label" "$out" "$before"
  LAST=$out
}

field() { echo "$1" | python3 -c "import json,sys; print(json.load(sys.stdin)['$2'])" 2>/dev/null; }

for REP in $(seq 1 "$REPS"); do
  echo "rep $REP/$REPS: single" >&2
  start_topology single
  prod S1 -p 1 -rf 1 -ms 256 -c 1
  LAST=""; prod S2 -p 1 -rf 1 -ms 256 -c 64; S2=$(field "$LAST" msgs_per_s)
  prod S3 -p 1 -rf 1 -ms 4096 -c 64
  if [ -n "${S2:-}" ]; then
    prod S4-50 -p 1 -rf 1 -ms 256 -c 256 --rate "$(python3 -c "print(int($S2*0.5))")"
    prod S4-80 -p 1 -rf 1 -ms 256 -c 256 --rate "$(python3 -c "print(int($S2*0.8))")"
  fi
  prod S5-64K -p 1 -rf 1 -ms 65536 -c 8
  prod S5-512K -p 1 -rf 1 -ms 524288 -c 8
  prod S5-900K -p 1 -rf 1 -ms 921600 -c 8
  prod S6 -p 64 -rf 1 -ms 256 -c 64 --partitioner roundrobin
  if want R1; then
    LAST=""; WANT_SAVE=$ONLY; ONLY=""
    prod R1-load -p 6 -rf 1 -ms 256 -c 64 --partitioner roundrobin --messages $READN
    ONLY=$WANT_SAVE
    stream=$(field "$LAST" stream)
    if [ -n "$stream" ]; then
      before=$(server_cpu)
      out=$("$CONSUMER" -s localhost:9292 --stream "$stream" --messages $READN --label R1 2>> "$WORK/logs/bench.log")
      record R1 "$out" "$before"
    fi
  fi
  stop_topology

  echo "rep $REP/$REPS: cluster3" >&2
  start_topology cluster3
  prod CL -p 1 -rf 1 -ms 256 -c 16 --routing local
  prod CR -p 1 -rf 1 -ms 256 -c 16 --routing remote
  prod C1 -p 1 -rf 3 -ms 256 -c 1 --ack-policy all
  LAST=""; prod C2 -p 6 -rf 3 -ms 256 -c 64 --ack-policy all --partitioner roundrobin; C2=$(field "$LAST" msgs_per_s)
  prod C3 -p 6 -rf 3 -ms 524288 -c 8 --ack-policy all --partitioner roundrobin
  if want E1 && [ -n "${C2:-}" ]; then
    stream=$("$PRODUCER" -s localhost:9292 --create-only -p 6 -rf 3 --stream-prefix e2e 2>> "$WORK/logs/bench.log")
    "$CONSUMER" -s localhost:9292 --stream "$stream" --e2e --duration "$(python3 -c "print(int('${DUR%s}')+3)")s" --label E1 \
      > "$WORK/e1.json" 2>> "$WORK/logs/bench.log" &
    CPID=$!
    sleep 1
    prod E1-load --use-stream "$stream" -p 6 -rf 3 -ms 256 -c 256 --ack-policy all --partitioner roundrobin \
      --rate "$(python3 -c "print(int($C2*0.5))")" --e2e
    wait $CPID
    before=$(server_cpu)
    record E1 "$(cat "$WORK/e1.json")" "$before"
  fi
  stop_topology
done

python3 "$ROOT/bench/summarize.py" "$OUT" > "$OUT/summary.md"
echo "results: $OUT" >&2
cat "$OUT/summary.md"
