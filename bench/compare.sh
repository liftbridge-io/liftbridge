#!/usr/bin/env bash
# A/B comparison of two liftbridge binaries: runs the matrix one rep at a time,
# alternating builds (so drift in machine state hits both alike), then reports
# medians per scenario and whether the rep ranges overlap (a difference counts
# only if they don't).
#
#   bench/compare.sh BIN_A LABEL_A BIN_B LABEL_B [REPS] [run-matrix args...]
set -u
[ $# -ge 4 ] || { echo "usage: $0 BIN_A LABEL_A BIN_B LABEL_B [REPS] [args...]" >&2; exit 2; }
ROOT=$(cd "$(dirname "$0")/.." && pwd)
BIN_A=$1 LABEL_A=$2 BIN_B=$3 LABEL_B=$4 REPS=${5:-5}
shift 4; [ $# -gt 0 ] && shift
OUT=$ROOT/bench/results/compare-$(date +%Y%m%d-%H%M%S)-$LABEL_A-vs-$LABEL_B
mkdir -p "$OUT"
for r in $(seq 0 $((REPS - 1))); do
  for side in A B; do
    if [ $side = A ]; then bin=$BIN_A label=$LABEL_A; else bin=$BIN_B label=$LABEL_B; fi
    echo "rep $((r + 1))/$REPS: $label" >&2
    "$ROOT/bench/run-matrix.sh" --reps 1 --rep-offset "$r" --bin "$bin" --bin-label "$label" \
      --out "$OUT/$label" "$@" > /dev/null || exit 1
  done
done
python3 "$ROOT/bench/summarize.py" "$OUT/$LABEL_A" > "$OUT/$LABEL_A/summary.md"
python3 "$ROOT/bench/summarize.py" "$OUT/$LABEL_B" > "$OUT/$LABEL_B/summary.md"
python3 - "$OUT/$LABEL_A" "$OUT/$LABEL_B" <<'PY' | tee "$OUT/compare.md"
import json, statistics, sys
from collections import defaultdict
def load(d):
    runs = defaultdict(list)
    for line in open(d + "/results.jsonl"):
        r = json.loads(line)
        if r.get("result"):
            runs[r["label"]].append(r["result"])
    return runs
a, b = load(sys.argv[1]), load(sys.argv[2])
print("| Scenario | metric | A median | B median | B/A | ranges overlap |")
print("|---|---|---|---|---|---|")
for label in [l for l in a if l in b]:
    for key in ("msgs_per_s", "lat_p50_us", "lat_p99_us"):
        va, vb = [x[key] for x in a[label]], [x[key] for x in b[label]]
        ma, mb = statistics.median(va), statistics.median(vb)
        overlap = not (max(va) < min(vb) or max(vb) < min(va))
        ratio = f"{mb / ma:.2f}" if ma else ""
        print(f"| {label} | {key} | {ma:,.0f} | {mb:,.0f} | {ratio} | {'yes' if overlap else 'NO'} |")
PY
echo "results: $OUT" >&2
