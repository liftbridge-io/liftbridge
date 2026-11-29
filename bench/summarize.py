#!/usr/bin/env python3
"""Summarizes a bench/run-matrix.sh output directory as a Markdown table:
median and range over repetitions per scenario, flagging spreads over 10%."""
import json
import os
import statistics
import sys
from collections import defaultdict

ORDER = ["S1", "S2", "S3", "S4-50", "S4-80", "S5-64K", "S5-512K", "S5-900K", "S6",
         "R1", "CL", "CR", "C1", "C2", "C3", "E1"]


def main(out):
    runs = defaultdict(list)
    failed = defaultdict(int)
    with open(os.path.join(out, "results.jsonl")) as f:
        for line in f:
            r = json.loads(line)
            if r.get("failed"):
                failed[r["label"]] += 1
                continue
            runs[r["label"]].append(r)
    env = json.load(open(os.path.join(out, "env.json")))
    print(f"# Benchmark {env['sha']} ({env['date']})\n")
    print(f"{env['cpu']}, {env['ncpu']} CPUs, {env['os']}, {env['go']}, "
          f"go-liftbridge {env['go_liftbridge']}, power: {env['power']}; "
          f"{env['reps']} reps of {env['duration']}.\n")
    print("| Scenario | msg/s | MB/s | p50 µs | p99 µs | p99.9 µs | errors | server CPU s | routing | spread |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    labels = [l for l in ORDER if l in runs] + sorted(l for l in runs if l not in ORDER and not l.endswith("-load"))
    for label in labels:
        rs = runs[label]
        res = [r["result"] for r in rs]

        def stat(key, src=res):
            vals = [x[key] for x in src]
            med = statistics.median(vals)
            lo, hi = min(vals), max(vals)
            return med, lo, hi

        cells, spread = [], []
        for key in ["msgs_per_s", "mb_per_s", "lat_p50_us", "lat_p99_us", "lat_p999_us"]:
            med, lo, hi = stat(key)
            if med and len(res) > 1 and (hi - lo) / med > 0.10:
                spread.append(key)
            cells.append(f"{med:,.0f}" if key != "mb_per_s" else f"{med:,.1f}")
            if len(res) > 1:
                cells[-1] += f" ({lo:,.0f}–{hi:,.0f})" if key != "mb_per_s" else ""
        errors = sum(x["errors"] for x in res)
        cpu = statistics.median(r.get("server_cpu_s", 0) for r in rs)
        routing = ""
        if res[0].get("routing"):
            local = sum(1 for e in res[0]["routing"] if e["local"])
            routing = f"{local}/{len(res[0]['routing'])} local"
        notes = sorted({n for x in res for n in (x.get("notes") or [])})
        flag = ", ".join(spread) + (f"; {'; '.join(notes)}" if notes else "")
        if failed[label]:
            flag += f"; {failed[label]} failed"
        print(f"| {label} | " + " | ".join(cells) + f" | {errors} | {cpu:.1f} | {routing} | {flag} |")

    rss = os.path.join(out, "rss.jsonl")
    if os.path.exists(rss):
        peaks = defaultdict(list)
        for line in open(rss):
            r = json.loads(line)
            peaks[r["topology"]].append(r["peak_rss_bytes"])
        print("\nPeak RSS per server (max over nodes and reps): " +
              ", ".join(f"{t} {max(v) / 1024 / 1024:.0f} MB" for t, v in peaks.items()))


if __name__ == "__main__":
    main(sys.argv[1])
