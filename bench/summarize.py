#!/usr/bin/env python3
"""Summarizes a bench/run-matrix.sh output directory as a Markdown table:
median and range over repetitions per scenario, flagging spreads over 10%."""
import json
import os
import statistics
import sys
from collections import defaultdict

ORDER = ["S1", "S2", "S2x2", "S3", "S4-50k", "S4-80k", "S5-64K", "S5-512K", "S5-900K",
         "S6", "R1", "CL", "CR", "C1", "C2", "C2x2", "C3", "E1", "E1-load"]


def load(out):
    runs, failed = defaultdict(list), defaultdict(int)
    with open(os.path.join(out, "results.jsonl")) as f:
        for line in f:
            r = json.loads(line)
            if r.get("failed") or not r.get("result"):
                failed[r["label"]] += 1
            else:
                runs[r["label"]].append(r)
    return runs, failed


def fmt_range(vals, digits=0):
    med = statistics.median(vals)
    s = f"{med:,.{digits}f}"
    if len(vals) > 1:
        s += f" ({min(vals):,.{digits}f}–{max(vals):,.{digits}f})"
    return med, s


def main(out):
    runs, failed = load(out)
    env = json.load(open(os.path.join(out, "env.json")))
    print(f"# Benchmark {env['bin_label']} (binary {env['bin_sha256']}, {env['date']})\n")
    print(f"{env['cpu']}, {env['ncpu']} CPUs, {env['os']}, {env['go']}, "
          f"client {env.get('client') or env.get('go_liftbridge')}, power: {env['power']}; "
          f"{env['duration']} per scenario; harness {env['harness_sha']}"
          f"{' (dirty)' if env.get('harness_dirty') else ''}; open-loop rates S4 {env.get('s4_rates')}, "
          f"E1 {env.get('e1_rate')} msg/s.\n")
    print("| Scenario | reps | msg/s | MB/s | p50 µs | p99 µs | p99.9 µs | errors | server CPU µs/msg | routing (local) | flags |")
    print("|---|---|---|---|---|---|---|---|---|---|---|")
    labels = [l for l in ORDER if l in runs or l in failed]
    labels += sorted(l for l in set(runs) | set(failed) if l not in ORDER)
    for label in labels:
        rs = runs.get(label, [])
        if not rs:
            print(f"| {label} | 0 | | | | | | | | | all {failed[label]} failed |")
            continue
        res = [r["result"] for r in rs]
        cells, spread = [], []
        for key, digits in [("msgs_per_s", 0), ("mb_per_s", 1), ("lat_p50_us", 0),
                            ("lat_p99_us", 0), ("lat_p999_us", 0)]:
            vals = [x[key] for x in res]
            med, s = fmt_range(vals, digits)
            if med and len(vals) > 1 and (max(vals) - min(vals)) / med > 0.10:
                spread.append(key)
            cells.append(s)
        errors = sum(x["errors"] for x in res)
        cpu = [r["server_cpu_s"] * 1e6 / max(1, x["acked"]) for r, x in zip(rs, res) if "server_cpu_s" in r]
        cpu_s = fmt_range(cpu)[1] if cpu else ""
        local = [sum(e["local"] for e in x["routing"]) / len(x["routing"]) for x in res if x.get("routing")]
        routing = f"{statistics.mean(local):.0%}" + (f" ({min(local):.0%}–{max(local):.0%})" if len(local) > 1 else "") if local else ""
        notes = sorted({n for x in res for n in (x.get("notes") or []) if not n.startswith("max dispatch lag")})
        lags = [n for x in res for n in (x.get("notes") or []) if n.startswith("max dispatch lag")]
        flags = []
        if spread:
            flags.append("spread>10%: " + ", ".join(spread))
        flags += notes
        if lags:
            flags.append(sorted(lags)[-1])
        if failed[label]:
            flags.append(f"{failed[label]} failed")
        print(f"| {label} | {len(rs)} | " + " | ".join(cells) + f" | {errors} | {cpu_s} | {routing} | {'; '.join(flags)} |")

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
