"""
Evaluation of the distributed OCR pipeline: speedup and efficiency for 1, 2, 3 worker nodes.

    python evaluate.py [--workers 1 2 3] [--runs 30] [--warmup 1]
                       [--config master_config.txt] [--out-dir evaluation]

Run this on the master machine in place of master.py. Start every worker node once, with --loop,
so it rejoins after each run:

    .venv/bin/python worker.py --loop

For each worker count k, the script runs the master `warmup + runs` times. Each run waits until
k nodes have joined, turns away any extra nodes (they wait for a later run), and is timed from
the moment the k-th node joins until the last result arrives, as with master.py --wait-for.
Warm-up runs are not counted.

    speedup     S(k) = mean time with the baseline (first) worker count / mean time with k nodes
    efficiency  E(k) = S(k) / (k / baseline k)          (1.0 = perfect linear scaling)

A run is excluded from the summary if a node failed during it or fewer than k nodes did work.
Outputs (in --out-dir):
    runs.csv      one row per run, written as it happens
    summary.csv   one row per worker count
"""

import argparse
import csv
import os
import statistics
import sys

import master as m
from common import load_config


def load_truth(image_dir):
    path = os.path.join(image_dir, "labels.txt")
    if not os.path.exists(path):
        return None
    with open(path, newline="", encoding="utf-8") as f:
        return {row["filename"]: row["word"].strip() for row in csv.DictReader(f)}


def recall(truth, completed):
    if not truth:
        return None
    total = sum(len(w) for w in truth.values())
    matched = sum(m.lcs_length(w, completed.get(f, {}).get("text", "")) for f, w in truth.items())
    return 100 * matched / total if total else 0.0


def summarize(rows, counts):
    """Mean/stdev per worker count, then speedup and efficiency against the first count."""
    summary = []
    for k in counts:
        times = [r["time_s"] for r in rows if r["workers"] == k and r["valid"]]
        if not times:
            continue
        recalls = [r["recall"] for r in rows if r["workers"] == k and r["valid"] and r["recall"] is not None]
        summary.append({
            "workers": k,
            "runs": len(times),
            "mean_s": statistics.mean(times),
            "stdev_s": statistics.stdev(times) if len(times) > 1 else 0.0,
            "min_s": min(times),
            "max_s": max(times),
            "recall": statistics.mean(recalls) if recalls else None,
        })
    if summary:
        base = summary[0]
        for s in summary:
            s["speedup"] = base["mean_s"] / s["mean_s"]
            s["efficiency"] = s["speedup"] / (s["workers"] / base["workers"])
    return summary


def print_summary(summary):
    if not summary:
        print("No completed runs to summarize.")
        return
    print()
    print(f"{'workers':>7} {'runs':>5} {'mean (s)':>9} {'stdev':>7} {'min':>7} {'max':>7} "
          f"{'speedup':>8} {'efficiency':>10} {'recall':>7}")
    for s in summary:
        rec = f"{s['recall']:6.2f}%" if s["recall"] is not None else "    n/a"
        print(f"{s['workers']:>7} {s['runs']:>5} {s['mean_s']:>9.3f} {s['stdev_s']:>7.3f} "
              f"{s['min_s']:>7.3f} {s['max_s']:>7.3f} {s['speedup']:>7.2f}x {s['efficiency']:>9.1%} {rec:>7}")
    base = summary[0]["workers"]
    print(f"\nspeedup = mean time with {base} node(s) / mean time with k nodes; "
          f"efficiency = speedup / (k / {base})")


def write_summary(path, summary):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["workers", "runs", "mean_s", "stdev_s", "min_s", "max_s", "speedup", "efficiency",
                    "recall_pct"])
        for s in summary:
            w.writerow([s["workers"], s["runs"], f"{s['mean_s']:.4f}", f"{s['stdev_s']:.4f}",
                        f"{s['min_s']:.4f}", f"{s['max_s']:.4f}", f"{s['speedup']:.4f}",
                        f"{s['efficiency']:.4f}", "" if s["recall"] is None else f"{s['recall']:.2f}"])


def main():
    parser = argparse.ArgumentParser(description="Speedup/efficiency evaluation of the distributed OCR pipeline")
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 3],
                        help="worker node counts to test, baseline first (default: 1 2 3)")
    parser.add_argument("--runs", type=int, default=30, help="timed runs per worker count (default: 30)")
    parser.add_argument("--warmup", type=int, default=1,
                        help="untimed runs before each worker count's timed runs (default: 1)")
    parser.add_argument("--config", default="master_config.txt")
    parser.add_argument("--out-dir", default="evaluation")
    args = parser.parse_args()

    config = load_config(args.config)
    image_dir, port = config["image_dir"], int(config["port"])
    if not os.path.isdir(image_dir):
        sys.exit(f"image_dir not found: {image_dir}")
    truth = load_truth(image_dir)
    os.makedirs(args.out_dir, exist_ok=True)
    runs_path = os.path.join(args.out_dir, "runs.csv")
    summary_path = os.path.join(args.out_dir, "summary.csv")

    # Keep the master's own log quiet: show joins only on each worker count's first run,
    # and always show failures.
    verbose = {"on": True}
    def quiet_log(message):
        if verbose["on"] or "lost" in message or "reassigning" in message:
            print(f"    [master] {message}", flush=True)
    m.log = quiet_log

    total_runs = len(args.workers) * (args.warmup + args.runs)
    print(f"Evaluating {args.workers} worker node(s): {args.warmup} warm-up + {args.runs} timed "
          f"run(s) each, {total_runs} runs in all, port {port}.")
    print("Start every worker node once with:  .venv/bin/python worker.py --loop")

    rows = []
    interrupted = False
    with open(runs_path, "w", newline="", encoding="utf-8") as f:
        out = csv.writer(f)
        out.writerow(["workers", "run", "time_s", "images", "nodes_used", "node_failures",
                      "reassigned", "recall_pct", "valid"])
        for k in args.workers:
            print(f"\n=== {k} worker node(s): waiting for {k} node(s) to join "
                  f"(start more workers now if fewer are running)")
            for i in range(1, args.warmup + args.runs + 1):
                verbose["on"] = i == 1
                master = m.Master(image_dir, port, wait_for=k, max_nodes=k)
                elapsed = master.run()
                if len(master.completed) < master.total:
                    interrupted = True
                    break
                used = len({r["node"] for r in master.completed.values()})
                rec = recall(truth, master.completed)
                valid = master.failed_nodes == 0 and used == k
                warm = i <= args.warmup
                label = f"warm-up {i}" if warm else f"run {i - args.warmup:>2}/{args.runs}"
                note = "" if valid else f"  EXCLUDED: {master.failed_nodes} node failure(s), {used} node(s) did work"
                rec_text = f"  recall {rec:.2f}%" if rec is not None else ""
                print(f"  {label:<10} {elapsed:8.3f} s{rec_text}{note}", flush=True)
                if warm:
                    continue
                row = {"workers": k, "run": i - args.warmup, "time_s": elapsed, "recall": rec, "valid": valid}
                rows.append(row)
                out.writerow([k, row["run"], f"{elapsed:.4f}", len(master.completed), used,
                              master.failed_nodes, master.reassigned,
                              "" if rec is None else f"{rec:.2f}", int(valid)])
                f.flush()
            if interrupted:
                break

    summary = summarize(rows, args.workers)
    print_summary(summary)
    write_summary(summary_path, summary)
    if interrupted:
        print("\nInterrupted: the summary covers only the runs completed so far.")
    print(f"\nPer-run times: {runs_path}\nSummary:       {summary_path}")


if __name__ == "__main__":
    main()
