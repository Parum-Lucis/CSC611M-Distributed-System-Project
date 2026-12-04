"""
Checks one master run against the fault-tolerance pass criteria.

    python check_run.py --case TC1 --log logs/tc1-run1.txt --csv logs/tc1-run1.csv
                        [--baseline-recall 99.52] [--baseline-time 4.97] [--record fault_tests.csv]

Save the master's output and CSV for each run, then check them:

    py master.py --wait-for 3 --output logs\\tc1-run1.csv | Tee-Object -FilePath logs\\tc1-run1.txt
    py check_run.py --case TC1 --log logs\\tc1-run1.txt --csv logs\\tc1-run1.csv --baseline-recall 99.52

Checks for every run:
    complete     the master processed every image ("Processed N/N")
    csv          one row per dataset image: none missing, none duplicated, no unknown files
    recall       at least --baseline-recall (if given), otherwise at least 50%
    failures     "Node failures" equals what the case expects
    reassigned   "images reassigned" is 0 or more than 0, as the case expects
    per-node     no failed node had more images reassigned than its slot count
    shutdown     the master sent SHUTDOWN after processing every image

Plus case-specific checks (how failures were detected, lease expiry, double reassignment,
rejoin, probe). Exit status is 0 if every check passed, 1 otherwise. --record appends one
summary row per run to a CSV, for the report.

Cases (see "Testing fault tolerance" in README.md):
    TC0 baseline, TC1 crash, TC2 freeze, TC3 network partition, TC4 slow node (lease),
    TC5 two failures, TC6 cascading failure, TC7 all workers lost then recovery,
    TC8 rejoin mid-run, TC9 connection that is not a worker
"""

import argparse
import csv
import os
import re
import sys
from collections import Counter

from common import load_config
from master import IMAGE_EXTENSIONS, lcs_length

# failures:   expected "Node failures" count
# reassigned: "0" or ">0"
# reasons:    substrings that must each appear in some "lost:" line
# lease:      at least one image reassigned because its lease expired
# twice:      some image reassigned more than once (it was lost on two nodes in a row)
# rejoin:     a node that joined after the first failure completed at least one image
# probe:      a connection closed before registering
CASES = {
    "TC0": dict(name="baseline (no faults)", failures=0, reassigned="0"),
    "TC1": dict(name="worker crash", failures=1, reassigned=">0", reasons=["connection error"]),
    "TC2": dict(name="worker freeze", failures=1, reassigned=">0", reasons=["no heartbeat"]),
    "TC3": dict(name="network partition", failures=1, reassigned=">0", reasons=["no heartbeat"]),
    "TC4": dict(name="slow node (lease expiry)", failures=0, reassigned=">0", lease=True),
    "TC5": dict(name="two failures", failures=2, reassigned=">0"),
    "TC6": dict(name="cascading failure", failures=2, reassigned=">0", twice=True),
    "TC7": dict(name="all workers lost, then recovery", failures=3, reassigned=">0", rejoin=True),
    "TC8": dict(name="rejoin mid-run", failures=1, reassigned=">0", rejoin=True),
    "TC9": dict(name="connection that is not a worker", failures=0, reassigned="0", probe=True),
}

LINE = re.compile(r"^\[master (\d\d:\d\d:\d\d)\] (.*)$")
JOINED = re.compile(r"^(\S+) joined from \S+ with .* (\d+) slot\(s\)")
LOST = re.compile(r"^(\S+) \S+ lost: (.*)$")
REASSIGN = re.compile(r"^reassigning (\d+) image\(s\) \((.*?)\): (.*)$")
PROCESSED = re.compile(r"^Processed (\d+)/(\d+) images in ([\d.]+) s")
FAILURES = re.compile(r"^Node failures: (\d+), images reassigned: (\d+)")


def read_text(path):
    """Read a log saved by PowerShell 5.1 (Tee-Object writes UTF-16) or by any shell (UTF-8)."""
    with open(path, "rb") as f:
        raw = f.read()
    if raw.startswith((b"\xff\xfe", b"\xfe\xff")):
        return raw.decode("utf-16")
    return raw.decode("utf-8-sig", errors="replace")


def parse_log(text):
    log = {"joins": [], "lost": [], "reassigns": [], "probes": 0, "shutdown": None,
           "processed": None, "failures": None, "reassigned": None}
    for i, raw in enumerate(text.splitlines()):
        line = raw.strip()
        m = LINE.match(line)
        if m:
            msg = m.group(2)
            if j := JOINED.match(msg):
                log["joins"].append({"node": j.group(1), "slots": int(j.group(2)), "line": i})
            elif j := LOST.match(msg):
                log["lost"].append({"node": j.group(1), "reason": j.group(2), "line": i})
            elif j := REASSIGN.match(msg):
                files = [f.strip() for f in j.group(3).split(",") if f.strip()]
                log["reassigns"].append({"count": int(j.group(1)), "reason": j.group(2), "files": files})
            elif "closed before registering" in msg:
                log["probes"] += 1
            elif "sending SHUTDOWN to" in msg:
                log["shutdown"] = msg
        elif m := PROCESSED.match(line):
            log["processed"] = (int(m.group(1)), int(m.group(2)), float(m.group(3)))
        elif m := FAILURES.match(line):
            log["failures"], log["reassigned"] = int(m.group(1)), int(m.group(2))
    return log


def run_checks(case, log, rows, dataset, image_dir, baseline_recall):
    """Return (checks, recall); checks is a list of (name, passed, detail)."""
    checks = []

    def check(name, passed, detail):
        checks.append((name, bool(passed), detail))

    # complete
    p = log["processed"]
    if p is None:
        check("complete", False, "no 'Processed N/N' line in the log (did the master finish?)")
    else:
        check("complete", p[0] == p[1] == len(dataset),
              f"processed {p[0]}/{p[1]}, dataset has {len(dataset)}")

    # csv
    names = Counter(r["filename"] for r in rows)
    missing = sorted(set(dataset) - set(names))
    dupes = sorted(n for n, c in names.items() if c > 1)
    unknown = sorted(set(names) - set(dataset))
    problems = []
    for label, items in (("missing", missing), ("duplicated", dupes), ("not in the dataset", unknown)):
        if items:
            problems.append(f"{len(items)} {label} ({', '.join(items[:5])}{', ...' if len(items) > 5 else ''})")
    check("csv", not problems,
          f"{len(rows)} rows, {len(names)} unique" + ("; " + "; ".join(problems) if problems else ""))

    # recall
    recall = None
    labels = os.path.join(image_dir, "labels.txt")
    if os.path.exists(labels):
        with open(labels, newline="", encoding="utf-8") as f:
            truth = {r["filename"]: r["word"].strip() for r in csv.DictReader(f)}
        text = {r["filename"]: r["extracted_text"] for r in rows}
        total = sum(len(w) for w in truth.values())
        matched = sum(lcs_length(w, text.get(fn, "")) for fn, w in truth.items())
        recall = 100 * matched / total if total else 0.0
        if baseline_recall is not None:
            check("recall", round(recall, 2) >= baseline_recall,
                  f"{recall:.2f}% (baseline {baseline_recall:.2f}%)")
        else:
            check("recall", recall >= 50, f"{recall:.2f}% (no --baseline-recall given; checked >= 50%)")
    else:
        check("recall", True, "skipped: no labels.txt")

    # failures and reassigned
    if log["failures"] is None:
        check("failures", False, "no 'Node failures' line in the log")
        check("reassigned", False, "no 'images reassigned' line in the log")
    else:
        lost = "".join(f"\n{'':33}{l['node']}: {l['reason']}" for l in log["lost"])
        check("failures", log["failures"] == case["failures"],
              f"{log['failures']} (expected {case['failures']}){lost}")
        want = case["reassigned"]
        ok = log["reassigned"] == 0 if want == "0" else log["reassigned"] > 0
        check("reassigned", ok, f"{log['reassigned']} (expected {want})")

    # per-node: a failed node can hold at most as many images as it has slots
    slots = {j["node"]: j["slots"] for j in log["joins"]}
    over = []
    for r in log["reassigns"]:
        node = r["reason"][:-len(" failed")] if r["reason"].endswith(" failed") else None
        if node in slots and r["count"] > slots[node]:
            over.append(f"{node} had {r['count']} reassigned but only {slots[node]} slot(s)")
    summary = ", ".join(f"{r['count']} ({r['reason']})" for r in log["reassigns"]) or "none"
    check("per-node", not over, "; ".join(over) if over else f"reassignments: {summary}")

    # shutdown
    shutdown = log["shutdown"] or ""
    check("shutdown", shutdown.startswith("all images processed"), shutdown or "no SHUTDOWN line in the log")

    # case-specific
    for reason in case.get("reasons", []):
        hits = [l for l in log["lost"] if reason in l["reason"]]
        check(f"lost: {reason}", hits, f"{len(hits)} of {len(log['lost'])} lost node(s)")
    if case.get("lease"):
        lease = [r for r in log["reassigns"] if "lease" in r["reason"]]
        check("lease expiry", lease, f"{sum(r['count'] for r in lease)} image(s) reassigned by lease expiry")
    if case.get("twice"):
        seen = Counter(f for r in log["reassigns"] for f in r["files"])
        twice = sorted(f for f, c in seen.items() if c > 1)
        check("reassigned twice", twice,
              f"{len(twice)} image(s): {', '.join(twice[:5])}" if twice else
              "none: the second node never held the first one's images; use closer --fail-after values")
    if case.get("rejoin"):
        first_lost = min((l["line"] for l in log["lost"]), default=None)
        late = {j["node"] for j in log["joins"] if first_lost is not None and j["line"] > first_lost}
        did_work = Counter(r["node"] for r in rows if r["node"] in late)
        check("rejoin did work", did_work,
              ", ".join(f"{n}: {c} image(s)" for n, c in did_work.items()) or
              f"no node that joined after the first failure completed an image "
              f"(joined after it: {', '.join(sorted(late)) or 'none'})")
    if case.get("probe"):
        check("probe ignored", log["probes"] > 0, f"{log['probes']} connection(s) closed before registering")

    return checks, recall


def main():
    parser = argparse.ArgumentParser(description="Check one master run against the fault-tolerance pass criteria")
    parser.add_argument("--case", required=True, type=str.upper, choices=sorted(CASES), help="test case, TC0-TC9")
    parser.add_argument("--log", required=True, help="the master's saved output")
    parser.add_argument("--csv", default="distributed_ocr_results.csv", help="the run's results CSV")
    parser.add_argument("--config", default="master_config.txt", help="for image_dir")
    parser.add_argument("--baseline-recall", type=float, help="recall (%%) of a fault-free run, e.g. 99.52")
    parser.add_argument("--baseline-time", type=float, help="time (s) of a fault-free run, to report the overhead")
    parser.add_argument("--failures", type=int, help="override the case's expected number of node failures")
    parser.add_argument("--record", metavar="CSV", help="append a summary row to this CSV")
    args = parser.parse_args()

    case = dict(CASES[args.case])
    if args.failures is not None:
        case["failures"] = args.failures
    image_dir = load_config(args.config)["image_dir"]
    dataset = sorted(f for f in os.listdir(image_dir) if f.lower().endswith(IMAGE_EXTENSIONS))
    log = parse_log(read_text(args.log))
    with open(args.csv, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    checks, recall = run_checks(case, log, rows, dataset, image_dir, args.baseline_recall)
    passed = all(ok for _, ok, _ in checks)

    print(f"{args.case} {case['name']}  ({args.log})")
    for name, ok, detail in checks:
        print(f"  {'PASS' if ok else 'FAIL'}  {name:<24} {detail}")
    p = log["processed"]
    if p:
        extra = f" ({p[2] - args.baseline_time:+.3f} s vs baseline)" if args.baseline_time else ""
        print(f"  time {p[2]:.3f} s{extra}")
    print(f"=> {'PASS' if passed else 'FAIL'}")

    if args.record:
        new = not os.path.exists(args.record)
        with open(args.record, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            if new:
                w.writerow(["case", "log", "result", "time_s", "node_failures", "reassigned",
                            "recall_pct", "failed_checks"])
            w.writerow([args.case, args.log, "PASS" if passed else "FAIL",
                        f"{p[2]:.3f}" if p else "", log["failures"], log["reassigned"],
                        "" if recall is None else f"{recall:.2f}",
                        "; ".join(n for n, ok, _ in checks if not ok)])
    sys.exit(0 if passed else 1)


if __name__ == "__main__":
    main()
