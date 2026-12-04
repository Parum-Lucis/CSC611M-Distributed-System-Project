"""
Runs the fault-tolerance test cases end to end and checks every run with check_run.py.

    python fault_suite.py [--cases TC0 TC1 ...] [--runs 5] [--hosts ocr0 ocr1 ocr2]
                          [--master-ip 10.20.201.51] [--remote-dir ~/ocr] [--out-dir fault_tests]

Run it on the master machine, from the project folder, with the SSH tunnel open. For every
run it starts master.py here, starts each worker over SSH with that case's flags, breaks
workers at the right moment (kill, freeze, firewall rule, probe, restart), waits for the
master to finish, cleans up the workers, and checks the run with check_run.py.

Needs SSH logins that work without a password prompt (SSH keys), under the names given in
--hosts (see "Automating the test cases" in README.md). The three hosts play fixed roles:
the first is the one that survives or is restarted, the second is the one that fails in
single-failure cases, the third fails in two-failure cases. TC3 also needs `sudo` without a
password prompt on the second host (for iptables); it is skipped otherwise.

Output (in --out-dir):
    logs/<case>-run<N>.txt / .csv        the master's output and results
    logs/<case>-run<N>-<host>.txt        each worker's output
    logs/<case>-run<N>-check.txt         check_run.py's report
    fault_tests.csv                      one row per run (from check_run.py --record)
"""

import argparse
import os
import re
import shlex
import socket
import statistics
import subprocess
import sys
import threading
import time

from common import load_config

HERE = os.path.dirname(os.path.abspath(__file__))
ALL_CASES = [f"TC{i}" for i in range(10)]
FAIL_POINTS = [1, 10, 20]          # --fail-after per run, cycled: early, middle, late
SLOW = "--delay 1"                 # cases broken from outside need a run that lasts a while


class MasterRun:
    """master.py in a subprocess, with its output saved to a file and watched for events."""

    def __init__(self, args, log_path):
        env = dict(os.environ, PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8")
        self.proc = subprocess.Popen([sys.executable, "master.py"] + args, cwd=HERE, env=env,
                                     stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, text=True, encoding="utf-8",
                                     errors="replace")
        self.cond = threading.Condition()
        self.listening = self.started = self.done = False
        self.lost = 0
        self.recall = self.elapsed = None
        self.log = open(log_path, "w", encoding="utf-8")
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.proc.stdout:
            self.log.write(line)
            self.log.flush()
            with self.cond:
                if "listening on port" in line:
                    self.listening = True
                elif "starting the run" in line:
                    self.started = True
                elif " lost: " in line:
                    self.lost += 1
                elif m := re.match(r"Processed \d+/\d+ images in ([\d.]+) s", line):
                    self.elapsed = float(m.group(1))
                elif m := re.match(r"Character recall: .* = ([\d.]+)%", line):
                    self.recall = float(m.group(1))
                self.cond.notify_all()
        self.proc.wait()
        self.log.close()
        with self.cond:
            self.done = True
            self.cond.notify_all()

    def wait(self, condition, timeout):
        """Wait until condition(self) holds; False on timeout or if the master exited first."""
        with self.cond:
            self.cond.wait_for(lambda: condition(self) or self.done, timeout)
            return condition(self)

    def stop(self):
        if self.proc.poll() is None:
            self.proc.terminate()
        self.wait(lambda m: m.done, 10)


class Hosts:
    """Runs commands on the worker machines over SSH."""

    def __init__(self, names, ssh, remote_dir):
        self.names = names
        self.ssh = shlex.split(ssh, posix=os.name != "nt")
        self.remote_dir = remote_dir
        self.workers = []                         # (host, Popen, log file) of this run

    def command(self, host, remote_command):
        return self.ssh + ["-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-T", host, remote_command]

    def run(self, i, remote_command, timeout=40):
        host = self.names[i]
        try:
            return subprocess.run(self.command(host, remote_command), stdin=subprocess.DEVNULL,
                                  capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            return subprocess.CompletedProcess([], 255, "", f"timed out after {timeout}s")

    def start_worker(self, i, flags, log_path):
        host = self.names[i]
        out = open(log_path, "w", encoding="utf-8")
        cmd = f"cd {self.remote_dir} && exec .venv/bin/python worker.py {flags}".strip()
        proc = subprocess.Popen(self.command(host, cmd), stdin=subprocess.DEVNULL, stdout=out,
                                stderr=subprocess.STDOUT)
        self.workers.append((host, proc, out))

    def kill_workers(self, indexes=None):
        """kill -9 every worker.py process on these hosts (all by default), in parallel."""
        # [.] keeps the pattern from matching the shell that runs pkill itself.
        indexes = range(len(self.names)) if indexes is None else indexes
        threads = [threading.Thread(target=self.run, args=(i, "pkill -9 -f 'worker[.]py'; true"))
                   for i in indexes]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    def reap(self):
        for _, proc, out in self.workers:
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
            out.close()
        self.workers = []


class Run:
    """One run of one case: what the actions need."""

    def __init__(self, case, number, hosts, master, log_base, args):
        self.case, self.number, self.hosts, self.master = case, number, hosts, master
        self.log_base, self.args = log_base, args
        self.starts = {}

    def start(self, i, flags=""):
        self.starts[i] = self.starts.get(i, 0) + 1
        suffix = "" if self.starts[i] == 1 else f"-{self.starts[i]}"
        self.hosts.start_worker(i, flags, f"{self.log_base}-{self.hosts.names[i]}{suffix}.txt")

    def after_start(self, seconds):
        time.sleep(seconds)
        if self.master.done:
            raise RuntimeError(f"the run finished within {seconds}s, before the failure could be injected")

    def wait_lost(self, count, timeout=60):
        if not self.master.wait(lambda m: m.lost >= count, timeout):
            raise RuntimeError(f"the master did not report {count} lost node(s) within {timeout}s")

    def remote(self, i, command):
        result = self.hosts.run(i, command)
        if result.returncode != 0:
            raise RuntimeError(f"{self.hosts.names[i]}: '{command}' failed: {result.stderr.strip()}")


# Case plans: which workers start with which flags, what happens during the run, and
# how long the run may take. Host 0 survives or restarts, host 1 fails, host 2 fails second.

def partition_rule(args, op):
    return f"sudo -n iptables {op} OUTPUT -p tcp -d {args.master_ip} --dport {args.port} -j DROP"


def plan(case, number, args):
    fa = FAIL_POINTS[(number - 1) % len(FAIL_POINTS)]
    p = {"wait_for": 3, "workers": {0: "", 1: "", 2: ""}, "action": None, "timeout": 120, "cleanup": None}

    if case == "TC1":
        p["workers"][1] = f"--fail-after {fa} --fail-mode crash"
    elif case == "TC2":
        p["workers"][1] = f"--fail-after {fa} --fail-mode freeze"
    elif case == "TC3":
        p["workers"] = {0: SLOW, 1: SLOW, 2: SLOW}
        def action(run):
            run.after_start(3)
            run.remote(1, partition_rule(args, "-I"))
        p["action"] = action
        p["cleanup"] = lambda hosts: hosts.run(1, partition_rule(args, "-D"))
    elif case == "TC4":
        p["workers"][1] = "--delay 70"
        p["timeout"] = 240
    elif case == "TC5":
        p["workers"][1] = "--fail-after 10 --fail-mode crash"
        p["workers"][2] = "--fail-after 20 --fail-mode freeze"
    elif case == "TC6":
        p["wait_for"] = 2
        p["workers"] = {1: "--delay 0.2 --fail-after 10", 2: "--delay 0.2 --fail-after 13"}
        def action(run):
            run.wait_lost(2, 120)
            run.start(0)
        p["action"] = action
        p["timeout"] = 180
    elif case == "TC7":
        p["workers"] = {0: SLOW, 1: SLOW, 2: SLOW}
        def action(run):
            run.after_start(4)
            run.hosts.kill_workers()
            run.wait_lost(3)
            run.start(0)
        p["action"] = action
    elif case == "TC8":
        p["workers"] = {0: SLOW, 1: SLOW, 2: SLOW}
        def action(run):
            run.after_start(4)
            run.hosts.kill_workers([1])
            run.wait_lost(1)
            run.start(1, SLOW)
        p["action"] = action
    elif case == "TC9":
        p["workers"] = {0: SLOW, 1: SLOW, 2: SLOW}
        def action(run):
            run.after_start(3)
            run.remote(1, f"nc -z -w 3 {args.master_ip} {args.port}")
        p["action"] = action
    return p


def preflight(args, hosts, cases):
    try:
        probe = socket.socket()
        probe.bind(("0.0.0.0", args.port))
        probe.close()
    except OSError:
        sys.exit(f"port {args.port} is in use here: stop any running master.py first")

    print("Checking SSH access to the worker hosts ...")
    for i, name in enumerate(hosts.names):
        r = hosts.run(i, f"cd {args.remote_dir} && test -x .venv/bin/python && test -f worker.py && echo ok")
        if "ok" not in r.stdout:
            sys.exit(f"  {name}: cannot run the worker over SSH ({(r.stderr or r.stdout).strip()})\n"
                     "  Set up SSH keys and host names first (README.md, 'Automating the test cases').")
        print(f"  {name}: ok")
    hosts.kill_workers()                          # leftovers from earlier runs

    if "TC3" in cases:
        r = hosts.run(1, "sudo -n iptables -L OUTPUT -n >/dev/null && echo ok")
        if "ok" not in r.stdout:
            print(f"  TC3 skipped: {hosts.names[1]} needs sudo without a password prompt for iptables. "
                  "Run TC3 by hand instead.")
            cases.remove("TC3")


def check(args, case, log_base, baseline_recall, baseline_time):
    cmd = [sys.executable, "check_run.py", "--case", case, "--config", args.config,
           "--log", log_base + ".txt", "--csv", log_base + ".csv",
           "--record", os.path.join(args.out_dir, "fault_tests.csv")]
    if baseline_recall is not None:
        cmd += ["--baseline-recall", f"{baseline_recall:.2f}"]
    if baseline_time is not None:
        cmd += ["--baseline-time", f"{baseline_time:.3f}"]
    r = subprocess.run(cmd, cwd=HERE, capture_output=True, text=True)
    with open(log_base + "-check.txt", "w", encoding="utf-8") as f:
        f.write(r.stdout + r.stderr)
    return r.returncode == 0, [l for l in r.stdout.splitlines() if l.strip().startswith("FAIL")]


def run_once(args, hosts, case, number, log_base):
    """Returns (problem or None, master). problem is set if the run could not be carried out."""
    p = plan(case, number, args)
    master_args = ["--config", args.config, "--wait-for", str(p["wait_for"]), "--output", log_base + ".csv"]
    master = MasterRun(master_args, log_base + ".txt")
    run = Run(case, number, hosts, master, log_base, args)
    problem = None
    try:
        if not master.wait(lambda m: m.listening, 15):
            raise RuntimeError("the master did not start listening")
        for i, flags in p["workers"].items():
            run.start(i, flags)
        if not master.wait(lambda m: m.started, 90):
            raise RuntimeError(f"fewer than {p['wait_for']} workers joined within 90 s")
        if p["action"]:
            p["action"](run)
        if not master.wait(lambda m: m.done, p["timeout"]):
            raise RuntimeError(f"the run did not finish within {p['timeout']} s")
    except RuntimeError as e:
        problem = str(e)
    finally:
        master.stop()
        if p["cleanup"]:
            p["cleanup"](hosts)
        hosts.kill_workers()
        hosts.reap()
    return problem, master


def main():
    parser = argparse.ArgumentParser(description="Run the fault-tolerance test cases end to end")
    parser.add_argument("--cases", nargs="+", type=str.upper, default=ALL_CASES, choices=ALL_CASES,
                        metavar="TC", help="cases to run (default: all, TC0 to TC9)")
    parser.add_argument("--runs", type=int, default=5, help="runs per case (default: 5)")
    parser.add_argument("--hosts", nargs=3, default=["ocr0", "ocr1", "ocr2"], metavar="HOST",
                        help="SSH names of the three worker machines (default: ocr0 ocr1 ocr2)")
    parser.add_argument("--master-ip", default="10.20.201.51",
                        help="master_host the workers use (for TC3 and TC9; default: 10.20.201.51)")
    parser.add_argument("--remote-dir", default="~/ocr", help="project folder on the workers (default: ~/ocr)")
    parser.add_argument("--ssh", default="ssh", help="SSH command (default: ssh)")
    parser.add_argument("--config", default="master_config.txt")
    parser.add_argument("--out-dir", default="fault_tests")
    parser.add_argument("--baseline-recall", type=float,
                        help="fault-free recall in %% (default: taken from the first TC0 run)")
    args = parser.parse_args()
    args.port = int(load_config(args.config)["port"])

    cases = sorted(set(args.cases), key=ALL_CASES.index)        # TC0 first: it sets the baseline
    hosts = Hosts(args.hosts, args.ssh, args.remote_dir)
    os.makedirs(os.path.join(args.out_dir, "logs"), exist_ok=True)
    preflight(args, hosts, cases)

    baseline_recall, baseline_times = args.baseline_recall, []
    results = {c: [] for c in cases}
    print(f"\nRunning {', '.join(cases)}: {args.runs} run(s) each. Logs in {args.out_dir}{os.sep}logs")
    try:
        for case in cases:
            for n in range(1, args.runs + 1):
                log_base = os.path.join(args.out_dir, "logs", f"{case.lower()}-run{n}")
                print(f"{case} run {n}/{args.runs} ... ", end="", flush=True)
                problem, master = run_once(args, hosts, case, n, log_base)
                if case == "TC0" and not problem:
                    if baseline_recall is None:
                        baseline_recall = master.recall
                    if master.elapsed is not None:
                        baseline_times.append(master.elapsed)
                baseline_time = statistics.mean(baseline_times) if baseline_times and case != "TC0" else None
                passed, fails = check(args, case, log_base, baseline_recall, baseline_time)
                passed = passed and not problem
                results[case].append(passed)
                took = f"{master.elapsed:.1f} s" if master.elapsed is not None else "unfinished"
                print(f"{'PASS' if passed else 'FAIL'} ({took})")
                if problem:
                    print(f"    run problem: {problem}")
                for line in fails:
                    print(f"    {line.strip()}")
                time.sleep(2)                     # let the relay drop the old connections
    except KeyboardInterrupt:
        print("\ninterrupted: stopping workers")
        hosts.kill_workers()

    print(f"\n{'case':<6}{'passed':>8}")
    for case in cases:
        if results[case]:
            print(f"{case:<6}{sum(results[case]):>4}/{len(results[case])}")
    print(f"\nPer-run results: {os.path.join(args.out_dir, 'fault_tests.csv')}")
    sys.exit(0 if all(all(r) for r in results.values() if r) else 1)


if __name__ == "__main__":
    main()
