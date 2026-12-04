# Distributed OCR Pipeline (CSC611M MCO2)

Extends the parallel OCR pipeline into a distributed system:
one **master node** and two or more **worker nodes** on separate machines
that talk only over TCP. Nodes share no memory and no storage. Instead, image bytes and OCR text
travel over the network.

| File | Role |
|---|---|
| `master.py` | Master node: owns the images, tracks task state, reassigns work from failed nodes, writes results |
| `worker.py` | Worker node: runs `n_workers` OCR processes (preprocessing + Tesseract inference) |
| `common.py` | Config loader and the length-prefixed JSON wire protocol |
| `check_run.py` | Checks a saved master run against the fault-tolerance pass criteria (test cases TC0-TC9) |
| `fault_suite.py` | Runs all fault-tolerance test cases end to end over SSH and checks each run |
| `evaluate.py` | Runs the master repeatedly with 1, 2, 3 workers and reports speedup and efficiency |
| `master_config.txt` / `worker_config.txt` | Startup configuration |
| `deploy/` | Proxmox deployment guide and setup scripts for the master and worker VMs |

## Architecture

```
Your PC (Windows)                       Course servers (internal network 10.20.201.0/24)

┌────────────────────────┐
│ MASTER  py master.py   │
│ port 5000              │                                               ┌────────────────────────┐
│                        │            ┌────────────────────────┐         │ server1 · 10.20.201.52 │
│ dataset: 100 images,   │            │ server0 · 10.20.201.51 │◄── TCP ─┤ WORKER  worker.py      │
│ stored only here       │            │                        │         │   n_workers processes  │
│                        │            │ RELAY  sshd, port 5000 │         └────────────────────────┘
│ pending → in progress  │            │   forwards each worker │
│         → completed    │ SSH tunnel │   connection through   │
│ (one lock guards all)  │◄══════════►│   the tunnel to the PC │
│                        │opened by PC│                        │
│ threads: accept,       │ port 20307 │ WORKER  worker.py      │         ┌────────────────────────┐
│   monitor, 1 per node  │            │   n_workers processes  │         │ server2 · 10.20.201.53 │
│                        │            │   (uses its own relay) │◄── TCP ─┤ WORKER  worker.py      │
│ writes the CSV, prints │            └────────────────────────┘         │   n_workers processes  │
│ time and recall        │                                               └────────────────────────┘
└────────────────────────┘

Every worker connects to master_host=10.20.201.51, master_port=5000 (server0's relay port).

worker → master   HELLO (join; slots = 2 × n_workers) · RESULT (OCR text) · HEARTBEAT every 2 s
master → worker   WELCOME · TASK (one image's bytes) · SHUTDOWN (all images done)
```

**Deployment.** The master runs on a Windows PC and the workers on the three course servers.
The servers can't open connections to the PC, which is behind a home router, so the PC opens
an SSH tunnel to server0 (`ssh -R 0.0.0.0:5000:127.0.0.1:5000`). server0's SSH server then
listens on port 5000 of the internal network and passes each worker's connection through the
tunnel to the master. server0 also runs a worker of its own. The relay only forwards bytes:
the master still does all the scheduling, and the dataset exists only on the PC.

**Master.** Lists the images in `image_dir` and puts them all in *pending*. For every worker
node that connects, it starts a handler thread. Each node advertises a number of *slots*
(`2 × n_workers`: one image being processed plus one queued per process). 
The master sends an image — its raw file bytes, base64 in JSON — whenever a node has a free slot, 
moving it to *in progress*. Each `RESULT` moves an image to *completed* and frees a slot. 
When all images are completed, the master sends `SHUTDOWN` to every node, 
writes `distributed_ocr_results.csv`, prints the timing, the per-node split and the character recall 
(if `labels.txt` is in `image_dir`), and exits.

**Worker node.** Connects to the master (retrying while the master starts), starts
`n_workers` processes with `multiprocessing`, and runs three threads: one receives tasks
into a local queue, one forwards results back, one sends a heartbeat every 2 s. Each process
does the same core pipeline: flatten transparency → grayscale → autocontrast → median filter →
Tesseract → keep letters only.

### Fault tolerance

A node is declared failed, and its in-progress images go back to the **front** of pending
to be sent to the remaining nodes, when:

1. **its connection drops** (crash, killed process, closed socket) — detected immediately;
2. **it goes silent** for 10 s (`HEARTBEAT_TIMEOUT`) — catches hung machines and network
   partitions where the socket stays open;
3. **it holds one image longer than 60 s** (`TASK_LEASE`) — catches a stuck OCR process on an
   otherwise healthy node (only that image is reassigned).

If a slow node's result arrives after its image was already reassigned, the first result
wins and the duplicate is ignored, to ensure every image appears exactly once in the output. New
nodes may join at any time, including mid-run. If every worker node dies, the master keeps
waiting until a new one connects.

### Protocol

Each message is `[4-byte big-endian length][UTF-8 JSON]` (see `common.py`). JSON is used
because unpickling network data can execute arbitrary code.

| Direction | Message | Fields |
|---|---|---|
| worker → master | `HELLO` | `node`, `n_workers`, `slots` |
| worker → master | `RESULT` | `filename`, `text`, `proc_ms`, `pid` |
| worker → master | `HEARTBEAT` | — |
| master → worker | `WELCOME` | `node_id` |
| master → worker | `TASK` | `filename`, `data` (base64 image bytes) |
| master → worker | `SHUTDOWN` | — |

Only the Python standard library is used for networking, concurrency and synchronization
(`socket`, `threading`, `multiprocessing`, `json`). Pillow and pytesseract are used for
image preprocessing and OCR on the workers; the master needs nothing outside the standard
library.

**Master machine** — holds the dataset. `master_config.txt`:
```
image_dir=dataset/dataset
port=5000
```
```
python master.py
```
Allow inbound TCP on the port (e.g. Windows Firewall). This isn't needed when the workers
come in through the SSH tunnel, because the tunnel delivers their connections locally.

**Each worker machine** — needs only `worker.py`, `common.py` and `worker_config.txt`
(no dataset). Point `master_host` at the master's IP:
```
master_host=10.0.0.1
master_port=5000
n_workers=2
```
```
python worker.py
```
Workers can start before or after the master; they retry for about a minute.
Add `--wait-for N` to the master to hold all images until N workers have joined, so they
all start at the same moment and the reported time starts then.

## Testing fault tolerance

`worker.py` can simulate a failure after sending N results:

```
python worker.py --fail-after 10 --fail-mode crash    # process dies, connection drops
python worker.py --fail-after 10 --fail-mode freeze   # stays connected but goes silent
python worker.py --delay 10                           # working includes a sleep so that you can manually disconnect machines
```

Example with one crashing node (local run, 100 images, 2 nodes × 2 processes):

```
[master] node#2 127.0.0.1:63836 lost: connection error: [WinError 10054] ...
[master] reassigning 4 image(s) (node#2 failed): img0023.png, img0024.png, img0027.png, img0028.png
[master] all images processed; sending SHUTDOWN to 1 node(s)

Processed 100/100 images in 6.293 s
Node failures: 1, images reassigned: 4
Character recall: 832/838 = 99.28%
Exact word matches: 92/100
```

In `freeze` mode, the master logs `lost: no heartbeat for 10s` and reassigns the same way.
To break a node by hand instead (Ctrl+C, or disconnecting a VM's network), add `--delay 1`
to the workers. Each image then takes an extra second, so a run lasts long enough.

### Test cases and pass criteria

`check_run.py` checks a finished run against fixed pass criteria, so each test is judged the
same way every time. Save the master's output and CSV for every run, then check them:

```
mkdir logs
py master.py --wait-for 3 --output logs\tc1-run1.csv | Tee-Object -FilePath logs\tc1-run1.txt
py check_run.py --case TC1 --log logs\tc1-run1.txt --csv logs\tc1-run1.csv --baseline-recall 99.52 --record fault_tests.csv
```

Every run must: process all images; produce a CSV with each dataset image exactly once; match
the fault-free recall (`--baseline-recall`); report the expected number of node failures and
reassigned images; reassign no more images per failed node than its slots; and end with
SHUTDOWN. It exits with 1 if any check fails, and `--record` adds one row per run to a CSV
for the report. Run TC0 first to get the baseline recall and time.

| Case | What fails | How (on a worker unless noted) | Extra check |
|---|---|---|---|
| TC0 | nothing (baseline) | normal run | 0 failures, 0 reassigned |
| TC1 | worker crash | `--fail-after 15 --fail-mode crash`, or `pkill -9 -f worker.py` mid-run | lost by `connection error` |
| TC2 | worker hangs | `--fail-mode freeze`, or `kill -STOP $(pgrep -of worker.py)` (then `kill -CONT`) | lost by `no heartbeat` (about 10 s) |
| TC3 | network partition | `sudo iptables -I OUTPUT -p tcp -d 10.20.201.51 --dport 5000 -j DROP` on server1 or server2; remove with `-D` | lost by `no heartbeat` |
| TC4 | slow node | `--delay 70` on one worker (it keeps sending heartbeats) | 0 failures, images reassigned by lease expiry (60 s) |
| TC5 | two workers | `--fail-after 10 --fail-mode crash` on one, `--fail-after 25 --fail-mode freeze` on another | 2 failures |
| TC6 | cascading | master `--wait-for 2`; start two workers with `--delay 0.2`, one `--fail-after 10` and one `--fail-after 13`; start a third worker after both fail | some image reassigned twice |
| TC7 | all workers | crash every worker mid-run, wait about 20 s, start one again | 3 failures; the new node finishes the run |
| TC8 | rejoin | crash one worker, then restart it while the run continues | the rejoined node completes images |
| TC9 | not a worker | `nc -z 10.20.201.51 5000` from a worker during a run | connection closed before registering, 0 failures |

Repeat each case (for example 5 times) and vary when the failure happens (`--fail-after` 1,
15 and 30), since a failure at the start or end of a run takes different code paths. Workers
that are restarted for TC6 to TC8 rejoin with a new node id. Stopping the master, or the SSH
tunnel or sshd on server0, cuts off every node: worker failures are handled, master and
relay failures are not.

### Automating the test cases

`fault_suite.py` runs the whole table above from your PC. For every run, it:

1. starts the master;
2. starts each worker over SSH with that case's flags;
3. breaks workers at the right moment (kill, freeze, firewall rule, probe, restart);
4. waits for the master to finish, then stops any leftover workers;
5. checks the run with `check_run.py`.

The baseline recall and time come from TC0, which always runs first.

**One-time setup: SSH logins without a password prompt.** Add these host names to
`C:\Users\<you>\.ssh\config` (server1 and server2 are reached through server0):

```
Host ocr0
    HostName 103.231.240.136
    Port 20307
    User usr
Host ocr1
    HostName 10.20.201.52
    User usr
    ProxyJump ocr0
Host ocr2
    HostName 10.20.201.53
    User usr
    ProxyJump ocr0
```

Then create a key and copy it to each server. You type each server's password one last time:

```powershell
ssh-keygen -t ed25519
type $env:USERPROFILE\.ssh\id_ed25519.pub | ssh ocr0 "mkdir -p ~/.ssh && cat >> ~/.ssh/authorized_keys"
type $env:USERPROFILE\.ssh\id_ed25519.pub | ssh ocr1 "mkdir -p ~/.ssh && cat >> ~/.ssh/authorized_keys"
type $env:USERPROFILE\.ssh\id_ed25519.pub | ssh ocr2 "mkdir -p ~/.ssh && cat >> ~/.ssh/authorized_keys"
```

`ssh ocr1 hostname` should now print the host name without asking for a password. The tunnel
can use the short name too: `ssh -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 -R 0.0.0.0:5000:127.0.0.1:5000 ocr0`.

**Running it** (from the project folder, with the tunnel open and no master running):

```powershell
py fault_suite.py                          # all cases, 5 runs each
py fault_suite.py --cases TC0 TC1 --runs 3  # some cases only
```

It prints PASS or FAIL for each run, with the reason for any FAIL, and a summary at the end.
Everything is saved in `fault_tests/`: one row per run in `fault_tests.csv`, and in `logs/` the
master's output, results CSV and check report plus every worker's output for each run. Ctrl+C
stops the suite and the workers.

- The hosts have fixed roles: `ocr0` survives or is restarted, `ocr1` fails, `ocr2` is the
  second failure. Change the names with `--hosts`.
- TC1 and TC2 cycle `--fail-after` through 1, 10 and 20 across runs.
- TC3 needs `sudo` without a password prompt on `ocr1` (for `iptables`). Otherwise the suite
  skips it, and you run TC3 by hand.
- All cases with 5 runs each take about 20 to 25 minutes; TC4 alone takes about 1 minute per run
  because of the 60 s lease.

## Evaluation (speedup and efficiency)

`evaluate.py` runs the master repeatedly with 1, 2 and 3 worker nodes (by default 30 timed
runs each, after 1 untimed warm-up run) and reports the mean time, speedup and efficiency.
Run it on the master machine instead of `master.py`:
```
py evaluate.py                                   # python3 evaluate.py on Linux
py evaluate.py --workers 1 2 3 --runs 30 --warmup 1
```
Start every worker node once with `--loop`, so it rejoins after each run:
```
.venv/bin/python worker.py --loop
```
All workers can be running from the start. For each worker count k, the master waits until k
nodes have joined and turns the others away; they rejoin for a later run. When the evaluation
ends, stop the workers with Ctrl+C.

- **Time** of a run: from the moment the k-th node joins until the last result arrives.
- **Speedup** S(k) = mean time with 1 node / mean time with k nodes.
- **Efficiency** E(k) = S(k) / k (100% = perfect linear scaling).
- Runs where a node failed, or where fewer than k nodes did work, are left out of the summary.
- Output: `evaluation/runs.csv` (every run, written as it happens) and `evaluation/summary.csv`.

With fewer than 3 nodes, whichever workers reconnect first do the run. If your worker machines
differ in speed, start only k workers for each worker count instead (e.g. `--workers 1`, then
`--workers 2`, ...); speedup is then relative to the first count in each call.

## Output

`distributed_ocr_results.csv` — `id, filename, extracted_text, processing_time (ms), node, pid`,
with `id` in completion order. On the provided 100-image dataset, the pipeline recognizes
99.28% of ground-truth characters (well above the 50% requirement).
