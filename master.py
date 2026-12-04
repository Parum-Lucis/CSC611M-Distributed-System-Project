"""
Master node of the distributed OCR pipeline.

    python master.py [--config master_config.txt] [--output distributed_ocr_results.csv]
                     [--wait-for N]

--wait-for N holds every image until N worker nodes have joined, so they all start working
at the same moment, and the reported time starts then instead of when the master started.

The master owns the images. It reads master_config.txt (image_dir, port), listens for worker
nodes, sends each image's bytes over TCP, and collects the OCR text that comes back.

Three states, all guarded by one lock:
    pending      waiting to be sent (a deque; reassigned images go to the front)
    in progress  sent to a node, result not back yet (filename -> node id and lease deadline)
    completed    result received (filename -> result)

A node is declared failed when
1. its connection drops,
2. when it is silent for HEARTBEAT_TIMEOUT seconds,
3. or when it holds an image longer than TASK_LEASE seconds.

Its unfinished images go back to pending and are handed to the remaining nodes. When every image is completed the
master sends SHUTDOWN to all nodes, writes the CSV and exits.
"""

import argparse
import base64
import csv
import os
import socket
import sys
import threading
import time
from collections import deque

from common import (HEARTBEAT_TIMEOUT, TASK_LEASE, enable_keepalive, load_config, recv_msg,
                    send_msg)

IMAGE_EXTENSIONS = (".png", ".jpg", ".jpeg", ".bmp", ".tif", ".tiff")


def log(message):
    print(f"[master {time.strftime('%H:%M:%S')}] {message}", flush=True)


class Node:
    def __init__(self, node_id, sock, addr):
        self.id = node_id
        self.sock = sock
        self.addr = addr
        self.name = f"node{node_id}"
        self.slots = 0               # how many more images this node can accept right now
        self.alive = True
        self.registered = False
        self.send_lock = threading.Lock()

    def send(self, msg):
        with self.send_lock:
            send_msg(self.sock, msg)


class Master:
    def __init__(self, image_dir, port, wait_for=0, max_nodes=None):
        self.image_dir = image_dir
        self.port = port

        files = sorted(f for f in os.listdir(image_dir) if f.lower().endswith(IMAGE_EXTENSIONS))
        self.total = len(files)

        self.lock = threading.Lock()
        self.pending = deque(files)
        self.in_progress = {}        # filename -> (node_id, lease deadline)
        self.completed = {}          # filename -> result dict
        self.nodes = {}              # node_id -> Node (live nodes only)
        self.next_node_id = 1
        self.reassigned = 0
        self.failed_nodes = 0
        self.all_done = threading.Event()
        self.wait_for = wait_for     # hold all images until this many nodes have joined
        self.started = wait_for <= 0
        self.max_nodes = max_nodes   # turn away extra nodes (evaluate.py); None = no limit

        self.server = None
        self.start_time = None

    # scheduling

    def _assign_locked(self):
        """to Pair pending images with free node slots. Caller holds self.lock. """
        assignments = []
        if not self.started:
            return assignments                # still waiting for --wait-for nodes
        while self.pending:
            candidates = [n for n in self.nodes.values() if n.registered and n.slots > 0]
            if not candidates:
                break
            node = max(candidates, key=lambda n: n.slots)        # least-loaded node first
            filename = self.pending.popleft()
            node.slots -= 1
            self.in_progress[filename] = (node.id, time.monotonic() + TASK_LEASE)
            assignments.append((node, filename))
        return assignments

    def _send_tasks(self, assignments):
        for node, filename in assignments:
            with open(os.path.join(self.image_dir, filename), "rb") as f:
                data = base64.b64encode(f.read()).decode("ascii")
            try:
                node.send({"type": "TASK", "filename": filename, "data": data})
            except OSError as e:
                self.fail_node(node, f"send failed: {e}")

    def dispatch(self):
        with self.lock:
            assignments = self._assign_locked()
        self._send_tasks(assignments)

    def _requeue_locked(self, filenames, reason):
        # Front of the queue: these images have already waited the longest.
        for filename in reversed(filenames):
            del self.in_progress[filename]
            self.pending.appendleft(filename)
        self.reassigned += len(filenames)
        if filenames:
            log(f"reassigning {len(filenames)} image(s) ({reason}): {', '.join(sorted(filenames))}")

    def fail_node(self, node, reason):
        """Drop a node and return its unfinished images to pending. Safe to call twice."""
        with self.lock:
            if not node.alive:
                return
            node.alive = False
            self.nodes.pop(node.id, None)
            if not self.all_done.is_set():
                if node.registered:
                    self.failed_nodes += 1
                    log(f"{node.name} {node.addr} lost: {reason}")
                    orphaned = [f for f, (nid, _) in self.in_progress.items() if nid == node.id]
                    self._requeue_locked(orphaned, f"{node.name} failed")
                else:
                    # Never sent HELLO (e.g. a port reachability check): not a worker node, and it was never given any images.
                    log(f"connection from {node.addr} closed before registering")
            assignments = self._assign_locked()
        try:
            node.sock.close()
        except OSError:
            pass
        self._send_tasks(assignments)

    # per-node thread

    def handle_node(self, node):
        try:
            while not self.all_done.is_set():
                msg = recv_msg(node.sock)        # times out after HEARTBEAT_TIMEOUT of silence
                kind = msg.get("type")

                if kind == "HELLO":
                    with self.lock:
                        joined = sum(n.registered for n in self.nodes.values())
                        full = self.max_nodes is not None and joined >= self.max_nodes
                        if full:
                            node.alive = False
                            self.nodes.pop(node.id, None)
                        else:
                            node.name = f"{msg.get('node', 'node')}#{node.id}"
                            node.slots = max(1, int(msg.get("slots", 1)))
                            node.registered = True
                            live = len(self.nodes)
                            joined += 1
                            starting = not self.started and joined >= self.wait_for
                            if starting:
                                self.started = True
                                self.start_time = time.perf_counter()
                    if full:                     # already at max_nodes: this node sits out the run
                        node.sock.close()
                        return
                    log(f"{node.name} joined from {node.addr} with {msg.get('n_workers')} "
                        f"worker process(es), {node.slots} slot(s) [{live} node(s) connected]")
                    if starting:
                        log(f"{joined} node(s) joined; starting the run on all of them now")
                    elif not self.started:
                        log(f"waiting for {self.wait_for - joined} more node(s) before starting")
                    node.send({"type": "WELCOME", "node_id": node.id})
                    self.dispatch()

                elif kind == "RESULT":
                    self.record_result(node, msg)
                    self.dispatch()

                elif kind == "HEARTBEAT":
                    pass                         # receiving anything resets the socket timeout

                else:
                    log(f"{node.name}: ignoring unknown message {kind!r}")

        except socket.timeout:
            self.fail_node(node, f"no heartbeat for {HEARTBEAT_TIMEOUT:.0f}s")
        except (OSError, ValueError) as e:       # ConnectionError is an OSError; ValueError = bad JSON
            self.fail_node(node, f"connection error: {e}")

    def record_result(self, node, msg):
        filename = msg["filename"]
        with self.lock:
            node.slots += 1                      # the node freed a slot either way
            if filename in self.completed or (filename not in self.in_progress and filename not in self.pending):
                return                           # duplicate from a reassigned image; first one wins
            if filename in self.in_progress:
                del self.in_progress[filename]
            else:
                self.pending.remove(filename)    # requeued but not yet resent
            self.completed[filename] = {
                "id": len(self.completed),
                "filename": filename,
                "text": msg.get("text", ""),
                "proc_ms": msg.get("proc_ms", 0.0),
                "node": node.name,
                "pid": msg.get("pid"),
            }
            done = len(self.completed) == self.total
        if done:
            self.all_done.set()

    # background threads

    def accept_loop(self):
        while not self.all_done.is_set():
            try:
                sock, addr = self.server.accept()
            except OSError:
                break                            # listening socket closed at shutdown
            sock.settimeout(HEARTBEAT_TIMEOUT)
            enable_keepalive(sock)
            with self.lock:
                node = Node(self.next_node_id, sock, f"{addr[0]}:{addr[1]}")
                self.next_node_id += 1
                self.nodes[node.id] = node
            threading.Thread(target=self.handle_node, args=(node,), daemon=True).start()

    def monitor_loop(self):
        """to Reclaim images whose lease expired and print progress every few seconds."""
        last_report = 0.0
        while not self.all_done.wait(1.0):
            now = time.monotonic()
            with self.lock:
                expired = [f for f, (_, deadline) in self.in_progress.items() if deadline < now]
                self._requeue_locked(expired, f"lease of {TASK_LEASE:.0f}s expired")
                assignments = self._assign_locked()
                status = self.status_line()
            self._send_tasks(assignments)
            if now - last_report >= 5:
                log(status)
                last_report = now

    def status_line(self):
        waiting = "" if self.started else f"waiting for {self.wait_for} node(s) to join; "
        return (f"{waiting}pending={len(self.pending)} in_progress={len(self.in_progress)} "
                f"completed={len(self.completed)}/{self.total} nodes={len(self.nodes)}")

    # main

    def run(self):
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(("0.0.0.0", self.port))
        self.server.listen()
        log(f"listening on port {self.port}; {self.total} image(s) in {self.image_dir}")

        if self.total == 0:
            log("nothing to do")
            self.server.close()
            return 0.0

        if self.started:                         # no --wait-for: the clock starts now
            self.start_time = time.perf_counter()
        else:
            log(f"waiting for {self.wait_for} worker node(s) to join before starting")
        threading.Thread(target=self.accept_loop, daemon=True).start()
        threading.Thread(target=self.monitor_loop, daemon=True).start()

        try:
            while not self.all_done.wait(0.5):    # short waits keep Ctrl+C responsive on Windows
                pass
            reason = "all images processed"
        except KeyboardInterrupt:
            reason = "interrupted"
        elapsed = time.perf_counter() - self.start_time if self.start_time else 0.0

        self.shutdown_nodes(reason)
        return elapsed

    def shutdown_nodes(self, reason):
        self.all_done.set()
        with self.lock:
            nodes = list(self.nodes.values())
        log(f"{reason}; sending SHUTDOWN to {len(nodes)} node(s)")
        for node in nodes:
            try:
                node.send({"type": "SHUTDOWN"})
            except OSError:
                pass
        self.server.close()                       # stop accepting new nodes
        time.sleep(0.5)                           # let the SHUTDOWN frames reach the nodes
        for node in nodes:
            try:
                node.sock.close()
            except OSError:
                pass

    def write_csv(self, path):
        rows = sorted(self.completed.values(), key=lambda r: r["id"])
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["id", "filename", "extracted_text", "processing_time", "node", "pid"])
            for r in rows:
                writer.writerow([r["id"], r["filename"], r["text"], f"{r['proc_ms']:.2f}", r["node"], r["pid"]])


# accuracy check

def lcs_length(a, b):
    """Length of the longest common subsequence of a and b"""
    prev = [0] * (len(b) + 1)
    for ch in a:
        cur = [0]
        for j, other in enumerate(b):
            cur.append(prev[j] + 1 if ch == other else max(prev[j + 1], cur[j]))
        prev = cur
    return prev[-1]


def error_check(labels_path, results):
    """Character recall = ground-truth characters recognized / all ground-truth characters."""
    with open(labels_path, newline="", encoding="utf-8") as f:
        truth = {row["filename"]: row["word"].strip() for row in csv.DictReader(f)}
    total = matched = exact = 0
    for filename, word in truth.items():
        text = results.get(filename, {}).get("text", "")
        total += len(word)
        matched += lcs_length(word, text)
        exact += text == word
    recall = 100 * matched / total if total else 0.0
    print(f"Character recall: {matched}/{total} = {recall:.2f}%")
    print(f"Exact word matches: {exact}/{len(truth)}")
    return recall


def main():
    parser = argparse.ArgumentParser(description="Distributed OCR master node")
    parser.add_argument("--config", default="master_config.txt")
    parser.add_argument("--output", default="distributed_ocr_results.csv")
    parser.add_argument("--wait-for", type=int, default=0, metavar="N",
                        help="hold all images until N worker nodes have joined, so they start together")
    args = parser.parse_args()

    config = load_config(args.config)
    image_dir = config["image_dir"]
    port = int(config["port"])
    if not os.path.isdir(image_dir):
        sys.exit(f"image_dir not found: {image_dir}")

    master = Master(image_dir, port, args.wait_for)
    elapsed = master.run()
    master.write_csv(args.output)

    print()
    print(f"Processed {len(master.completed)}/{master.total} images in {elapsed:.3f} s")
    print(f"Node failures: {master.failed_nodes}, images reassigned: {master.reassigned}")
    per_node = {}
    for r in master.completed.values():
        per_node[r["node"]] = per_node.get(r["node"], 0) + 1
    for name, count in sorted(per_node.items()):
        print(f"  {name}: {count} image(s)")
    print(f"Results written to {args.output}")

    labels_path = os.path.join(image_dir, "labels.txt")
    if os.path.exists(labels_path):
        error_check(labels_path, master.completed)


if __name__ == "__main__":
    main()
