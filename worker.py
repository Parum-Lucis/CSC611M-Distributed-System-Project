"""
Worker node of the distributed OCR pipeline.

    python worker.py [--config worker_config.txt]

Reads worker_config.txt (master_host, master_port, n_workers),
Connects to the master and
Starts n_workers OCR processes on this machine.

Image bytes arrive over the socket;
every process does both preprocessing and Tesseract inference and the text goes back over the socket.

Threads in the node's main process:
    1. main thread       receives TASK / SHUTDOWN from the master, feeds the local task queue
    2. result forwarder  sends each finished image back as a RESULT
    3. heartbeat         sends HEARTBEAT every HEARTBEAT_INTERVAL seconds

Failure testing (for demos): --fail-after N makes the node fail after returning N results.
    --fail-mode crash   kill the node outright (connection drops, master sees it at once)
    --fail-mode freeze  go silent but keep the socket open (master detects it by heartbeat timeout)
    --delay S sleeps S extra seconds per image so a run is slow enough to pull a VM's network manually.
--loop keeps the node running after SHUTDOWN and rejoins for the master's next run
(used by evaluate.py for repeated runs). Stop it with Ctrl+C.
"""

import argparse
import base64
import io
import multiprocessing as mp
import os
import queue
import re
import signal
import socket
import sys
import threading
import time

from common import HEARTBEAT_INTERVAL, enable_keepalive, load_config, recv_msg, send_msg

HERE = os.path.dirname(os.path.abspath(__file__))
# Use the bundled eng.traineddata when it sits next to this script;
# otherwise fall back to the Tesseract installation's own tessdata.
if os.path.exists(os.path.join(HERE, "eng.traineddata")):
    os.environ["TESSDATA_PREFIX"] = HERE
# One Tesseract thread per worker process so n_workers processes don't oversubscribe the CPU.
os.environ.setdefault("OMP_THREAD_LIMIT", "1")

CONNECT_RETRIES = 30          # the master may start a little after the workers
CONNECT_DELAY = 2.0


def log(node, message):
    print(f"[{node} {time.strftime('%H:%M:%S')}] {message}", flush=True)


def check_ocr_ready():
    """Exit with a clear message unless this machine can actually run OCR. """
    try:
        from PIL import Image
        import pytesseract
        pytesseract.image_to_string(Image.new("L", (100, 40), 255), lang="eng")
    except ImportError as e:
        sys.exit(f"OCR check failed: {e}\n"
                 "Install the Python packages (Ubuntu: bash setup_worker.sh), then start the "
                 "worker with .venv/bin/python worker.py")
    except Exception as e:
        sys.exit(f"OCR check failed: {e}\n"
                 "Check that Tesseract and its English data are installed "
                 "(Ubuntu: sudo apt install tesseract-ocr tesseract-ocr-eng)")


# OCR process

def ocr_process(task_queue, result_queue, delay=0.0):
    """Preprocess + OCR one image at a time until a None sentinel arrives. """
    from PIL import Image, ImageFilter, ImageOps
    import pytesseract

    # Ctrl+C reaches every process in the terminal. Only the node's main process reacts to it, and then stops these processes itself.
    signal.signal(signal.SIGINT, signal.SIG_IGN)

    pid = os.getpid()
    while True:
        item = task_queue.get()
        if item is None:
            break
        session, filename, data = item
        start = time.perf_counter()
        try:
            img = Image.open(io.BytesIO(data))
            img.load()
            if img.mode in ("RGBA", "LA", "P"):                       # flatten transparency onto white
                img = img.convert("RGBA")
                bg = Image.new("RGB", img.size, "white")
                bg.paste(img, mask=img.split()[3])
                img = bg

            img = ImageOps.grayscale(img)                             # 1. grayscale
            img = ImageOps.autocontrast(img)                          # 2. normalization
            img = img.filter(ImageFilter.MedianFilter(3))             # 3. denoise

            text = pytesseract.image_to_string(img, lang="eng").strip()
            text = re.sub(r"[^A-Za-z]", "", text)         # keep letters only
        except Exception as e:                                        # a bad image must not kill the process
            print(f"[pid {pid}] {filename}: {e}", file=sys.stderr, flush=True)
            text = ""
        elapsed_ms = (time.perf_counter() - start) * 1000
        if delay:
            time.sleep(delay)
        result_queue.put((session, filename, text, elapsed_ms, pid))


# node

class WorkerNode:
    def __init__(self, host, port, n_workers, fail_after=None, fail_mode="crash", delay=0.0,
                 loop=False):
        self.host = host
        self.port = port
        self.n_workers = n_workers
        self.hostname = socket.gethostname()
        self.name = self.hostname
        self.fail_after = fail_after
        self.fail_mode = fail_mode
        self.delay = delay
        self.loop = loop
        self.session = 0             # which run (connection) the queued images belong to

        self.sock = None
        self.send_lock = threading.Lock()
        self.stop = threading.Event()          # set on SHUTDOWN or when the master is gone
        self.frozen = threading.Event()        # failure simulation: stop talking to the master
        self.task_queue = mp.Queue()
        self.result_queue = mp.Queue()
        self.processes = []
        self.forwarder = None
        self.done_count = 0
        self.received = 0

    def send(self, msg):
        if self.frozen.is_set():
            return
        with self.send_lock:
            send_msg(self.sock, msg)

    def connect(self):
        attempt = 0
        while True:
            attempt += 1
            try:
                sock = socket.create_connection((self.host, self.port), timeout=5)
                sock.settimeout(None)
                enable_keepalive(sock)
                return sock
            except OSError as e:
                if not self.loop:
                    log(self.name, f"cannot reach master {self.host}:{self.port} ({e}); "
                                   f"retry {attempt}/{CONNECT_RETRIES}")
                    if attempt == CONNECT_RETRIES:
                        sys.exit("giving up: master unreachable")
                elif attempt % 15 == 1:            # --loop waits for the master indefinitely
                    log(self.name, f"waiting for master {self.host}:{self.port} ({e})")
                time.sleep(CONNECT_DELAY)

    # threads

    def heartbeat_loop(self, stop):
        while not stop.wait(HEARTBEAT_INTERVAL):
            try:
                self.send({"type": "HEARTBEAT"})
            except OSError:
                stop.set()

    def result_loop(self):
        while True:
            item = self.result_queue.get()
            if item is None:
                return
            if self.frozen.is_set():
                continue                       # simulated freeze: results are silently dropped
            session, filename, text, elapsed_ms, pid = item
            if session != self.session:
                continue                       # image from an earlier run (--loop); that run is over
            try:
                self.send({"type": "RESULT", "filename": filename, "text": text,
                           "proc_ms": round(elapsed_ms, 2), "pid": pid})
            except OSError:
                self.stop.set()                # the main thread sees the lost connection
                continue
            self.done_count += 1
            log(self.name, f"{filename} -> {text!r} ({elapsed_ms:.0f} ms, pid {pid})")
            if self.fail_after is not None and self.done_count == self.fail_after:
                self.simulate_failure()

    def simulate_failure(self):
        if self.fail_mode == "crash":
            log(self.name, f"SIMULATED CRASH after {self.done_count} result(s)")
            for p in self.processes:
                p.kill()
            os._exit(1)                        # no SHUTDOWN handshake, no clean socket close
        log(self.name, f"SIMULATED FREEZE after {self.done_count} result(s): going silent")
        self.frozen.set()                      # results and heartbeats are no longer sent

    # main

    def run(self):
        for _ in range(self.n_workers):
            p = mp.Process(target=ocr_process, args=(self.task_queue, self.result_queue, self.delay),
                           daemon=True)
            p.start()
            self.processes.append(p)
        self.forwarder = threading.Thread(target=self.result_loop, daemon=True)
        self.forwarder.start()

        interrupted = False
        try:
            while True:
                self.serve_once()
                if not self.loop:
                    break
                time.sleep(CONNECT_DELAY)      # --loop: rejoin for the master's next run
        except KeyboardInterrupt:
            log(self.name, "interrupted")
            interrupted = True

        self.stop.set()
        self.close(self.received, interrupted)

    def serve_once(self):
        """One connection to the master, from HELLO until SHUTDOWN or a lost connection."""
        self.session += 1
        self.name = self.hostname
        self.stop = threading.Event()
        self.sock = self.connect()
        # One queued image per process on top of the one being processed, so a process
        # never sits idle waiting for the network round trip.
        slots = self.n_workers * 2
        threading.Thread(target=self.heartbeat_loop, args=(self.stop,), daemon=True).start()

        welcomed = False
        try:
            self.send({"type": "HELLO", "node": self.hostname, "n_workers": self.n_workers,
                       "slots": slots})
            while not self.stop.is_set():
                msg = recv_msg(self.sock)
                kind = msg.get("type")
                if kind == "TASK":
                    self.received += 1
                    self.task_queue.put((self.session, msg["filename"], base64.b64decode(msg["data"])))
                elif kind == "WELCOME":
                    welcomed = True
                    self.name = f"{self.hostname}#{msg.get('node_id')}"
                    log(self.name, f"connected to master {self.host}:{self.port} "
                                   f"with {self.n_workers} OCR process(es)")
                elif kind == "SHUTDOWN":
                    log(self.name, "SHUTDOWN received from master")
                    break
        except (OSError, ValueError) as e:
            # With --loop, a connection that closes before WELCOME just means no master is
            # running yet (e.g. through an SSH relay), so it is not worth a log line.
            if welcomed or not self.loop:
                log(self.name, f"lost connection to master: {e}")
        finally:
            self.stop.set()
            if self.loop:
                try:
                    self.sock.close()
                except OSError:
                    pass
                try:                           # images left from this run are not needed again
                    while True:
                        self.task_queue.get_nowait()
                except queue.Empty:
                    pass

    def close(self, received, interrupted=False):
        # If the OCR processes stop with images still queued, don't wait at exit for those
        # to be delivered: nothing will ever read them.
        self.task_queue.cancel_join_thread()
        self.result_queue.cancel_join_thread()
        if interrupted:
            if self.sock is not None:          # None if Ctrl+C came before the first connect
                self.sock.close()              # first, so the master reassigns our images at once
            for p in self.processes:
                p.terminate()
        for _ in self.processes:
            self.task_queue.put(None)
        for p in self.processes:
            p.join(timeout=5)
            if p.is_alive():
                p.terminate()
        self.result_queue.put(None)
        self.forwarder.join(timeout=2)         # let it finish before the queue is torn down
        if self.sock is not None:
            self.sock.close()
        log(self.name, f"exiting: {received} image(s) received, {self.done_count} result(s) sent")


def main():
    parser = argparse.ArgumentParser(description="Distributed OCR worker node")
    parser.add_argument("--config", default="worker_config.txt")
    parser.add_argument("--fail-after", type=int, default=None,
                        help="(testing) simulate a node failure after sending this many results")
    parser.add_argument("--fail-mode", choices=["crash", "freeze"], default="crash")
    parser.add_argument("--delay", type=float, default=0.0,
                        help="(testing) extra seconds to sleep per image, to slow a run down for live demos")
    parser.add_argument("--loop", action="store_true",
                        help="keep running after SHUTDOWN and rejoin for the next run (for evaluate.py)")
    args = parser.parse_args()

    config = load_config(args.config)
    check_ocr_ready()                      # before joining: a broken node must not take work
    node = WorkerNode(
        host=config["master_host"],
        port=int(config["master_port"]),
        n_workers=int(config["n_workers"]),
        fail_after=args.fail_after,
        fail_mode=args.fail_mode,
        delay=args.delay,
        loop=args.loop,
    )
    try:
        node.run()
    except KeyboardInterrupt:                  # Ctrl+C while still connecting to the master
        sys.exit("interrupted")


if __name__ == "__main__":
    main()
