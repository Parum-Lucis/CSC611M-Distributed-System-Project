"""
Shared helpers for the distributed OCR pipeline: config loading and the wire protocol.

Wire protocol
-------------
Every message is a JSON object sent over a TCP socket, framed as a [4-byte big-endian length][UTF-8 JSON payload]

Image bytes travel base64-encoded inside the JSON. JSON (not pickle) is used on purpose:
so that unpickling data from the network can execute arbitrary code.

Message types ("type" field)
    worker -> master
        HELLO      {node, n_workers}                    first message after connecting
        REQUEST    {count}                              "I can take `count` more images"
        RESULT     {task, filename, text, proc_ms, pid} one finished image
        HEARTBEAT  {}                                   liveness signal
    master -> worker
        WELCOME    {node_id}                            reply to HELLO
        TASK       {task, filename, data}               one image to process (data = base64)
        SHUTDOWN   {}                                   all images done; exit
"""

import json
import socket
import struct

HEADER = struct.Struct("!I")
MAX_MESSAGE = 64 * 1024 * 1024        # refuse absurd frames (corrupt stream / wrong peer)

HEARTBEAT_INTERVAL = 2.0              # seconds between worker heartbeats
HEARTBEAT_TIMEOUT = 10.0              # master declares a node dead after this much silence
TASK_LEASE = 60.0                     # master reassigns an image held longer than this


def load_config(path):
    """Read a key=value text file. Blank lines and lines starting with # are ignored."""
    config = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            key, value = line.split("=", 1)
            config[key.strip()] = value.strip()
    return config


def send_msg(sock, msg):
    payload = json.dumps(msg).encode("utf-8")
    sock.sendall(HEADER.pack(len(payload)) + payload)


def _recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("peer closed the connection")
        buf.extend(chunk)
    return bytes(buf)


def recv_msg(sock):
    (length,) = HEADER.unpack(_recv_exact(sock, HEADER.size))
    if length > MAX_MESSAGE:
        raise ConnectionError(f"message too large ({length} bytes)")
    return json.loads(_recv_exact(sock, length).decode("utf-8"))


def enable_keepalive(sock):
    """Let the OS also notice dead peers (e.g. a pulled network cable), where supported."""
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
