#!/usr/bin/env python3
import json
import os
import socket
import sqlite3
import struct
import subprocess
import time

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SERVER_DIR = os.path.join(REPO_ROOT, "server")
BIN = os.path.join(SERVER_DIR, "pi_server")
DB = os.path.join(SERVER_DIR, "parking.db")

if not os.path.exists(BIN):
    raise FileNotFoundError(f"Binary not found: {BIN}. Run `make` inside server/ first.")

for path in (DB, DB + "-wal", DB + "-shm"):
    try:
        os.remove(path)
    except FileNotFoundError:
        pass

listener = socket.socket()
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(("127.0.0.1", 0))
gw_port = listener.getsockname()[1]
listener.listen(1)
listener.settimeout(5)

p = subprocess.Popen(
    [BIN],
    cwd=SERVER_DIR,
    env={**os.environ, "GATEWAY_IP": "127.0.0.1", "GATEWAY_PORT": str(gw_port), "HTTP_PORT": "18081"},
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
)


def frame(typ, mid, src, payload=b"", hop=0):
    return struct.pack("<BBIHBH", 1, typ, mid, src, hop, len(payload)) + payload


def recvframe(sock):
    h = b""
    while len(h) < 11:
        chunk = sock.recv(11 - len(h))
        if not chunk:
            raise RuntimeError("connection closed before ACK")
        h += chunk
    plen = h[9] | (h[10] << 8)
    payload = b""
    while len(payload) < plen:
        chunk = sock.recv(plen - len(payload))
        if not chunk:
            raise RuntimeError("connection closed mid-payload")
        payload += chunk
    return h + payload


g = None
try:
    g, _ = listener.accept()
    g.settimeout(1.5)
    time.sleep(0.2)

    g.sendall(frame(1, 42, 0x0101, b"\x01\x01"))
    ack = recvframe(g)
    assert (
        ack[1] == 3
        and struct.unpack_from("<I", ack, 2)[0] == 42
        and struct.unpack_from("<H", ack, 6)[0] == 1
        and ack[11:] == b"\x01\x01"
    )
    print("PASS SLOT_STATE database commit then ACK")

    g.sendall(frame(1, 42, 0x0101, b"\x01\x01"))
    assert recvframe(g)[1] == 3
    print("PASS duplicate re-ACK")

    g.sendall(frame(1, 42, 0x0101, b"\x01\x02"))
    try:
        recvframe(g)
        raise AssertionError("conflict ACKed")
    except socket.timeout:
        print("PASS conflicting duplicate rejected without ACK")

    g.sendall(frame(2, 43, 0x0101, bytes([4, 0xDE, 0xAD, 0xBE, 0xEF, 1])))
    assert recvframe(g)[1] == 3
    print("PASS RFID event persisted and ACKed")

    for path in ("/api/slots", "/api/events", "/health"):
        c = socket.create_connection(("127.0.0.1", 18081))
        c.sendall(f"GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode())
        data = c.recv(4096).decode()
        c.close()
        assert "200 OK" in data
        print("PASS HTTP " + path)
        if path.startswith("/api/"):
            body = data.split("\r\n\r\n", 1)[1]
            json.loads(body)
            print("PASS JSON parse " + path)

    con = sqlite3.connect(DB)
    assert con.execute("select state from slots where node_id=257 and slot_id=1").fetchone() == (1,)
    assert con.execute("select uid from rfid_events").fetchone() == ("DEADBEEF",)
    assert con.execute("select count(*) from message_dedup").fetchone() == (2,)
    con.close()
    print("PASS SQLite persistence and dedup key checks")
finally:
    if g:
        g.close()
    listener.close()
    p.terminate()
    try:
        p.wait(timeout=3)
    except subprocess.TimeoutExpired:
        p.kill()
