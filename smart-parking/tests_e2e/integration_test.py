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


def http_request(method, path, payload=None):
    body = b"" if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = [
        f"{method} {path} HTTP/1.1",
        "Host: localhost",
        "Connection: close",
    ]
    if payload is not None:
        headers.extend(("Content-Type: application/json", f"Content-Length: {len(body)}"))
    request = ("\r\n".join(headers) + "\r\n\r\n").encode("ascii") + body
    with socket.create_connection(("127.0.0.1", 18081)) as client:
        client.settimeout(3)
        client.sendall(request)
        chunks = []
        while True:
            chunk = client.recv(8192)
            if not chunk:
                break
            chunks.append(chunk)
    response = b"".join(chunks)
    header, response_body = response.split(b"\r\n\r\n", 1)
    status = int(header.split(b" ", 2)[1])
    return status, response_body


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

    g.sendall(frame(1, 44, 0x0101, b"\x01\x02"))
    assert recvframe(g)[1] == 3
    print("PASS slot transition recorded")

    g.sendall(frame(1, 45, 0x0101, b"\x01\x02"))
    assert recvframe(g)[1] == 3
    print("PASS repeated slot state accepted")

    g.sendall(frame(2, 43, 0x0101, bytes([4, 0xDE, 0xAD, 0xBE, 0xEF, 1])))
    assert recvframe(g)[1] == 3
    print("PASS RFID event persisted and ACKed")

    for path in ("/api/slots", "/api/events", "/api/settings", "/health"):
        status, body = http_request("GET", path)
        assert status == 200
        print("PASS HTTP " + path)
        if path.startswith("/api/"):
            json.loads(body)
            print("PASS JSON parse " + path)

    slots = json.loads(http_request("GET", "/api/slots")[1])
    assert len(slots) == 1
    assert {key: slots[0][key] for key in ("node_id", "slot_id", "state")} == {
        "node_id": 257, "slot_id": 1, "state": 2
    }
    assert isinstance(slots[0]["updated_at"], str)
    assert http_request("GET", "/api/slots/history")[0] == 404
    events = json.loads(http_request("GET", "/api/events")[1])
    assert len(events) == 1 and events[0]["uid"] == "DEADBEEF" and events[0]["message_id"] == 43

    status, dashboard = http_request("GET", "/")
    assert status == 200 and b"<title>H\xe1\xbb\x87 Th\xe1\xbb\x91ng Qu\xe1\xba\xa3n L\xc3\xbd B\xc3\xa3i \xc4\x90\xe1\xbb\x97 Xe</title>" in dashboard
    assert b"0x0105 - Khu 5 (261)" in dashboard
    print("PASS dashboard served at /")

    assert http_request("PUT", "/api/lot-names", {"node_id": 257, "name": 'Bãi "Khu B"'})[0] == 200
    assert http_request("PUT", "/api/uid-plates", {"uid": "DEADBEEF", "plate": "59-X1 882.91"})[0] == 200
    status, settings_body = http_request("GET", "/api/settings")
    settings = json.loads(settings_body)
    assert status == 200
    assert settings["lot_names"]["257"] == 'Bãi "Khu B"'
    assert settings["uid_plates"]["DEADBEEF"] == "59-X1 882.91"
    assert http_request("PUT", "/api/uid-plates", {"uid": "not-a-uid", "plate": "x"})[0] == 400
    assert http_request("PUT", "/api/node-layout", {"node_id": 258, "slot_count": 3})[0] == 200
    layout_slots = json.loads(http_request("GET", "/api/slots")[1])
    assert sum(slot["node_id"] == 258 for slot in layout_slots) == 3
    assert http_request("PUT", "/api/node-layout", {"node_id": 258, "slot_count": 2})[0] == 200
    layout_slots = json.loads(http_request("GET", "/api/slots")[1])
    assert sum(slot["node_id"] == 258 for slot in layout_slots) == 2
    assert http_request("PUT", "/api/node-layout", {"node_id": 258, "slot_count": ""})[0] == 200
    settings = json.loads(http_request("GET", "/api/settings")[1])
    assert "258" not in settings["node_layout"]
    assert not any(slot["node_id"] == 258 for slot in json.loads(http_request("GET", "/api/slots")[1]))
    print("PASS persistent dashboard settings and validation")

    assert http_request("GET", "/does-not-exist")[0] == 404
    assert http_request("DELETE", "/api/events")[0] == 200
    assert json.loads(http_request("GET", "/api/events")[1]) == []
    print("PASS missing-route status and confirmed history deletion API")

    con = sqlite3.connect(DB)
    assert con.execute("select state from slots where node_id=257 and slot_id=1").fetchone() == (2,)
    assert con.execute("select count(*) from rfid_events").fetchone() == (0,)
    assert con.execute("select count(*) from message_dedup").fetchone() == (4,)
    assert con.execute("select name from lot_names where node_id=257").fetchone() == ('Bãi "Khu B"',)
    assert con.execute("select plate from uid_plates where uid='DEADBEEF'").fetchone() == ("59-X1 882.91",)
    assert con.execute("select count(*) from node_layout where node_id=258").fetchone() == (0,)
    con.close()
    print("PASS SQLite persistence, history deletion, and dedup key checks")
finally:
    if g:
        g.close()
    listener.close()
    p.terminate()
    try:
        p.wait(timeout=3)
    except subprocess.TimeoutExpired:
        p.kill()
