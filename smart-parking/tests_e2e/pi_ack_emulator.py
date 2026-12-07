#!/usr/bin/env python3
"""Test-only TCP peer: acknowledges Gateway packets without committing a database."""
import socket

HOST = "0.0.0.0"
PORT = 5000
HEADER = 11
MAX_PACKET = 250
SERVER_ID = 0x0001
ACK_TYPE = 0x03
SLOT_STATE = 0x01
RFID_EVENT = 0x02


def read_exact(sock, count):
    chunks = bytearray()
    while len(chunks) < count:
        part = sock.recv(count - len(chunks))
        if not part:
            raise ConnectionError("gateway disconnected")
        chunks.extend(part)
    return bytes(chunks)


def parse_header(header):
    if len(header) != HEADER:
        raise ValueError("bad header length")
    version, kind = header[0], header[1]
    message_id = int.from_bytes(header[2:6], "little")
    source_id = int.from_bytes(header[6:8], "little")
    hops = header[8]
    payload_len = int.from_bytes(header[9:11], "little")
    if version != 1 or payload_len > MAX_PACKET - HEADER:
        raise ValueError("invalid packet header")
    return kind, message_id, source_id, hops, payload_len


def main():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((HOST, PORT))
        server.listen(1)
        print(f"Test ACK emulator listening on {HOST}:{PORT}")
        while True:
            client, addr = server.accept()
            print("Gateway connected:", addr)
            with client:
                while True:
                    try:
                        header = read_exact(client, HEADER)
                        kind, mid, node, hops, length = parse_header(header)
                        if length:
                            read_exact(client, length)
                        if kind not in (SLOT_STATE, RFID_EVENT) or node < 0x0100 or node == 0xFFFF:
                            print("ignored invalid/unsupported packet", kind, hex(node))
                            continue
                        print(f"TEST ACK: type={kind} node={node:04X} message={mid} hops={hops}; (no DB commit)")
                        ack_payload = node.to_bytes(2, "little")
                        ack = (
                            bytes((1, ACK_TYPE))
                            + mid.to_bytes(4, "little")
                            + SERVER_ID.to_bytes(2, "little")
                            + bytes((0,))
                            + len(ack_payload).to_bytes(2, "little")
                            + ack_payload
                        )
                        client.sendall(ack)
                    except (ConnectionError, OSError, ValueError) as exc:
                        print("Gateway connection closed:", exc)
                        break


if __name__ == "__main__":
    main()
