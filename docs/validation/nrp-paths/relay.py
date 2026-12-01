"""Forward one framed activation request and its response over a fixed relay."""

import argparse
import socket
import struct


def copy_exact(src, dst, length):
    while length:
        chunk = src.recv(min(65536, length))
        if not chunk:
            raise EOFError("Incomplete payload")
        dst.sendall(chunk)
        length -= len(chunk)


def header(sock, size):
    buf = bytearray()
    while len(buf) < size:
        part = sock.recv(size - len(buf))
        if not part:
            raise EOFError("Incomplete header")
        buf.extend(part)
    return buf


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("target")
    args = p.parse_args()
    with socket.create_server(("", 19445)) as listener:
        print("READY", flush=True)
        while True:
            client, _ = listener.accept()
            with (
                client,
                socket.create_connection((args.target, 19444), timeout=120) as dest,
            ):
                client.settimeout(120)
                frame = header(client, 8)
                n, d = struct.unpack("!II", frame)
                if not 0 < n <= 512 or d != 1024:
                    raise ValueError("Unexpected activation dimensions")
                dest.sendall(frame)
                copy_exact(client, dest, 2 * n * d)
                frame = header(dest, 4)
                client.sendall(frame)
                copy_exact(dest, client, struct.unpack("!I", frame)[0])
