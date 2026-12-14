#!/usr/bin/env python3
"""VeloKV CLI: one-shot (--cmd "SET a 1") or interactive REPL. After (P)SUBSCRIBE it streams
messages until Ctrl+C, then starts a fresh connection."""
import argparse
import shlex
import socket
import sys

SUBS = {"SUBSCRIBE", "PSUBSCRIBE"}
UNSUBS = {"UNSUBSCRIBE", "PUNSUBSCRIBE"}  # the server sends one reply per named channel/pattern


class RespError(str):
    pass


class RespClient:
    def __init__(self, host, port):
        self.sock = socket.create_connection((host, port))
        self.f = self.sock.makefile("rb")

    def send(self, argv):
        self.sock.sendall(b"*%d\r\n" % len(argv) + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in argv))

    def read(self):
        line = self.f.readline()
        if not line:
            raise ConnectionError("connection closed by server")
        kind, body = line[:1], line[1:].rstrip(b"\r\n")
        try:
            if kind == b"+":
                return body.decode()
            if kind == b"-":
                return RespError(body.decode())
            if kind == b":":
                return int(body)
            if kind == b"$":
                n = int(body)
                if n < 0:
                    return None
                data = self.f.read(n + 2)
                if len(data) != n + 2:
                    raise ConnectionError("connection closed by server mid-reply")
                return data[:-2]
            if kind == b"*":
                return [self.read() for _ in range(int(body))]
        except (ValueError, UnicodeDecodeError):
            pass
        raise ConnectionError(f"bad reply: {line[:80]!r}")

    def close(self):
        self.f.close()
        self.sock.close()


def fmt(v):
    if isinstance(v, RespError):
        return f"(error) {v}"
    if isinstance(v, int):
        return f"(integer) {v}"
    if isinstance(v, str):
        return v
    if v is None:
        return "(nil)"
    if isinstance(v, bytes):
        s = v.decode("utf-8", "replace")
        return s if "\n" in s else f'"{s}"'
    if not v:
        return "(empty array)"
    return "\n".join(f"{i}) " + fmt(x).replace("\n", "\n   ") for i, x in enumerate(v, 1))


def run(client, argv):
    """Send one command and print the reply. Returns client, or None if a subscription was ended."""
    client.send([a.encode() for a in argv])
    name = argv[0].upper()
    if name in SUBS:
        first = client.read()
        print(fmt(first), flush=True)
        if isinstance(first, RespError):  # e.g. SUBSCRIBE with no channels: nothing to stream
            return client
        try:
            while True:
                print(fmt(client.read()), flush=True)
        except KeyboardInterrupt:
            print(flush=True)
            client.close()
            return None
    # (P)UNSUBSCRIBE a b answers once per name; read them all so replies never get out of step
    replies = max(1, len(argv) - 1) if name in UNSUBS else 1
    for _ in range(replies):
        print(fmt(client.read()), flush=True)
    return client


def main(argv=None):
    ap = argparse.ArgumentParser(description="VeloKV CLI client")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=6379)
    ap.add_argument("--cmd", help='run one command and exit, e.g. --cmd "SET a 1"')
    a = ap.parse_args(argv)
    try:
        client = RespClient(a.host, a.port)
    except OSError as e:
        sys.exit(f"Could not connect to {a.host}:{a.port}: {e}")
    try:
        if a.cmd is not None:
            try:
                parts = shlex.split(a.cmd)
            except ValueError as e:
                sys.exit(f"(error) {e}")
            if not parts:
                sys.exit("empty --cmd")
            run(client, parts)
            return
        while True:
            try:
                parts = shlex.split(input("velokv> "))
            except (EOFError, KeyboardInterrupt):
                print()
                break
            except ValueError as e:
                print(f"(error) {e}")
                continue
            if not parts:
                continue
            if parts[0].lower() in ("exit", "quit"):
                break
            client = run(client, parts) or RespClient(a.host, a.port)
    except ConnectionError:
        sys.exit("(error) connection closed")
    except OSError as e:
        sys.exit(f"(error) {e}")
    finally:
        try:
            client.close()
        except OSError:
            pass


if __name__ == "__main__":
    main()
