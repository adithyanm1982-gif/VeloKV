#!/usr/bin/env python3
"""VeloKV benchmark. Default: in-process server on port 0 (no WAL). Use --port to hit an external server."""
import argparse
import asyncio
import time

from velokv.server import VeloServer


def resp(*args):
    return b"*%d\r\n" % len(args) + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in args)


async def read_reply(r):
    line = await r.readline()
    if not line:
        raise ConnectionError("connection closed")
    kind, body = line[:1], line[1:-2]
    if kind == b":":
        return int(body)
    if kind == b"$":
        n = int(body)
        return None if n < 0 else (await r.readexactly(n + 2))[:-2]
    if kind == b"*":
        return [await read_reply(r) for _ in range(int(body))]
    return body  # +simple / -error


async def close(w):
    w.close()
    try:
        await w.wait_closed()
    except OSError:
        pass


def report(name, lat, total, ops):
    if not lat or total <= 0:
        print(f"{name:<24}{'skipped (n too small)':>12}")
        return
    lat = sorted(lat)
    p = lambda q: lat[min(len(lat) - 1, int(len(lat) * q))] * 1000
    print(f"{name:<24}{ops / total:>12,.0f} ops/s   p50 {p(.5):8.3f} ms   p99 {p(.99):8.3f} ms", flush=True)


async def sequential(host, port, n, make):
    r, w = await asyncio.open_connection(host, port)
    lat, t0 = [], time.perf_counter()
    for i in range(n):
        s = time.perf_counter()
        w.write(make(i))
        await read_reply(r)
        lat.append(time.perf_counter() - s)
    total = time.perf_counter() - t0
    await close(w)
    return lat, total


async def pipelined(host, port, n, batch):
    r, w = await asyncio.open_connection(host, port)
    lat, t0 = [], time.perf_counter()
    for start in range(0, n, batch):
        s = time.perf_counter()
        w.write(b"".join(resp(b"SET", b"p%d" % (i % 1000), b"v") for i in range(start, start + batch)))
        for _ in range(batch):
            await read_reply(r)
        lat.append(time.perf_counter() - s)
    total = time.perf_counter() - t0
    await close(w)
    return lat, total


async def fanout(host, port, subs, n):
    conns = [await asyncio.open_connection(host, port) for _ in range(subs)]
    for r, w in conns:
        w.write(resp(b"SUBSCRIBE", b"bench"))
        await read_reply(r)

    async def consume(r):
        for _ in range(n):
            await read_reply(r)

    tasks = [asyncio.create_task(consume(r)) for r, _ in conns]
    pr, pw = await asyncio.open_connection(host, port)
    lat, t0 = [], time.perf_counter()
    for _ in range(n):
        s = time.perf_counter()
        pw.write(resp(b"PUBLISH", b"bench", b"payload"))
        got = await read_reply(pr)
        if got != subs:
            raise RuntimeError(f"PUBLISH reached {got} subscribers, expected {subs}")
        lat.append(time.perf_counter() - s)
    await asyncio.wait_for(asyncio.gather(*tasks), 30)  # every subscriber got every message
    total = time.perf_counter() - t0
    for _, w in conns + [(pr, pw)]:
        await close(w)
    return lat, total


async def main(a):
    srv = None
    if a.port is None:
        srv = await VeloServer(a.host, 0).start()
        a.port = srv.port
    print(f"VeloKV benchmark -> {a.host}:{a.port} ({'in-process, no WAL' if srv else 'external'}), n={a.n}")
    lat, t = await sequential(a.host, a.port, a.n, lambda i: resp(b"SET", b"key:%d" % (i % 1000), b"value"))
    report("SET", lat, t, a.n)
    lat, t = await sequential(a.host, a.port, a.n, lambda i: resp(b"GET", b"key:%d" % (i % 1000)))
    report("GET", lat, t, a.n)
    lat, t = await pipelined(a.host, a.port, a.n // a.batch * a.batch, a.batch)
    report(f"SET pipelined x{a.batch}", lat, t, a.n // a.batch * a.batch)
    print("  (pipelined latency = per batch round trip)")
    m = max(1, a.n // 10)
    lat, t = await fanout(a.host, a.port, a.subscribers, m)
    report(f"PUBLISH ->{a.subscribers} subs", lat, t, m)
    print(f"{'  deliveries':<24}{m * a.subscribers / t:>12,.0f} msgs/s (all subscribers received all {m})")
    if srv:
        await srv.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="VeloKV benchmark")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=None, help="benchmark an already-running server")
    ap.add_argument("-n", type=int, default=20000, help="requests per test")
    ap.add_argument("--batch", type=int, default=100)
    ap.add_argument("--subscribers", type=int, default=10)
    args = ap.parse_args()
    for flag in ("n", "batch", "subscribers"):
        if getattr(args, flag) < 1:
            ap.error(f"--{flag} must be >= 1" if flag != "n" else "-n must be >= 1")
    asyncio.run(main(args))
