"""Regression tests for the Phase-3 security / concurrency / correctness audit."""
import asyncio
import os
import random
import re
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

import velokv.protocol as protocol
import velokv.pubsub as pubsub
import velokv.wal as walmod
import velokv_cli
from benchmark import read_reply, resp
from velokv.commands import Dispatcher, COMMANDS
from velokv.protocol import Parser, ProtocolError
from velokv.pubsub import ClientSession, PubSubBroker
from velokv.server import VeloServer
from velokv.storage import DoublyLinkedList, Node, StorageEngine
from velokv.wal import DurableStorageEngine, WALLockedError, WriteAheadLog, frame

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def run(d, line):
    return d.execute(line.encode().split())[0]


# ----------------------------------------------------------------------------- protocol
class TestParserAudit(unittest.TestCase):
    def test_inline_limit_enforced_even_when_newline_is_in_same_chunk(self):
        with self.assertRaises(ProtocolError):
            Parser().feed(b"A" * (protocol.MAX_INLINE + 10) + b"\n")
        with self.assertRaises(ProtocolError):
            Parser().feed(b"A" * (protocol.MAX_INLINE + 10))  # and without one
        self.assertEqual(Parser().feed(b"A" * 1000 + b"\n"), [[b"A" * 1000]])

    def test_unterminated_headers_cannot_grow_the_buffer(self):
        for prefix in (b"*1\r\n$", b"*"):
            p = Parser()
            with self.assertRaises(ProtocolError):
                for _ in range(1000):
                    p.feed(prefix + b"1" * 4096)
                    prefix = b""
            self.assertEqual(len(p.buf), 0)  # buffer released on error

    def test_strict_integers_and_negative_lengths(self):
        for bad in (b"*+1\r\n$1\r\na\r\n", b"*1\r\n$1_0\r\n0123456789\r\n", b"*1\r\n$ 1\r\na\r\n",
                    b"*1\r\n$-1\r\n", b"*1\r\n$-2\r\n", b"*abc\r\n", b"*\r\n", b"*1\r\n$\r\n",
                    b"*" + b"9" * 40 + b"\r\n", b"*1\r\n$" + b"9" * 30 + b"\r\n", b"*1048577\r\n",
                    b"*1\r\n$536870913\r\n"):
            with self.assertRaises(ProtocolError, msg=bad):
                Parser().feed(bad)
        self.assertEqual(Parser().feed(b"*-1\r\n*0\r\n\r\n\n*1\r\n$0\r\n\r\n"), [[b""]])  # empties skipped

    def test_cumulative_bulk_cap(self):
        with mock.patch.object(protocol, "MAX_BULK", 10):
            with self.assertRaises(ProtocolError):
                Parser().feed(b"*3\r\n$4\r\naaaa\r\n$4\r\nbbbb\r\n$4\r\ncccc\r\n")

    def test_every_split_point_including_inside_crlf_and_multibyte(self):
        data = (b"*3\r\n$3\r\nSET\r\n$4\r\nk\xc3\xa9y\r\n$7\r\nv\xe2\x82\xac\r\nx\r\n"
                b"PING\r\n*2\r\n$3\r\nGET\r\n$1\r\na\r\n")
        expect = Parser().feed(data)
        self.assertEqual(len(expect), 3)
        for i in range(1, len(data)):
            p = Parser()
            self.assertEqual(p.feed(data[:i]) + p.feed(data[i:]), expect, i)
        p = Parser()  # one byte at a time
        out = []
        for b in data:
            out += p.feed(bytes([b]))
        self.assertEqual(out, expect)

    def test_commands_before_a_protocol_error_are_not_lost(self):
        p = Parser()
        self.assertEqual(p.feed(b"PING\r\nGET a\r\n*1\r\nbad\r\n"), [[b"PING"], [b"GET", b"a"]])
        self.assertIsInstance(p.error, ProtocolError)
        with self.assertRaises(ProtocolError):
            p.feed(b"PING\r\n")  # the error is sticky

    def test_incremental_parse_is_linear(self):
        n = 50000
        data = b"*%d\r\n" % n + b"$1\r\nx\r\n" * n
        p, out, t0 = Parser(), [], time.perf_counter()
        for i in range(0, len(data), 1024):
            out += p.feed(data[i:i + 1024])
        self.assertEqual(len(out[0]), n)
        self.assertLess(time.perf_counter() - t0, 3.0)  # the old re-parse-from-scratch took ~5 s here


# ----------------------------------------------------------------------------- storage
class TestStorageAudit(unittest.TestCase):
    def test_oversized_value_does_not_wipe_the_cache(self):
        s = StorageEngine(100)
        for i in range(5):
            s.set(f"k{i}", b"x" * 10)
        s.set("big", b"y" * 500)
        self.assertEqual((len(s.map), s.evictions, s.used_memory_bytes), (5, 0, 60))
        s.set("k0", b"z" * 500)  # overwrite with oversized: old value must not survive
        self.assertNotIn("k0", s.map)
        self.assertEqual((len(s.map), s.used_memory_bytes), (4, 48))

    def test_oversized_overwrite_with_ttl_cleans_ttl_index(self):
        s = StorageEngine(20)
        s.set("k", b"v", ex=100)
        s.set("k", b"v" * 50)
        self.assertEqual((s._ttl_keys, s._ttl_pos, len(s.map), s.used_memory_bytes), ([], {}, 0, 0))

    def test_zero_and_invalid_memory_limits(self):
        s = StorageEngine(0)
        s.set("a", b"1"); s.set("b", b"", ex=5); s.set("", b"")  # zero-size entry fits a zero budget
        self.assertGreaterEqual(s.used_memory_bytes, 0)
        self.assertEqual(s.used_memory_bytes, sum(n.size_bytes for n in s.map.values()))
        self.assertNotIn("a", s.map)
        with self.assertRaises(ValueError):
            StorageEngine(-1)

    def test_linked_list_edges(self):
        l = DoublyLinkedList()
        self.assertIsNone(l.pop_back())
        a = Node("a")
        l.push_front(a); l.move_to_front(a)
        self.assertEqual([n.key for n in l], ["a"])
        self.assertIs(l.pop_back(), a)
        self.assertIsNone(l.pop_back())
        self.assertEqual(list(l), [])
        l.push_front(a)  # a removed node can be reused
        self.assertEqual([n.key for n in l], ["a"])

    def test_randomized_invariants(self):
        rnd = random.Random(1234)
        s = StorageEngine(300)
        keys = [f"k{i}" for i in range(25)]
        for step in range(4000):
            k, op = rnd.choice(keys), rnd.random()
            if op < .35:
                s.set(k, b"v" * rnd.randint(0, 60), ex=rnd.choice([None, None, 100, 0.001]))
            elif op < .5:
                s.get(k)
            elif op < .6:
                s.delete(k)
            elif op < .7:
                s.expire(k, rnd.choice([-1, 0, 50]))
            elif op < .78:
                s.persist(k)
            elif op < .88:
                s.purge_expired()
            elif op < .93:
                s.keys("k1*")
            elif op < .95:
                s.flush()
            else:
                s.ttl(k)
            lru = [n.key for n in s.lru]
            self.assertEqual(sorted(lru), sorted(s.map), step)
            self.assertEqual(s.used_memory_bytes, sum(n.size_bytes for n in s.map.values()), step)
            self.assertTrue(0 <= s.used_memory_bytes <= s.max_memory_bytes, step)
            self.assertEqual(sorted(s._ttl_keys), sorted(k for k, n in s.map.items() if n.expires_at is not None), step)
            self.assertEqual({k: i for i, k in enumerate(s._ttl_keys)}, s._ttl_pos, step)

    def test_memory_bound_holds_even_if_the_log_write_fails(self):
        class Failing(StorageEngine):
            def on_set(self, *a): raise OSError(28, "No space left on device")

        s = Failing(30)
        for i in range(3):
            with self.assertRaises(OSError):
                s.set(f"k{i}", b"x" * 20)
        self.assertLessEqual(s.used_memory_bytes, 30)
        self.assertEqual(s.used_memory_bytes, sum(n.size_bytes for n in s.map.values()))


class TestCommandsAudit(unittest.TestCase):
    def test_del_does_not_count_logically_expired_keys(self):
        s = StorageEngine(); d = Dispatcher(s)
        s.set("a", b"1", ex=100); s.map["a"].expires_at = time.time() - 1
        s.set("b", b"2")
        self.assertEqual(run(d, "DEL a b b nope"), b":1\r\n")  # only b; expired a and duplicates count 0
        s.set("a", b"1", ex=100); s.map["a"].expires_at = time.time() - 1
        self.assertEqual(run(d, "DEL a"), b":0\r\n")
        self.assertEqual(s.used_memory_bytes, 0)

    def test_ttl_overflow_is_a_clean_error_not_an_exception(self):
        d = Dispatcher(StorageEngine())
        run(d, "SET k v")
        for bad in ("EXPIRE k " + "9" * 400, "EXPIRE k 1099511627777", "SET k v EX 1e308",
                    "SET k v PX 1e308", "SET k v EX inf", "SET k v EX " + "9" * 400):
            self.assertTrue(run(d, bad).startswith(b"-ERR invalid expire time"), bad)
        self.assertEqual(run(d, "EXPIRE k -" + "9" * 400), b":1\r\n")  # absurd negative just deletes
        self.assertEqual(run(d, "EXISTS k"), b":0\r\n")
        self.assertEqual(run(d, "SET k v EX 1099511627776"), b"+OK\r\n")  # the documented maximum

    def test_ttl_overflow_with_wal_enabled(self):
        with tempfile.TemporaryDirectory() as tmp:
            e = DurableStorageEngine(os.path.join(tmp, "o.wal"), fsync=False)
            d = Dispatcher(e)
            self.assertTrue(run(d, "SET k v EX 1e308").startswith(b"-ERR invalid expire"))
            self.assertEqual(run(d, "SET k v EX 1e9"), b"+OK\r\n")
            e.close()

    def test_handler_failures_become_error_replies(self):
        class Boom(StorageEngine):
            def get(self, key): raise {"io": OSError(5, "Input/output error"), "bug": KeyError("x")}[key]

        d = Dispatcher(Boom())
        with self.assertLogs("velokv", "ERROR"):
            self.assertEqual(run(d, "GET io"), b"-ERR persistence failure: Input/output error\r\n")
            self.assertEqual(run(d, "GET bug"), b"-ERR internal error\r\n")
        self.assertIsNone(d.session)

    def test_connection_errors_still_propagate(self):
        class W:
            def is_closing(self): return True

        d = Dispatcher(StorageEngine())
        with self.assertRaises(ConnectionError):
            d.execute([b"SUBSCRIBE", b"c"], ClientSession(W()))


# ----------------------------------------------------------------------------- pub/sub
class FakeWriter:
    def __init__(self, on_write=None):
        self.data, self.closing, self.on_write = bytearray(), False, on_write

    def write(self, d):
        self.data += d
        if self.on_write:
            self.on_write()

    def is_closing(self): return self.closing


class TestPubSubAudit(unittest.TestCase):
    def test_publish_survives_subscribers_mutating_the_sets_mid_fanout(self):
        b = PubSubBroker()
        sessions, busy = [], []

        def churn():  # runs inside publish() whenever a subscriber is written to; mutates every set
            if busy:
                return
            busy.append(1)
            try:
                for s in sessions:
                    b.unsubscribe(s, "a")
                    b.subscribe(s, "a")
                    b.psubscribe(s, "p*")
                    b.punsubscribe(s, "p*")
                b.disconnect(sessions[0])
            finally:
                busy.clear()

        for _ in range(4):
            sessions.append(ClientSession(FakeWriter()))
        for s in sessions:
            b.subscribe(s, "a"); b.psubscribe(s, "a*")
            s.writer.on_write = churn
        b.publish("a", b"x")  # must not raise "Set changed size during iteration"
        b.publish("a", b"x")

    def test_duplicate_subscriptions_count_once(self):
        b, w = PubSubBroker(), FakeWriter()
        s = ClientSession(w)
        b.subscribe(s, "a", "a", "b"); b.psubscribe(s, "p*", "p*")
        self.assertEqual((s.sub_count, len(b.channels["a"]), len(b.patterns["p*"])), (3, 1, 1))
        self.assertEqual(b.publish("a", b"m"), 1)
        b.unsubscribe(s, "a", "a")  # double unsubscribe is harmless
        self.assertEqual(s.sub_count, 2)

    def test_unsubscribe_all_with_channels_and_patterns(self):
        b, w = PubSubBroker(), FakeWriter()
        s = ClientSession(w)
        b.subscribe(s, "a", "b"); b.psubscribe(s, "p*", "q*")
        del w.data[:]
        b.unsubscribe(s)
        self.assertEqual(bytes(w.data).count(b"$11\r\nunsubscribe"), 2)
        self.assertEqual((s.sub_count, s.in_pubsub_mode), (2, True))  # patterns still hold the mode
        b.punsubscribe(s)
        self.assertEqual((s.sub_count, s.in_pubsub_mode, b.channels, b.patterns), (0, False, {}, {}))
        del w.data[:]
        b.unsubscribe(s); b.punsubscribe(s)  # nothing subscribed: one nil reply each, no crash
        self.assertEqual(bytes(w.data).count(b"$-1"), 2)


class ServerCase(unittest.IsolatedAsyncioTestCase):
    srv_kwargs = {}

    async def asyncSetUp(self):
        self.srv = await VeloServer("127.0.0.1", 0, **self.srv_kwargs).start()
        self.conns = []

    async def conn(self):
        r, w = await asyncio.open_connection("127.0.0.1", self.srv.port)
        self.conns.append(w)
        return r, w

    async def cmd(self, rw, *args):
        rw[1].write(resp(*[a.encode() if isinstance(a, str) else a for a in args]))
        return await asyncio.wait_for(read_reply(rw[0]), 2)

    async def asyncTearDown(self):
        for w in self.conns:
            w.close()
        await asyncio.wait_for(self.srv.stop(), 10)


class TestServerAudit(ServerCase):
    async def test_duplicate_subscribe_over_tcp(self):
        c, p = await self.conn(), await self.conn()
        c[1].write(resp(b"SUBSCRIBE", b"a", b"a"))
        for _ in range(2):
            self.assertEqual(await asyncio.wait_for(read_reply(c[0]), 2), [b"subscribe", b"a", 1])
        self.assertEqual(await self.cmd(p, "PUBLISH", "a", "m"), 1)
        self.assertEqual(await asyncio.wait_for(read_reply(c[0]), 2), [b"message", b"a", b"m"])

    async def test_valid_commands_before_a_protocol_error_are_executed(self):
        r, w = await self.conn()
        w.write(b"SET a 1\r\nGET a\r\n*1\r\nbad\r\n")
        data = await asyncio.wait_for(r.read(), 2)  # server closes after the error
        self.assertTrue(data.startswith(b"+OK\r\n$1\r\n1\r\n-ERR Protocol error"), data)

    async def test_abrupt_disconnects_are_silent_and_clean(self):
        with self.assertNoLogs("asyncio", "ERROR"):
            for payload in (b"*2\r\n$3\r\nGET\r\n$100\r\nabc", b"*5\r\n", b"SUB", b"\xff\xfe\r\n"):
                r, w = await self.conn()
                w.write(payload); await w.drain()
                w.transport.abort()  # RST
            r, w = await self.conn()  # also: SUBSCRIBE then immediate reset
            w.write(resp(b"SUBSCRIBE", b"x")); await w.drain()
            w.transport.abort()
            await asyncio.sleep(0.1)
            self.assertEqual((self.srv.dispatcher.broker.channels, self._open_writers()), ({}, 0))

    def _open_writers(self):
        return len(self.srv._writers)

    async def test_stop_closes_live_clients_instead_of_hanging(self):
        a, b = await self.conn(), await self.conn()
        await self.cmd(a, "PING")
        b[1].write(resp(b"SUBSCRIBE", b"x")); await asyncio.wait_for(read_reply(b[0]), 2)
        await asyncio.wait_for(self.srv.stop(), 5)  # Python >= 3.12 used to block here forever
        self.assertEqual(await asyncio.wait_for(a[0].read(), 2), b"")
        self.assertEqual(await asyncio.wait_for(b[0].read(), 2), b"")

    async def test_slow_subscriber_is_dropped_and_its_connection_closed(self):
        sub, pub = await self.conn(), await self.conn()
        sub[1].write(resp(b"SUBSCRIBE", b"c")); await asyncio.wait_for(read_reply(sub[0]), 2)
        with mock.patch.object(pubsub, "MAX_OUTPUT_BUFFER", -1):  # any backlog counts as "too far behind"
            self.assertEqual(await self.cmd(pub, "PUBLISH", "c", "m"), 0)
        await asyncio.sleep(0.05)
        self.assertEqual(self.srv.dispatcher.broker.channels, {})
        tail = await asyncio.wait_for(sub[0].read(), 2)  # EOF follows whatever was already delivered
        self.assertIsInstance(tail, bytes)
        self.assertEqual(await asyncio.wait_for(sub[0].read(), 2), b"")


class TestWalFailureOverTCP(ServerCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.srv_kwargs = dict(wal_path=os.path.join(self.tmp.name, "w.wal"), fsync=False)
        await super().asyncSetUp()

    async def test_wal_write_error_is_reported_and_connection_survives(self):
        c = await self.conn()
        self.assertEqual(await self.cmd(c, "SET", "a", "1"), b"OK")
        real = self.srv.engine.wal.file

        class Dead:  # a disk that starts failing
            closed = False
            def write(self, _): raise OSError(28, "No space left on device")
            def truncate(self, _): pass
            def fileno(self): return real.fileno()
            def close(self): real.close()

        self.srv.engine.wal.file = Dead()
        with self.assertLogs("velokv", "ERROR"):
            reply = await self.cmd(c, "SET", "b", "2")
        self.assertEqual(reply, b"ERR persistence failure: No space left on device")
        self.assertEqual(await self.cmd(c, "PING"), b"PONG")  # connection and server are still alive
        self.srv.engine.wal.file = real
        self.assertEqual(await self.cmd(c, "SET", "c", "3"), b"OK")


# ----------------------------------------------------------------------------- WAL
class WalCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = os.path.join(self.tmp.name, "a.wal")

    def open(self, **kw):
        e = DurableStorageEngine(self.path, fsync=False, **kw)
        self.addCleanup(e.close)
        return e


class TestWalAudit(WalCase):
    def test_failed_compaction_leaves_a_working_log(self):
        e = self.open()
        e.set("a", b"1"); e.set("b", b"2", ex=100)
        with mock.patch("velokv.wal.os.replace", side_effect=PermissionError("locked")):
            with self.assertRaises(PermissionError):
                e.compact()
        self.assertFalse(os.path.exists(self.path + ".tmp"))
        e.set("c", b"3")  # the old log must still be open and appendable
        # failure while *writing* the new log (disk full mid-compaction)
        with mock.patch("velokv.wal.frame", side_effect=OSError(28, "No space left")):
            with self.assertRaises(OSError):
                e.compact()
        self.assertFalse(os.path.exists(self.path + ".tmp"))
        e.set("d", b"4"); e.close()
        self.assertEqual(sorted(self.open().map), ["a", "b", "c", "d"])

    def test_torn_append_is_rolled_back_so_later_records_survive(self):
        e = self.open()
        e.set("a", b"1")
        real = e.wal.file

        class Torn:
            closed = False
            def write(self, data):
                real.write(bytes(data)[:6])  # partial frame hits the disk, then the error
                raise OSError(28, "No space left on device")
            def truncate(self, n): real.truncate(n)
            def fileno(self): return real.fileno()
            def close(self): real.close()

        e.wal.file = Torn()
        with self.assertRaises(OSError):
            e.set("b", b"2")
        e.wal.file = real
        e.set("c", b"3"); e.close()
        e2 = self.open()
        self.assertEqual((e2.recovered, e2.get("a"), e2.get("b"), e2.get("c")), (2, b"1", None, b"3"))
        self.assertEqual(os.path.getsize(self.path),  # exactly two whole frames: no garbage in the middle
                         len(frame([b"SET", b"a", b"1"])) + len(frame([b"SET", b"c", b"3"])))

    def test_second_instance_cannot_open_the_same_wal(self):
        e = self.open()
        with self.assertRaises(WALLockedError):
            DurableStorageEngine(self.path, fsync=False)
        e.compact()  # os.replace swaps the inode; the lock must survive that
        with self.assertRaises(WALLockedError):
            DurableStorageEngine(self.path, fsync=False)
        e.close()
        self.open().close()  # released on close
        e3 = self.open()
        e3.close(); e3.close()  # idempotent

    def test_failed_recovery_releases_the_lock(self):
        with mock.patch.object(DurableStorageEngine, "recover", side_effect=RuntimeError("boom")):
            with self.assertRaises(RuntimeError):
                DurableStorageEngine(self.path, fsync=False)
        self.open()

    def test_stale_tmp_is_removed_only_by_the_lock_holder(self):
        e = self.open()
        with open(self.path + ".tmp", "wb") as f:
            f.write(b"in-progress compaction of the live server")
        with self.assertRaises(WALLockedError):  # a second starter must not delete the first one's tmp
            WriteAheadLog(self.path)
        self.assertTrue(os.path.exists(self.path + ".tmp"))
        e.close()
        self.open()
        self.assertFalse(os.path.exists(self.path + ".tmp"))

    def test_hostile_but_crc_valid_records_stop_recovery_cleanly(self):
        good = frame([b"SET", b"a", b"1"])
        for bad in (frame([b"SET", b"b", b"2", b"PXAT", b"notanumber"]), frame([b"DEL"]), frame([b"SET"]),
                    frame([b"SET", b"b", b"2", b"PXAT", b"9" * 400])):
            with open(self.path, "wb") as f:
                f.write(good + bad + frame([b"SET", b"after", b"x"]))
            with self.assertLogs("velokv", "WARNING"):
                e = DurableStorageEngine(self.path, fsync=False)
            self.assertEqual((e.recovered, sorted(e.map)), (1, ["a"]))
            self.assertEqual(os.path.getsize(self.path), len(good))  # truncated at the bad record
            e.close()

    def test_empty_and_degenerate_files(self):
        for content in (b"", b"\x00" * 3, b"\x00" * 8, b"\x00" * 64, b"\xff" * 8,
                        walmod.HEADER.pack(0, 0), walmod.HEADER.pack(0xdeadbeef, 10),
                        walmod.HEADER.pack(0, walmod.MAX_RECORD + 1) + b"x"):
            with open(self.path, "wb") as f:
                f.write(content)
            e = DurableStorageEngine(self.path, fsync=False)
            self.assertEqual((e.recovered, len(e)), (0, 0), content)
            self.assertEqual(os.path.getsize(self.path), 0)
            e.set("k", b"v"); e.close()
            e = DurableStorageEngine(self.path, fsync=False)
            self.assertEqual(e.get("k"), b"v")
            e.close()
            os.remove(self.path)

    def test_pxat_already_expired_and_future_on_replay(self):
        now = time.time()
        with open(self.path, "wb") as f:
            f.write(frame([b"SET", b"dead", b"old"]))
            f.write(frame(walmod.set_argv("dead", b"new", now - 5)))      # expired while the server was down
            f.write(frame(walmod.set_argv("zero", b"v", 0)))              # epoch: long gone
            f.write(frame(walmod.set_argv("live", b"v", now + 1000)))
            f.write(frame([b"SET", b"neg", b"v", b"PXAT", b"-5"]))
        e = self.open()
        self.assertEqual(sorted(e.map), ["live"])
        self.assertIn(e.ttl("live"), (999, 1000))
        self.assertEqual(e.used_memory_bytes, len("live") + 1)
        self.assertEqual(e._ttl_keys, ["live"])

    def test_compaction_roundtrip_matches_memory_and_skips_expired(self):
        e = self.open()
        e.set("keep", b"1"); e.set("soon", b"2", ex=100); e.set("old", b"3", ex=100)
        e.map["old"].expires_at = time.time() - 1  # logically expired but not yet reaped
        e.compact(); e.close()
        e2 = self.open()
        self.assertEqual(sorted(e2.map), ["keep", "soon"])


# ----------------------------------------------------------------------------- CLI / benchmark / README
CLI = os.path.join(ROOT, "velokv_cli.py")


class TestCliAudit(ServerCase):
    async def cli(self, *args, stdin=None, port=None):
        p = await asyncio.create_subprocess_exec(
            sys.executable, CLI, "--port", str(port or self.srv.port), *args,
            stdin=asyncio.subprocess.PIPE if stdin is not None else asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        out, err = await asyncio.wait_for(p.communicate(stdin), 20)
        return p.returncode, out.decode(), err.decode()

    async def test_unclosed_quote_and_empty_cmd_are_clean_errors(self):
        rc, out, err = await self.cli("--cmd", 'SET a "unclosed')
        self.assertEqual((rc, out), (1, ""))
        self.assertIn("error", err); self.assertNotIn("Traceback", err)
        for empty in ("", "   "):  # must not fall through into the interactive REPL
            rc, out, err = await self.cli("--cmd", empty)
            self.assertEqual((rc, out), (1, ""))
            self.assertIn("empty --cmd", err)

    async def test_repl_handles_blank_lines_bad_quotes_and_eof(self):
        rc, out, err = await self.cli(stdin=b"\n   \nSET a 'oops\nPING\nGET missing\n")
        self.assertEqual(rc, 0)
        self.assertIn("(error)", out); self.assertIn("PONG", out); self.assertIn("(nil)", out)
        self.assertNotIn("Traceback", err)

    async def test_subscribe_without_channels_returns_instead_of_hanging(self):
        rc, out, err = await self.cli("--cmd", "SUBSCRIBE")
        self.assertEqual(rc, 0)
        self.assertTrue(out.startswith("(error) ERR wrong number of arguments"), out)

    async def test_multi_megabyte_reply(self):
        big = b"0123456789abcdef" * (3 * 1024 * 1024 // 16)  # 3 MiB, ASCII so char count == byte count
        self.srv.engine.set("big", big)
        rc, out, err = await self.cli("--cmd", "GET big")
        self.assertEqual(rc, 0)
        self.assertEqual(out.replace(chr(13), ""), '"' + big.decode() + '"' + chr(10))

    async def test_server_disconnect_exits_cleanly(self):
        p = await asyncio.create_subprocess_exec(
            sys.executable, CLI, "--port", str(self.srv.port), stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        p.stdin.write(b"PING\n"); await p.stdin.drain()
        line = await asyncio.wait_for(p.stdout.readline(), 5)  # the REPL prompt shares this line
        self.assertTrue(line.strip().endswith(b"PONG"), line)
        await asyncio.wait_for(self.srv.stop(), 5)
        p.stdin.write(b"PING\n"); await p.stdin.drain()
        out, err = await asyncio.wait_for(p.communicate(), 10)
        self.assertEqual(p.returncode, 1)
        self.assertIn(b"connection closed", err); self.assertNotIn(b"Traceback", err)
        self.srv.server = None  # already stopped

    async def test_garbage_and_truncated_replies_are_connection_errors(self):
        async def bad_server(r, w):
            await r.read(100)
            w.write(self.reply); await w.drain(); w.close()

        s = await asyncio.start_server(bad_server, "127.0.0.1", 0)
        port = s.sockets[0].getsockname()[1]
        try:
            for self.reply in (b":abc\r\n", b"$10\r\nabc", b"?what\r\n", b"*2\r\n:1\r\n", b"$x\r\n"):
                rc, out, err = await self.cli("--cmd", "PING", port=port)
                self.assertEqual(rc, 1, self.reply)
                self.assertNotIn("Traceback", err, self.reply)
        finally:
            s.close(); await s.wait_closed()

    async def test_unsubscribe_with_several_names_stays_in_step(self):
        def work():
            c = velokv_cli.RespClient("127.0.0.1", self.srv.port)
            try:
                with mock.patch("builtins.print") as pr:
                    velokv_cli.run(c, ["UNSUBSCRIBE", "a", "b", "c"])  # 3 replies, none subscribed
                    velokv_cli.run(c, ["PING"])
                return [call.args[0] for call in pr.call_args_list]
            finally:
                c.close()

        printed = await asyncio.to_thread(work)
        self.assertEqual(printed[-1], "PONG")
        self.assertEqual(len(printed), 4)


class TestBenchmarkAudit(unittest.TestCase):
    def bench(self, *args):
        return subprocess.run([sys.executable, os.path.join(ROOT, "benchmark.py"), *args],
                              capture_output=True, text=True, timeout=60)

    def test_tiny_runs_do_not_crash(self):
        for args in (("-n", "1"), ("-n", "5", "--batch", "10", "--subscribers", "1"), ("-n", "50")):
            r = self.bench(*args)
            self.assertEqual(r.returncode, 0, (args, r.stderr))
            self.assertNotIn("Traceback", r.stderr)

    def test_invalid_arguments_are_rejected(self):
        for args in (("--batch", "0"), ("-n", "0"), ("--subscribers", "0"), ("-n", "-3")):
            r = self.bench(*args)
            self.assertEqual(r.returncode, 2, args)
            self.assertIn("must be >= 1", r.stderr)


class TestReadmeAccuracy(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(os.path.join(ROOT, "README.md"), encoding="utf-8") as f:
            cls.readme = f.read()

    def help_flags(self, *cmd):
        out = subprocess.run([sys.executable, *cmd, "--help"], capture_output=True, text=True, cwd=ROOT).stdout
        return set(re.findall(r"--[a-z][a-z-]+", out)) - {"--help"}

    def test_every_flag_is_documented_and_every_documented_flag_exists(self):
        real = (self.help_flags("-m", "velokv.server") | self.help_flags("velokv_cli.py")
                | self.help_flags("benchmark.py"))
        documented = set(re.findall(r"--[a-z][a-z-]+", self.readme))
        self.assertEqual(real - documented, set(), "flags missing from README")
        self.assertEqual(documented - real, set(), "README mentions flags that do not exist")

    def test_command_table_matches_registry(self):
        table = [l for l in self.readme.splitlines() if l.startswith("| ") and not l.startswith("| Command")
                 and not l.startswith("|---")]
        listed = {m for l in table for m in re.findall(r"`([A-Z]+)", l.split("|")[1])}
        self.assertEqual(listed - {"NUMSUB", "NUMPAT"}, set(COMMANDS))  # NUMSUB/NUMPAT are PUBSUB subcommands


if __name__ == "__main__":
    unittest.main()
