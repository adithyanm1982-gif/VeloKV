import asyncio
import os
import tempfile
import time
import unittest

from velokv.commands import Dispatcher
from velokv.server import VeloServer
from velokv.storage import StorageEngine
from velokv.wal import DurableStorageEngine, frame


def run(d, line):
    return d.execute(line.encode().split())[0]


class TestTTL(unittest.TestCase):
    def test_lazy_expiration_all_paths(self):
        deleted = []

        class Hooked(StorageEngine):
            def on_delete(self, k): deleted.append(k)

        s = Hooked()
        s.set("k", b"v", ex=100)
        self.assertIn(s.ttl("k"), (99, 100))

        def expired():
            s.set("k", b"v", ex=100)
            s.map["k"].expires_at = time.time() - 1

        expired(); self.assertIsNone(s.get("k"))
        expired(); self.assertFalse(s.exists("k"))
        expired(); self.assertEqual(s.keys("*"), [])
        expired(); self.assertEqual(len(s), 0)  # accurate count before any deletion
        self.assertEqual(s.ttl("k"), -2)        # ttl triggers the lazy delete
        self.assertEqual((s.expired_keys, s.used_memory_bytes, deleted.count("k")), (4, 0, 4))

    def test_overwrite_clears_ttl(self):
        s = StorageEngine()
        s.set("k", b"v", ex=100)
        s.set("k", b"w")
        self.assertEqual(s.ttl("k"), -1)

    def test_expire_ttl_persist_commands(self):
        d = Dispatcher(StorageEngine())
        r = lambda c: run(d, c)
        r("SET k v")
        self.assertEqual(r("TTL k"), b":-1\r\n")
        self.assertEqual(r("EXPIRE k 100"), b":1\r\n")
        self.assertIn(r("TTL k"), (b":100\r\n", b":99\r\n"))
        self.assertEqual(r("PERSIST k"), b":1\r\n")
        self.assertEqual((r("PERSIST k"), r("PERSIST nope")), (b":0\r\n", b":0\r\n"))
        self.assertEqual((r("EXPIRE nope 5"), r("TTL nope")), (b":0\r\n", b":-2\r\n"))
        self.assertEqual((r("EXPIRE k 0"), r("EXISTS k")), (b":1\r\n", b":0\r\n"))

    def test_set_options(self):
        d = Dispatcher(StorageEngine())
        r = lambda c: run(d, c)
        self.assertEqual(r("SET a 1 ex 10"), b"+OK\r\n")
        self.assertIn(r("TTL a"), (b":10\r\n", b":9\r\n"))
        r("SET a 1 PX 5000")
        self.assertIn(r("TTL a"), (b":5\r\n", b":4\r\n"))
        for bad in ("SET a 1 EX 0", "SET a 1 EX abc", "SET a 1 PX -5", "SET a 1 EX nan"):
            self.assertEqual(r(bad), b"-ERR invalid expire time in 'set' command\r\n")
        for bad in ("SET a 1 EX", "SET a 1 FOO 5"):
            self.assertEqual(r(bad), b"-ERR syntax error\r\n")

    def test_purge_expired(self):
        s = StorageEngine()
        for i in range(60):
            s.set(f"k{i}", b"v", ex=100)
        for i in range(50):
            s.map[f"k{i}"].expires_at = time.time() - 1
        self.assertEqual(sum(s.purge_expired() for _ in range(10)), 50)
        self.assertEqual((len(s.map), len(s._ttl_keys), s.expired_keys), (10, 10, 50))


class TestActiveExpiry(unittest.IsolatedAsyncioTestCase):
    async def test_background_purge(self):
        srv = await VeloServer("127.0.0.1", 0, purge_interval=0.02).start()
        srv.engine.set("k", b"v", ex=0.03)
        await asyncio.sleep(0.3)
        self.assertNotIn("k", srv.engine.map)  # removed without any client access
        self.assertEqual(srv.engine.expired_keys, 1)
        await srv.stop()
        self.assertIsNone(srv._purge_task)


class TestWAL(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = os.path.join(self.tmp.name, "t.wal")

    def open(self, fsync=False):
        e = DurableStorageEngine(self.path, fsync=fsync)
        self.addCleanup(e.close)
        return e

    def test_recovery_state_ttl_and_expired(self):
        e = self.open(fsync=True)
        e.set("a", b"1"); e.set("b", b"2", ex=100); e.set("c", b"3", ex=0.05)
        e.set("d", b"4"); e.delete("d"); e.set("a", b"10")
        e.set("k", b"old"); e.set("k", b"new", ex=0.05)
        time.sleep(0.1)
        e.close()
        e2 = self.open()
        self.assertEqual(e2.get("a"), b"10")
        self.assertIn(e2.ttl("b"), (99, 100))
        for gone in ("c", "d", "k"):
            self.assertNotIn(gone, e2.map)
        e2.flush(); e2.close()
        self.assertEqual(len(self.open()), 0)

    def test_expiry_and_eviction_are_logged(self):
        e = DurableStorageEngine(self.path, max_memory_bytes=10, fsync=False)
        e.set("a", b"1234"); e.set("b", b"1234"); e.set("c", b"1234")  # evicts a
        e.close()
        e2 = DurableStorageEngine(self.path, max_memory_bytes=10, fsync=False)
        self.addCleanup(e2.close)
        self.assertEqual(sorted(e2.map), ["b", "c"])

    def test_torn_and_corrupt_trailing_frames(self):
        e = self.open()
        e.set("a", b"1"); e.set("b", b"2")
        e.close()
        good, frames = os.path.getsize(self.path), 2
        bad_crc = bytearray(frame([b"SET", b"x", b"9"]))
        bad_crc[0] ^= 0xFF
        for junk in (frame([b"SET", b"c", b"3"])[:-3], frame([b"SET", b"c", b"3"])[:3], bytes(bad_crc),
                     frame([b"SET", b"c", b"3"])[:-1] + b"\x00"):
            with open(self.path, "ab") as f:
                f.write(junk)
            e = self.open()
            self.assertEqual((e.recovered, sorted(e.map)), (frames, ["a", "b"]))
            self.assertEqual(os.path.getsize(self.path), good)  # truncated back
            e.set("c", b"3"); e.close()
            e = self.open()
            self.assertEqual(e.recovered, frames + 1)  # log still appendable + valid
            e.delete("c"); e.close()
            good, frames = os.path.getsize(self.path), frames + 2

    def test_compaction(self):
        e = self.open()
        for i in range(200):
            e.set("k", b"value-%d" % i)
        e.set("t", b"ttl", ex=100); e.set("gone", b"x"); e.delete("gone")
        e.set("x1", b"1"); e.set("x2", b"2"); e.get("x1")
        order = [n.key for n in e.lru]
        before = e.wal_bytes
        e.compact()
        self.assertLess(e.wal_bytes, before // 10)
        self.assertFalse(os.path.exists(self.path + ".tmp"))
        e.set("z", b"1")  # appended to the NEW log
        e.close()
        e2 = self.open()
        self.assertEqual([n.key for n in e2.lru][1:], order)  # LRU order preserved; z newest
        self.assertEqual((e2.get("k"), e2.get("z")), (b"value-199", b"1"))
        self.assertIn(e2.ttl("t"), (99, 100))
        self.assertNotIn("gone", e2.map)
    def test_commands_and_info(self):
        d = Dispatcher(self.open())
        self.assertEqual(run(d, "BGREWRITEAOF"), b"+Background append only file rewriting started\r\n")
        info = run(d, "INFO")
        for field in (b"wal_enabled:1", b"wal_bytes:", b"expired_keys:0"):
            self.assertIn(field, info)
        plain = Dispatcher(StorageEngine())
        self.assertIn(b"wal_enabled:0", run(plain, "INFO"))
        self.assertTrue(run(plain, "BGREWRITEAOF").startswith(b"-ERR"))

    def test_hooks_receive_expires_at(self):
        seen = []

        class Hooked(StorageEngine):
            def on_set(self, k, v, exp=None): seen.append(exp)

        s = Hooked()
        s.set("k", b"v", ex=50); s.set("k", b"v"); s.set("k", b"v", ex=5); s.expire("k", 9); s.persist("k")
        self.assertEqual([x is not None for x in seen], [True, False, True, True, False])


class TestServerRestart(unittest.IsolatedAsyncioTestCase):
    async def roundtrip(self, path, data, n):
        srv = await VeloServer("127.0.0.1", 0, wal_path=path, fsync=False).start()
        r, w = await asyncio.open_connection("127.0.0.1", srv.port)
        w.write(data)
        out = await asyncio.wait_for(r.readexactly(n), 2)
        w.close()
        await srv.stop()
        return out

    async def test_data_survives_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "s.wal")
            self.assertEqual(await self.roundtrip(path, b"SET k v EX 100\r\n", 5), b"+OK\r\n")
            self.assertEqual(await self.roundtrip(path, b"GET k\r\n", 7), b"$1\r\nv\r\n")
            self.assertEqual((await self.roundtrip(path, b"TTL k\r\n", 5))[:1], b":")


if __name__ == "__main__":
    unittest.main()
