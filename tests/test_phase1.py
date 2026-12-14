import asyncio
import unittest

from velokv.commands import Dispatcher
from velokv.protocol import Error, Parser, ProtocolError, Simple, encode
from velokv.server import VeloServer
from velokv.storage import StorageEngine


class TestStorage(unittest.TestCase):
    def test_get_set_delete_and_memory(self):
        s = StorageEngine()
        self.assertIsNone(s.get("a"))
        s.set("a", b"123")
        self.assertEqual((s.get("a"), s.used_memory_bytes), (b"123", 4))
        s.set("a", b"1")  # update shrinks
        self.assertEqual(s.used_memory_bytes, 2)
        self.assertTrue(s.delete("a"))
        self.assertFalse(s.delete("a"))
        self.assertEqual((s.used_memory_bytes, len(s)), (0, 0))

    def test_lru_eviction_order(self):
        s = StorageEngine(max_memory_bytes=12)  # each entry = 4 bytes
        for k in "abc":
            s.set(k, b"123")
        s.get("a")  # a becomes MRU, b is LRU
        s.set("d", b"123")
        self.assertEqual(sorted(s.map), ["a", "c", "d"])
        self.assertEqual(s.evictions, 1)
        self.assertEqual([n.key for n in s.lru], ["d", "a", "c"])
        self.assertLessEqual(s.used_memory_bytes, 12)

    def test_oversized_value_not_retained(self):
        s = StorageEngine(max_memory_bytes=5)
        s.set("k", b"too-long-value")
        self.assertEqual((len(s), s.used_memory_bytes), (0, 0))

    def test_hooks_keys_flush(self):
        calls = []

        class Hooked(StorageEngine):
            def on_set(self, k, v, exp=None): calls.append(("set", k, v))
            def on_delete(self, k): calls.append(("del", k))

        s = Hooked()
        s.set("user:1", b"x"); s.set("user:2", b"y"); s.set("other", b"z")
        s.delete("other")
        self.assertEqual(calls[-1], ("del", "other"))
        self.assertEqual(sorted(s.keys("user:*")), ["user:1", "user:2"])
        s.flush()
        self.assertEqual((len(s), s.used_memory_bytes), (0, 0))


class TestProtocol(unittest.TestCase):
    def test_resp_inline_and_fragments(self):
        p = Parser()
        self.assertEqual(p.feed(b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\nPING\r\n"),
                         [[b"SET", b"a", b"1"], [b"PING"]])
        self.assertEqual(p.feed(b"*2\r\n$3\r\nGE"), [])
        self.assertEqual(p.feed(b"T\r\n$1\r"), [])
        self.assertEqual(p.feed(b"\na\r\nSET b "), [[b"GET", b"a"]])
        self.assertEqual(p.feed(b"2\r\n"), [[b"SET", b"b", b"2"]])

    def test_binary_safe_bulk_and_errors(self):
        self.assertEqual(Parser().feed(b"*1\r\n$4\r\na\r\nb\r\n"), [[b"a\r\nb"]])
        with self.assertRaises(ProtocolError):
            Parser().feed(b"*1\r\n:5\r\n")

    def test_encode(self):
        self.assertEqual(encode(Simple("OK")), b"+OK\r\n")
        self.assertEqual(encode(Error("ERR x")), b"-ERR x\r\n")
        self.assertEqual(encode(5), b":5\r\n")
        self.assertEqual(encode(b"hi"), b"$2\r\nhi\r\n")
        self.assertEqual(encode(None), b"$-1\r\n")
        self.assertEqual(encode([b"a", 1]), b"*2\r\n$1\r\na\r\n:1\r\n")


class TestCommands(unittest.TestCase):
    def run_cmd(self, d, line):
        return d.execute(line.encode().split())[0]

    def test_commands(self):
        d = Dispatcher(StorageEngine())
        r = lambda c: self.run_cmd(d, c)
        self.assertEqual(r("ping"), b"+PONG\r\n")
        self.assertEqual(r("SET a 1"), b"+OK\r\n")
        self.assertEqual(r("GET a"), b"$1\r\n1\r\n")
        self.assertEqual(r("GET nope"), b"$-1\r\n")
        self.assertEqual(r("EXISTS a"), b":1\r\n")
        r("SET b 2")
        self.assertEqual(r("DBSIZE"), b":2\r\n")
        self.assertEqual(r("KEYS *"), b"*2\r\n$1\r\na\r\n$1\r\nb\r\n")
        self.assertEqual(r("DEL a b c"), b":2\r\n")
        self.assertIn(b"used_memory:0", r("INFO"))
        r("SET z 1")
        self.assertEqual(r("FLUSHDB"), b"+OK\r\n")
        self.assertEqual(r("DBSIZE"), b":0\r\n")
        self.assertEqual(d.execute([b"QUIT"]), (b"+OK\r\n", True))

    def test_errors(self):
        d = Dispatcher(StorageEngine())
        self.assertTrue(self.run_cmd(d, "GET").startswith(b"-ERR wrong number"))
        self.assertTrue(self.run_cmd(d, "NOPE").startswith(b"-ERR unknown command"))


class TestTCP(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.srv = await VeloServer("127.0.0.1", 0, 1024).start()
        self.r, self.w = await asyncio.open_connection("127.0.0.1", self.srv.port)

    async def asyncTearDown(self):
        self.w.close()
        await self.srv.stop()

    async def ask(self, data, n):
        self.w.write(data)
        return await asyncio.wait_for(self.r.readexactly(n), 2)

    async def test_roundtrip_fragmented_and_pipelined(self):
        self.assertEqual(await self.ask(b"SET a 1\r\n", 5), b"+OK\r\n")
        self.w.write(b"*2\r\n$3\r\nGE"); await self.w.drain()
        await asyncio.sleep(0.05)
        self.assertEqual(await self.ask(b"T\r\n$1\r\na\r\n", 7), b"$1\r\n1\r\n")
        self.assertEqual(await self.ask(b"PING\r\nDBSIZE\r\n", 11), b"+PONG\r\n:1\r\n")

    async def test_quit_closes_and_protocol_error(self):
        self.assertEqual(await self.ask(b"QUIT\r\n", 5), b"+OK\r\n")
        self.assertEqual(await asyncio.wait_for(self.r.read(), 2), b"")
        r, w = await asyncio.open_connection("127.0.0.1", self.srv.port)
        w.write(b"*1\r\nbad\r\n")
        self.assertTrue((await asyncio.wait_for(r.readline(), 2)).startswith(b"-ERR Protocol error"))
        w.close()

    async def test_eviction_over_tcp(self):
        for i in range(20):
            await self.ask(b"SET key%d %s\r\n" % (i, b"x" * 100), 5)
        self.w.write(b"INFO\r\n"); await self.w.drain()
        info = (await asyncio.wait_for(self.r.readuntil(b"# Keyspace"), 2))
        self.assertIn(b"evicted_keys:", info)
        self.assertNotIn(b"evicted_keys:0", info)


if __name__ == "__main__":
    unittest.main()
