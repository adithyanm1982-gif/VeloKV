import asyncio
import os
import sys
import tempfile
import unittest

import velokv_cli
from benchmark import read_reply, resp
from velokv.commands import COMMANDS, Dispatcher
from velokv.pubsub import ClientSession, PubSubBroker
from velokv.server import VeloServer
from velokv.storage import StorageEngine
from velokv.wal import DurableStorageEngine

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESTRICTED = (b"ERR Can't execute '%s': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT "
              b"are allowed in this context")


class Client:
    def __init__(self, r, w):
        self.r, self.w = r, w

    async def cmd(self, *args):
        self.w.write(resp(*[a.encode() if isinstance(a, str) else a for a in args]))
        return await self.read()

    async def read(self):
        return await asyncio.wait_for(read_reply(self.r), 2)


class ServerCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.srv = await VeloServer("127.0.0.1", 0).start()
        self.broker = self.srv.dispatcher.broker
        self.clients = []

    async def client(self):
        c = Client(*await asyncio.open_connection("127.0.0.1", self.srv.port))
        self.clients.append(c)
        return c

    async def asyncTearDown(self):
        for c in self.clients:
            c.w.close()
        await self.srv.stop()


class TestPubSubTCP(ServerCase):
    async def test_fanout_exact_and_pattern(self):
        s1, s2, s3, pub = [await self.client() for _ in range(4)]
        self.assertEqual(await s1.cmd("SUBSCRIBE", "a", "b"), [b"subscribe", b"a", 1])
        self.assertEqual(await s1.read(), [b"subscribe", b"b", 2])
        self.assertEqual(await s2.cmd("PSUBSCRIBE", "a*"), [b"psubscribe", b"a*", 1])
        self.assertEqual(await s3.cmd("SUBSCRIBE", "a"), [b"subscribe", b"a", 1])
        self.assertEqual(await pub.cmd("PUBLISH", "a", b"l1\r\nl2"), 3)  # s1 + s3 exact, s2 pattern
        self.assertEqual(await s1.read(), [b"message", b"a", b"l1\r\nl2"])
        self.assertEqual(await s3.read(), [b"message", b"a", b"l1\r\nl2"])
        self.assertEqual(await s2.read(), [b"pmessage", b"a*", b"a", b"l1\r\nl2"])
        self.assertEqual(await pub.cmd("PUBLISH", "b", "x"), 1)
        self.assertEqual(await s1.read(), [b"message", b"b", b"x"])
        self.assertEqual(await pub.cmd("PUBLISH", "nobody", "x"), 0)

    async def test_pubsub_introspection(self):
        s1, s2, q = [await self.client() for _ in range(3)]
        await s1.cmd("SUBSCRIBE", "a", "b"); await s1.read()
        await s2.cmd("SUBSCRIBE", "a")
        self.assertEqual(await s2.cmd("PSUBSCRIBE", "p*"), [b"psubscribe", b"p*", 2])
        self.assertEqual(sorted(await q.cmd("PUBSUB", "CHANNELS")), [b"a", b"b"])
        self.assertEqual(await q.cmd("PUBSUB", "CHANNELS", "b*"), [b"b"])
        self.assertEqual(await q.cmd("PUBSUB", "NUMSUB", "a", "b", "zz"), [b"a", 2, b"b", 1, b"zz", 0])
        self.assertEqual(await q.cmd("PUBSUB", "NUMPAT"), 1)
        self.assertTrue((await q.cmd("PUBSUB", "BOGUS")).startswith(b"ERR"))
        self.assertIn(b"pubsub_channels:2", await q.cmd("INFO"))

    async def test_unsubscribe_leaves_subscriber_mode(self):
        c = await self.client()
        await c.cmd("SUBSCRIBE", "a", "b"); await c.read()
        self.assertEqual(await c.cmd("PSUBSCRIBE", "p*"), [b"psubscribe", b"p*", 3])
        self.assertEqual(await c.cmd("UNSUBSCRIBE", "a"), [b"unsubscribe", b"a", 2])
        self.assertEqual(await c.cmd("UNSUBSCRIBE"), [b"unsubscribe", b"b", 1])
        self.assertEqual(await c.cmd("UNSUBSCRIBE"), [b"unsubscribe", None, 1])  # pattern remains
        self.assertEqual(await c.cmd("PUNSUBSCRIBE"), [b"punsubscribe", b"p*", 0])
        self.assertEqual(await c.cmd("PUNSUBSCRIBE"), [b"punsubscribe", None, 0])
        self.assertEqual(await c.cmd("SET", "k", "v"), b"OK")  # normal commands work again
        self.assertEqual((self.broker.channels, self.broker.patterns), ({}, {}))

    async def test_subscriber_mode_restriction(self):
        c = await self.client()
        await c.cmd("SUBSCRIBE", "x")
        self.assertEqual(await c.cmd("GET", "k"), RESTRICTED % b"get")
        self.assertEqual(await c.cmd("PUBLISH", "x", "m"), RESTRICTED % b"publish")
        self.assertEqual(await c.cmd("PING"), [b"pong", b""])
        self.assertEqual(await c.cmd("PING", "hi"), [b"pong", b"hi"])
        self.assertEqual(await c.cmd("SUBSCRIBE", "y"), [b"subscribe", b"y", 2])  # still allowed
        self.assertEqual(await c.cmd("QUIT"), b"OK")
        self.assertEqual(await c.r.read(), b"")  # server closed the connection

    async def test_disconnect_cleanup(self):
        c, other = await self.client(), await self.client()
        await c.cmd("SUBSCRIBE", "a"); await c.cmd("PSUBSCRIBE", "p*")
        c.w.close()
        for _ in range(50):
            if not self.broker.channels and not self.broker.patterns:
                break
            await asyncio.sleep(0.02)
        self.assertEqual((self.broker.channels, self.broker.patterns), ({}, {}))
        self.assertEqual(await other.cmd("PUBLISH", "a", "x"), 0)

    async def test_replies_and_pushes_stay_ordered(self):
        c = await self.client()
        c.w.write(b"PING\r\nSUBSCRIBE x\r\n")
        self.assertEqual(await c.read(), b"PONG")
        self.assertEqual(await c.read(), [b"subscribe", b"x", 1])


class FakeWriter:
    def __init__(self):
        self.data, self.closing = bytearray(), False

    def write(self, d): self.data += d
    def is_closing(self): return self.closing


class TestBrokerUnit(unittest.TestCase):
    def test_dead_subscriber_is_cleaned_on_publish(self):
        b, w = PubSubBroker(), FakeWriter()
        s = ClientSession(w)
        b.subscribe(s, "a"); b.psubscribe(s, "p*")
        self.assertEqual(b.publish("a", b"x"), 1)
        self.assertIn(b"message", bytes(w.data))
        w.closing = True
        self.assertEqual(b.publish("a", b"x"), 0)
        self.assertEqual((b.channels, b.patterns, s.in_pubsub_mode), ({}, {}, False))

    def test_dispatcher_compat_wal_untouched_and_info(self):
        with tempfile.TemporaryDirectory() as tmp:
            e = DurableStorageEngine(os.path.join(tmp, "p.wal"), fsync=False)
            try:
                d, before = Dispatcher(e), e.wal_bytes
                self.assertEqual(d.execute([b"PUBLISH", b"c", b"m"]), (b":0\r\n", False))  # no session arg
                self.assertEqual(e.wal_bytes, before)
                self.assertFalse(COMMANDS["PUBLISH"].is_write)
                self.assertTrue(d.execute([b"SUBSCRIBE", b"c"])[0].startswith(b"-ERR"))  # needs a connection
                info = d.execute([b"INFO"])[0]
                self.assertIn(b"pubsub_channels:0\r\npubsub_patterns:0", info)
                self.assertIn(b"# Persistence", info)
            finally:
                e.close()


class TestCLI(ServerCase):
    async def cli(self, cmd, port=None):
        p = await asyncio.create_subprocess_exec(
            sys.executable, os.path.join(ROOT, "velokv_cli.py"), "--port", str(port or self.srv.port),
            "--cmd", cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        out, err = await asyncio.wait_for(p.communicate(), 10)
        return p.returncode, out.decode().replace(chr(13), ""), err.decode().replace(chr(13), "")

    async def test_one_shot_commands(self):
        self.assertEqual(await self.cli('SET a "hello world"'), (0, "OK\n", ""))
        self.assertEqual((await self.cli("GET a"))[1], '"hello world"\n')
        self.assertEqual((await self.cli("DBSIZE"))[1], "(integer) 1\n")
        self.assertEqual((await self.cli("GET nope"))[1], "(nil)\n")
        self.assertEqual((await self.cli("KEYS *"))[1], '1) "a"\n')
        self.assertEqual((await self.cli("bogus"))[1], "(error) ERR unknown command 'bogus'\n")

    async def test_quoted_publish_reaches_subscriber(self):
        sub = await self.client()
        await sub.cmd("SUBSCRIBE", "alerts")
        rc, out, _ = await self.cli('PUBLISH alerts "Server down"')
        self.assertEqual((rc, out), (0, "(integer) 1\n"))
        self.assertEqual(await sub.read(), [b"message", b"alerts", b"Server down"])

    async def test_connection_failure_exit_code(self):
        rc, _, err = await self.cli("PING", port=1)
        self.assertNotEqual(rc, 0)
        self.assertIn("Could not connect", err)

    def test_formatting(self):
        self.assertEqual(velokv_cli.fmt([b"a", [1, None]]), '1) "a"\n2) 1) (integer) 1\n   2) (nil)')
        self.assertEqual(velokv_cli.fmt([]), "(empty array)")


if __name__ == "__main__":
    unittest.main()
