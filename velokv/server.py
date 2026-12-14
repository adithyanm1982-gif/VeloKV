"""Asyncio TCP server (+ pub/sub sessions). Run: python -m velokv.server --host 127.0.0.1 --port 6379 --max-memory 67108864
[--wal-path velokv.wal | none] [--no-fsync]"""
import argparse
import asyncio
import contextlib
import logging

from .commands import Dispatcher
from .pubsub import ClientSession
from .protocol import Error, Parser, ProtocolError, encode
from .storage import DEFAULT_MAX_MEMORY, StorageEngine
from .wal import DurableStorageEngine


class VeloServer:
    def __init__(self, host="127.0.0.1", port=6379, max_memory=DEFAULT_MAX_MEMORY, engine=None,
                 wal_path=None, fsync=True, purge_interval=0.2):
        self.host, self.port, self.purge_interval = host, port, purge_interval
        # A WAL engine recovers from disk right here, i.e. before any socket is opened.
        self.engine = engine or (DurableStorageEngine(wal_path, max_memory, fsync) if wal_path
                                 else StorageEngine(max_memory))
        self.dispatcher = Dispatcher(self.engine)
        self.server = None
        self._purge_task = None
        self._writers = set()  # live client connections, so stop() can close them

    async def handle_client(self, reader, writer):
        parser, session = Parser(), ClientSession(writer)
        self._writers.add(writer)
        try:
            while data := await reader.read(65536):
                try:
                    commands = parser.feed(data)
                except ProtocolError as e:
                    writer.write(encode(Error(f"ERR Protocol error: {e}")))
                    await writer.drain()
                    break
                close = False
                for argv in commands:  # replies and pub/sub pushes share writer => strict ordering
                    resp, close = self.dispatcher.execute(argv, session)
                    if resp:
                        writer.write(resp)
                    if close:
                        break
                if not close and parser.error is not None:  # commands before the bad bytes already ran
                    writer.write(encode(Error(f"ERR Protocol error: {parser.error}")))
                    close = True
                await writer.drain()
                if close:
                    break
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self._writers.discard(writer)
            self.dispatcher.broker.disconnect(session)
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:  # ConnectionError and friends (e.g. ETIMEDOUT) during teardown
                pass

    async def _purge_loop(self):
        while True:
            await asyncio.sleep(self.purge_interval)
            self.engine.purge_expired()

    async def start(self):
        self.server = await asyncio.start_server(self.handle_client, self.host, self.port)
        self.port = self.server.sockets[0].getsockname()[1]  # resolves port 0
        self._purge_task = asyncio.create_task(self._purge_loop())
        return self

    async def serve_forever(self):
        if self.server is None:
            await self.start()
        wal = f", WAL recovered {self.engine.recovered} records" if hasattr(self.engine, "wal") else ""
        print(f"VeloKV listening on {self.host}:{self.port}{wal}", flush=True)
        try:
            async with self.server:
                await self.server.serve_forever()
        finally:
            await self.stop()

    async def stop(self):
        if self._purge_task:
            self._purge_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._purge_task
            self._purge_task = None
        if self.server:
            self.server.close()  # stop accepting; on Python >= 3.12 wait_closed() also waits for clients
            for w in list(self._writers):
                w.close()
            try:
                await asyncio.wait_for(self.server.wait_closed(), 5)
            except asyncio.TimeoutError:  # a peer that will not drain its buffer: cut it off
                for w in list(self._writers):
                    w.transport.abort()
                await self.server.wait_closed()
        if hasattr(self.engine, "close"):
            self.engine.close()


def main(argv=None):
    ap = argparse.ArgumentParser(prog="velokv.server", description="VeloKV server")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=6379)
    ap.add_argument("--max-memory", type=int, default=DEFAULT_MAX_MEMORY, help="bytes")
    ap.add_argument("--wal-path", default="velokv.wal", help="WAL file; '' or 'none' disables")
    ap.add_argument("--no-fsync", action="store_true", help="skip fsync after each WAL write")
    a = ap.parse_args(argv)
    if a.max_memory < 0:
        ap.error("--max-memory must be >= 0")
    wal = None if a.wal_path.strip().lower() in ("", "none") else a.wal_path
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(VeloServer(a.host, a.port, a.max_memory, wal_path=wal, fsync=not a.no_fsync).serve_forever())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
