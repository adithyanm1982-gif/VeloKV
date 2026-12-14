"""Command registry (handler, min_args, max_args, is_write) and dispatcher."""
import logging
import math
import time
from typing import Callable, NamedTuple

from . import __version__
from . import protocol as P
from .pubsub import PubSubBroker
from .storage import MAX_TTL_SECONDS

log = logging.getLogger("velokv")


class CommandError(Exception):
    pass


class QuitSignal(Exception):
    pass


NO_REPLY = object()  # handler already wrote its reply(ies) straight to the client
PUBSUB_ALLOWED = {"SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "PING", "QUIT"}


class Command(NamedTuple):
    handler: Callable
    min_args: int
    max_args: int  # -1 = unlimited
    is_write: bool


COMMANDS = {}


def command(name, min_args=0, max_args=0, is_write=False):
    def deco(fn):
        COMMANDS[name] = Command(fn, min_args, max_args, is_write)
        return fn
    return deco


def _k(b):  # keys/patterns are latin-1 str (lossless for any bytes)
    return b.decode("latin-1")


def _positive(raw):
    try:
        n = float(raw)
    except ValueError:
        n = 0
    if not (math.isfinite(n) and 0 < n <= MAX_TTL_SECONDS):
        raise CommandError("invalid expire time in 'set' command")
    return n


@command("PING", 0, 1)
def ping(ctx, args):
    if ctx.session is not None and ctx.session.in_pubsub_mode:
        return [b"pong", args[0] if args else b""]
    return args[0] if args else P.Simple("PONG")


@command("SET", 2, 4, True)
def set_(ctx, args):
    ex = None
    if len(args) > 2:
        opt = args[2].upper()
        if len(args) != 4 or opt not in (b"EX", b"PX"):
            raise CommandError("syntax error")
        n = _positive(args[3])
        ex = n if opt == b"EX" else n / 1000
    ctx.engine.set(_k(args[0]), args[1], ex)
    return P.OK


@command("GET", 1, 1)
def get(ctx, args):
    return ctx.engine.get(_k(args[0]))


@command("DEL", 1, -1, True)
def del_(ctx, args):
    e = ctx.engine
    # exists() lazily reaps an expired key, so DEL never reports a logically-dead key as deleted
    return sum(1 for a in args if e.exists(_k(a)) and e.delete(_k(a)))


@command("EXISTS", 1, 1)
def exists(ctx, args):
    return int(ctx.engine.exists(_k(args[0])))


@command("EXPIRE", 2, 2, True)
def expire(ctx, args):
    try:
        seconds = int(args[1])
    except ValueError:
        raise CommandError("value is not an integer or out of range") from None
    if seconds > MAX_TTL_SECONDS:
        raise CommandError("invalid expire time in 'expire' command")
    return int(ctx.engine.expire(_k(args[0]), seconds))


@command("TTL", 1, 1)
def ttl(ctx, args):
    return ctx.engine.ttl(_k(args[0]))


@command("PERSIST", 1, 1, True)
def persist(ctx, args):
    return int(ctx.engine.persist(_k(args[0])))


@command("KEYS", 1, 1)
def keys(ctx, args):
    return [k.encode("latin-1") for k in ctx.engine.keys(_k(args[0]))]


@command("DBSIZE")
def dbsize(ctx, args):
    return len(ctx.engine)


@command("INFO")
def info(ctx, args):
    e = ctx.engine
    wal = getattr(e, "wal", None)
    lines = [
        "# Server", f"velokv_version:{__version__}",
        f"uptime_in_seconds:{int(time.time() - ctx.started)}",
        "# Memory", f"used_memory:{e.used_memory_bytes}", f"maxmemory:{e.max_memory_bytes}",
        "# Stats", f"total_commands_processed:{ctx.total_commands}",
        f"keyspace_hits:{e.hits}", f"keyspace_misses:{e.misses}",
        f"evicted_keys:{e.evictions}", f"expired_keys:{e.expired_keys}",
        "# Pubsub", f"pubsub_channels:{len(ctx.broker.channels)}",
        f"pubsub_patterns:{len(ctx.broker.patterns)}",
        "# Persistence", f"wal_enabled:{int(wal is not None)}",
        f"wal_bytes:{e.wal_bytes if wal is not None else 0}",
        "# Keyspace", f"keys:{len(e)}",
    ]
    return "\r\n".join(lines) + "\r\n"


@command("FLUSHDB", 0, 0, True)
def flushdb(ctx, args):
    ctx.engine.flush()
    return P.OK


@command("BGREWRITEAOF")
def bgrewriteaof(ctx, args):
    if not hasattr(ctx.engine, "compact"):
        raise CommandError("WAL is not enabled")
    ctx.engine.compact()  # runs inline on the event loop => atomic w.r.t. other commands
    return P.Simple("Background append only file rewriting started")


def _session(ctx, name):
    if ctx.session is None:
        raise CommandError(f"{name} requires a client connection")
    return ctx.session


@command("SUBSCRIBE", 1, -1)
def subscribe(ctx, args):
    ctx.broker.subscribe(_session(ctx, "SUBSCRIBE"), *map(_k, args))
    return NO_REPLY


@command("UNSUBSCRIBE", 0, -1)
def unsubscribe(ctx, args):
    ctx.broker.unsubscribe(_session(ctx, "UNSUBSCRIBE"), *map(_k, args))
    return NO_REPLY


@command("PSUBSCRIBE", 1, -1)
def psubscribe(ctx, args):
    ctx.broker.psubscribe(_session(ctx, "PSUBSCRIBE"), *map(_k, args))
    return NO_REPLY


@command("PUNSUBSCRIBE", 0, -1)
def punsubscribe(ctx, args):
    ctx.broker.punsubscribe(_session(ctx, "PUNSUBSCRIBE"), *map(_k, args))
    return NO_REPLY


@command("PUBLISH", 2, 2)  # never written to the WAL
def publish(ctx, args):
    return ctx.broker.publish(_k(args[0]), args[1])


@command("PUBSUB", 1, -1)
def pubsub(ctx, args):
    sub, rest, b = args[0].upper(), [_k(a) for a in args[1:]], ctx.broker
    if sub == b"CHANNELS" and len(rest) <= 1:
        return [c.encode("latin-1") for c in b.active_channels(*rest)]
    if sub == b"NUMSUB":
        return [x for c, n in b.numsub(*rest) for x in (c.encode("latin-1"), n)]
    if sub == b"NUMPAT" and not rest:
        return len(b.patterns)
    raise CommandError(f"unknown subcommand or wrong number of arguments for '{_k(args[0])}'")


@command("QUIT")
def quit_(ctx, args):
    raise QuitSignal


class Dispatcher:
    def __init__(self, engine, broker=None):
        self.engine = engine
        self.broker = broker or PubSubBroker()
        self.session = None  # ClientSession of the command being executed (None for plain calls)
        self.started = time.time()
        self.total_commands = 0

    def execute(self, argv, session=None):
        """Run one parsed command. Returns (encoded_response, close_connection); b'' if already pushed."""
        raw = argv[0].decode("latin-1")
        name = raw.upper()
        cmd = COMMANDS.get(name)
        self.session = session
        try:
            if cmd is None:
                raise CommandError(f"unknown command '{raw}'")
            if session is not None and session.in_pubsub_mode and name not in PUBSUB_ALLOWED:
                raise CommandError(f"Can't execute '{name.lower()}': only (P|S)SUBSCRIBE / "
                                   "(P|S)UNSUBSCRIBE / PING / QUIT are allowed in this context")
            n = len(argv) - 1
            if n < cmd.min_args or (cmd.max_args >= 0 and n > cmd.max_args):
                raise CommandError(f"wrong number of arguments for '{name.lower()}' command")
            self.total_commands += 1
            res = cmd.handler(self, argv[1:])
            return (b"" if res is NO_REPLY else P.encode(res)), False
        except QuitSignal:
            return P.encode(P.OK), True
        except CommandError as e:
            return P.encode(P.Error(f"ERR {e}")), False
        except ConnectionError:
            raise  # the client itself is gone: let the connection handler tear down
        except OSError as e:  # WAL / disk failure: report it, keep the connection and the server alive
            log.error("I/O error executing %s: %s", name, e)
            return P.encode(P.Error(f"ERR persistence failure: {e.strerror or e}")), False
        except Exception:  # a handler bug must not kill the connection without a reply
            log.exception("internal error executing %s", name)
            return P.encode(P.Error("ERR internal error")), False
        finally:
            self.session = None
