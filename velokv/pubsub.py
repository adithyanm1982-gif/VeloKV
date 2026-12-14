"""Pub/Sub: per-connection ClientSession + PubSubBroker (exact channels and glob patterns)."""
from fnmatch import fnmatchcase

from .protocol import encode

MAX_OUTPUT_BUFFER = 16 * 1024 * 1024  # drop subscribers that fall this far behind


class ClientSession:
    def __init__(self, writer):
        self.writer = writer
        self.channels = set()
        self.patterns = set()

    @property
    def in_pubsub_mode(self):
        return bool(self.channels or self.patterns)

    @property
    def sub_count(self):
        return len(self.channels) + len(self.patterns)

    def push(self, value):
        """Write one encoded RESP value straight to the client; ConnectionError if it is gone/stuck."""
        if self.writer.is_closing():
            raise ConnectionError("client closed")
        transport = getattr(self.writer, "transport", None)
        if transport is not None and transport.get_write_buffer_size() > MAX_OUTPUT_BUFFER:
            raise ConnectionError("client output buffer limit reached")
        self.writer.write(encode(value))


class PubSubBroker:
    def __init__(self):
        self.channels = {}  # channel -> set[ClientSession]
        self.patterns = {}  # glob pattern -> set[ClientSession]

    def _sub(self, table, attr, kind, session, names):
        for n in names:
            table.setdefault(n, set()).add(session)
            getattr(session, attr).add(n)
            session.push([kind, n.encode("latin-1"), session.sub_count])

    def _unsub(self, table, attr, kind, session, names):
        mine = getattr(session, attr)
        names = names or sorted(mine)  # no args => everything
        if not names:
            return session.push([kind, None, session.sub_count])
        for n in names:
            mine.discard(n)
            bucket = table.get(n)
            if bucket is not None:
                bucket.discard(session)
                if not bucket:
                    del table[n]
            session.push([kind, n.encode("latin-1"), session.sub_count])

    def subscribe(self, session, *channels):
        self._sub(self.channels, "channels", b"subscribe", session, channels)

    def unsubscribe(self, session, *channels):
        self._unsub(self.channels, "channels", b"unsubscribe", session, channels)

    def psubscribe(self, session, *patterns):
        self._sub(self.patterns, "patterns", b"psubscribe", session, patterns)

    def punsubscribe(self, session, *patterns):
        self._unsub(self.patterns, "patterns", b"punsubscribe", session, patterns)

    def _send(self, session, value):
        try:
            session.push(value)
            return 1
        except (OSError, RuntimeError):  # ConnectionError is an OSError
            self.disconnect(session)
            transport = getattr(session.writer, "transport", None)
            if transport is not None and not transport.is_closing():
                transport.abort()  # dropped for real: a stuck client must not linger as a silent zombie
            return 0

    def publish(self, channel, message):
        """Fan out to exact + pattern subscribers; returns number of deliveries."""
        cb, sent = channel.encode("latin-1"), 0
        for s in list(self.channels.get(channel, ())):
            sent += self._send(s, [b"message", cb, message])
        for pat, sessions in list(self.patterns.items()):
            if fnmatchcase(channel, pat):
                for s in list(sessions):
                    sent += self._send(s, [b"pmessage", pat.encode("latin-1"), cb, message])
        return sent

    def active_channels(self, pattern="*"):
        return [c for c in self.channels if fnmatchcase(c, pattern)]

    def numsub(self, *channels):
        return [(c, len(self.channels.get(c, ()))) for c in channels]

    def disconnect(self, session):
        for table, attr in ((self.channels, "channels"), (self.patterns, "patterns")):
            mine = getattr(session, attr)
            for n in mine:
                bucket = table.get(n)
                if bucket is not None:
                    bucket.discard(session)
                    if not bucket:
                        del table[n]
            mine.clear()
