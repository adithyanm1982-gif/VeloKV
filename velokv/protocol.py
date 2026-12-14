"""RESP2 + inline command parser (fragment-safe) and response encoder."""
import re

MAX_BULK = 512 * 1024 * 1024
MAX_INLINE = 64 * 1024
MAX_HEADER = 32  # longest legal '*<n>' / '$<n>' header line (without CRLF)
_INT = re.compile(rb"-?[0-9]{1,19}")  # strict RESP integer: no '+', '_', whitespace


class ProtocolError(Exception):
    pass


class Simple(str):
    """Encodes as +<str>\\r\\n"""


class Error(str):
    """Encodes as -<str>\\r\\n"""


OK = Simple("OK")


def _clean(s):
    return s.replace("\r", " ").replace("\n", " ")


def encode(value):
    """Simple->+, Error->-, int->:, None->$-1, bytes/str->bulk, list/tuple->array."""
    if isinstance(value, Simple):
        return b"+" + _clean(value).encode() + b"\r\n"
    if isinstance(value, Error):
        return b"-" + _clean(value).encode() + b"\r\n"
    if value is None:
        return b"$-1\r\n"
    if isinstance(value, int):
        return b":%d\r\n" % value
    if isinstance(value, str):
        value = value.encode()
    if isinstance(value, (bytes, bytearray)):
        return b"$%d\r\n%s\r\n" % (len(value), value)
    if isinstance(value, (list, tuple)):
        return b"*%d\r\n" % len(value) + b"".join(encode(v) for v in value)
    raise TypeError(f"cannot encode {type(value).__name__}")


class Parser:
    """feed(bytes) -> list of complete commands (each a list[bytes]); keeps partial data buffered.

    Parsing is incremental: a half-received multibulk keeps its already-parsed arguments, so a
    command delivered in many small TCP reads costs O(total) instead of O(total^2).
    If a protocol error follows commands that were already complete in the same read, those commands
    are still returned and the error is parked in ``self.error`` (raised by the next ``feed``)."""

    def __init__(self):
        self.buf = bytearray()
        self.error = None
        self._reset()

    def _reset(self):
        self._args = None   # args parsed so far for the multibulk in flight (None => between commands)
        self._left = 0      # bulk strings still expected
        self._size = 0      # payload bytes accumulated for the multibulk in flight

    def feed(self, data):
        if self.error is not None:
            raise self.error
        self.buf += data
        commands = []
        try:
            while (cmd := self._parse_one()) is not None:
                if cmd:  # skip empty lines / empty arrays
                    commands.append(cmd)
        except ProtocolError as e:
            self._reset()
            self.buf.clear()
            if not commands:
                raise
            self.error = e
        return commands

    @staticmethod
    def _int(raw, what):
        # bytes.isdigit() is ASCII-only: rejects '+', '_', whitespace; the length cap bounds int() work
        if not (raw.isdigit() and len(raw) <= 19) and not _INT.fullmatch(raw):
            raise ProtocolError(f"invalid {what}")
        return int(raw)

    def _parse_one(self):
        buf = self.buf
        pos = 0  # consumed prefix; trimmed from the buffer once per call, not once per bulk string
        if self._args is None:
            if not buf:
                return None
            if buf[0] != 0x2A:  # inline command
                end = buf.find(b"\n")
                if end < 0:
                    if len(buf) > MAX_INLINE:
                        raise ProtocolError("inline command too long")
                    return None
                if end > MAX_INLINE:
                    raise ProtocolError("inline command too long")
                line = bytes(buf[:end])
                del buf[:end + 1]
                return line.split()
            end = buf.find(b"\r\n", 0, MAX_HEADER + 3)
            if end < 0:
                if len(buf) > MAX_HEADER + 1:
                    raise ProtocolError("invalid multibulk length")
                return None
            count = self._int(buf[1:end], "multibulk length")
            if count > 1024 * 1024:
                raise ProtocolError("invalid multibulk length")
            pos = end + 2
            if count <= 0:
                del buf[:pos]
                return []
            self._args, self._left, self._size = [], count, 0
        args, size = self._args, len(buf)
        while self._left and pos < size:
            if buf[pos] != 0x24:  # '$'
                raise ProtocolError("expected '$' bulk header")
            e = buf.find(b"\r\n", pos, pos + MAX_HEADER + 3)
            if e < 0:
                if size - pos > MAX_HEADER + 1:
                    raise ProtocolError("invalid bulk length")
                break
            n = self._int(buf[pos + 1:e], "bulk length")
            if n < 0 or n > MAX_BULK or self._size + n > MAX_BULK:
                raise ProtocolError("invalid bulk length")
            start = e + 2
            if size < start + n + 2:
                break  # payload incomplete: header stays buffered, re-checked cheaply on the next feed
            if buf[start + n:start + n + 2] != b"\r\n":
                raise ProtocolError("bulk string not terminated by CRLF")
            args.append(bytes(buf[start:start + n]))
            self._size += n
            self._left -= 1
            pos = start + n + 2
        del buf[:pos]
        if self._left:
            return None
        self._args = None
        return args
