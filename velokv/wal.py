"""Write-ahead log: [crc32:u32][len:u32][RESP2 array payload] frames, crash recovery, compaction."""
import logging
import os
import struct
import time
import zlib

from .protocol import Parser, ProtocolError, encode
from .storage import DEFAULT_MAX_MEMORY, StorageEngine

HEADER = struct.Struct(">II")  # crc32(payload), payload_len
MAX_RECORD = 512 * 1024 * 1024
log = logging.getLogger("velokv")


class WALLockedError(OSError):
    """Another engine/process already has this WAL open."""


def frame(argv):
    payload = encode(list(argv))
    return HEADER.pack(zlib.crc32(payload), len(payload)) + payload


def set_argv(key, value, expires_at=None):
    """SET key val [PXAT <absolute unix ms>] - absolute so downtime counts against the TTL."""
    argv = [b"SET", key.encode("latin-1"), value]
    if expires_at is not None:
        argv += [b"PXAT", b"%d" % int(expires_at * 1000)]
    return argv


class WriteAheadLog:
    def __init__(self, path, fsync=True):
        self.path, self.fsync, self.file = path, fsync, None
        self.tmp_path = path + ".tmp"
        self._offset = 0
        self._lock = None
        self._acquire_lock()  # before touching any file: two writers on one log would corrupt it
        if os.path.exists(self.tmp_path):  # leftover from an interrupted compaction
            os.remove(self.tmp_path)

    # The lock lives on a side file because compaction replaces the WAL inode (a lock on the WAL itself
    # would silently vanish at os.replace). flock on POSIX, msvcrt.locking on Windows; released on close().
    def _acquire_lock(self):
        f = open(self.path + ".lock", "a+b")
        try:
            if os.name == "nt":
                import msvcrt
                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            f.close()
            raise WALLockedError(f"WAL '{self.path}' is in use by another VeloKV instance") from None
        self._lock = f

    def _release_lock(self):
        f, self._lock = self._lock, None
        if f is None:
            return
        try:
            if os.name == "nt":
                import msvcrt
                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
        except OSError:
            pass
        f.close()  # also drops the flock on POSIX

    def open(self):
        # Unbuffered: a failed write can never leave stale bytes in a userspace buffer that a later
        # append would flush into the middle of the log.
        self.file = open(self.path, "ab", buffering=0)
        self._offset = self.file.seek(0, os.SEEK_END)

    def append(self, argv):
        if self.file is None or self.file.closed:
            raise OSError("WAL is not open")
        data = frame(argv)
        try:
            view = memoryview(data)
            while view:
                view = view[self.file.write(view):]
            if self.fsync:
                os.fsync(self.file.fileno())
        except OSError:
            # Roll back a partial frame: otherwise every later (valid) record would sit behind garbage
            # and be thrown away by the torn-tail truncation on the next recovery.
            try:
                self.file.truncate(self._offset)
            except (OSError, ValueError):
                pass
            raise
        self._offset += len(data)

    def size(self):
        return os.path.getsize(self.path) if os.path.exists(self.path) else 0

    def replay(self, apply):
        """Call apply(argv) for each valid frame in order; truncate at the first bad/partial frame."""
        if not os.path.exists(self.path):
            return 0
        count = good = 0
        with open(self.path, "r+b") as f:
            while True:
                head = f.read(HEADER.size)
                if len(head) < HEADER.size:
                    break
                crc, length = HEADER.unpack(head)
                if length > MAX_RECORD:
                    break
                payload = f.read(length)
                if len(payload) != length or zlib.crc32(payload) != crc:
                    break
                try:
                    cmds = Parser().feed(payload)
                except ProtocolError:
                    break
                if len(cmds) != 1:
                    break
                try:
                    apply(cmds[0])
                except (IndexError, ValueError, OverflowError):  # CRC-valid but semantically malformed
                    log.warning("WAL %s: malformed record at offset %d; truncating", self.path, good)
                    break
                count += 1
                good = f.tell()
            if good < os.fstat(f.fileno()).st_size:
                f.truncate(good)
                f.flush()
                os.fsync(f.fileno())
        return count

    def _discard_tmp(self):
        try:
            os.remove(self.tmp_path)
        except OSError:
            pass

    def _fsync_dir(self):
        if os.name == "nt":
            return
        try:
            fd = os.open(os.path.dirname(os.path.abspath(self.path)), os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)  # persist the rename itself
        except OSError:
            pass
        finally:
            os.close(fd)

    def rewrite(self, records):
        """Atomically replace the log with `records` (iterable of argv lists).
        On any failure the old log stays in place, open and appendable, and the temp file is removed."""
        try:
            with open(self.tmp_path, "wb") as f:
                for argv in records:
                    f.write(frame(argv))
                f.flush()
                os.fsync(f.fileno())
        except BaseException:
            self._discard_tmp()
            raise
        self._close_file()  # Windows cannot replace a file we still hold open
        try:
            os.replace(self.tmp_path, self.path)
        except BaseException:
            self._discard_tmp()
            self.open()  # back to appending to the untouched original
            raise
        self._fsync_dir()
        self.open()

    def _close_file(self):
        if self.file:
            self.file.close()
            self.file = None

    def close(self):
        self._close_file()
        self._release_lock()


class DurableStorageEngine(StorageEngine):
    """StorageEngine whose mutations are logged to a WAL; state is recovered in __init__."""

    def __init__(self, path, max_memory_bytes=DEFAULT_MAX_MEMORY, fsync=True):
        super().__init__(max_memory_bytes)
        self.wal = WriteAheadLog(path, fsync)
        self._replaying = False
        try:
            self.recovered = self.recover()
            self.wal.open()
        except BaseException:
            self.wal.close()  # don't leak the lock if recovery fails
            raise

    def on_set(self, key, value, expires_at=None):
        if not self._replaying:
            self.wal.append(set_argv(key, value, expires_at))

    def on_delete(self, key):
        if not self._replaying:
            self.wal.append([b"DEL", key.encode("latin-1")])

    def on_flush(self):
        if not self._replaying:
            self.wal.append([b"FLUSHDB"])

    def _apply(self, argv):
        cmd = argv[0].upper()
        if cmd == b"FLUSHDB":
            return self.flush()
        key = argv[1].decode("latin-1")
        if cmd == b"DEL":
            self.delete(key)
        elif cmd == b"SET":
            exp = int(argv[4]) / 1000 if len(argv) == 5 and argv[3].upper() == b"PXAT" else None
            if exp is not None and exp <= time.time():
                self.delete(key)  # expired while down; also drops any older value
            else:
                self.set(key, argv[2], None if exp is None else exp - time.time())

    def recover(self):
        """Replay the WAL into memory (hooks muted); returns number of frames applied."""
        self._replaying = True
        try:
            return self.wal.replay(self._apply)
        finally:
            self._replaying = False

    def compact(self):
        """Rewrite the WAL with only live keys (absolute TTLs, LRU order preserved: LRU first)."""
        now = time.time()
        nodes = [n for n in reversed(list(self.lru)) if n.expires_at is None or n.expires_at > now]
        self.wal.rewrite(set_argv(n.key, n.value, n.expires_at) for n in nodes)

    @property
    def wal_bytes(self):
        return self.wal.size()

    def close(self):
        self.wal.close()
