"""O(1) LRU storage: sentinel doubly linked list + dict, with lazy + active TTL expiration."""
import math
import random
import time
from fnmatch import fnmatchcase

DEFAULT_MAX_MEMORY = 67108864  # 64 MB
MAX_TTL_SECONDS = 2 ** 40      # ~34,000 years; keeps time.time() + ttl and PXAT milliseconds finite


class Node:
    __slots__ = ("key", "value", "size_bytes", "prev", "next", "expires_at")

    def __init__(self, key=None, value=None, size_bytes=0, prev=None, next=None, expires_at=None):
        self.key, self.value, self.size_bytes = key, value, size_bytes
        self.prev, self.next, self.expires_at = prev, next, expires_at


class DoublyLinkedList:
    """Head side = MRU, tail side = LRU. Sentinels remove all edge cases."""

    def __init__(self):
        self.head, self.tail = Node(), Node()
        self.head.next, self.tail.prev = self.tail, self.head

    def push_front(self, node):
        node.prev, node.next = self.head, self.head.next
        self.head.next.prev = node
        self.head.next = node

    def remove(self, node):
        node.prev.next, node.next.prev = node.next, node.prev
        node.prev = node.next = None

    def move_to_front(self, node):
        self.remove(node)
        self.push_front(node)

    def pop_back(self):
        node = self.tail.prev
        if node is self.head:
            return None
        self.remove(node)
        return node

    def __iter__(self):  # MRU -> LRU
        node = self.head.next
        while node is not self.tail:
            yield node
            node = node.next


class StorageEngine:
    """Keys are str (latin-1 decoded bytes), values are bytes. size = len(key) + len(value).
    expires_at is a wall-clock time.time() float (survives restarts via the WAL)."""

    def __init__(self, max_memory_bytes=DEFAULT_MAX_MEMORY):
        if max_memory_bytes < 0:
            raise ValueError("max_memory_bytes must be >= 0")
        self.max_memory_bytes = max_memory_bytes
        self.used_memory_bytes = 0
        self.map = {}
        self.lru = DoublyLinkedList()
        self.hits = self.misses = self.evictions = self.expired_keys = 0
        self._ttl_keys = []  # keys that have a TTL (list + index map => O(1) add/remove/random sample)
        self._ttl_pos = {}

    # --- Hooks (WAL attaches here). Fired for set/expire/persist, explicit + expired + evicted deletes. ---
    def on_set(self, key, value, expires_at=None): pass
    def on_delete(self, key): pass
    def on_flush(self): pass

    def _track(self, key, has_ttl):
        pos = self._ttl_pos.get(key)
        if has_ttl and pos is None:
            self._ttl_pos[key] = len(self._ttl_keys)
            self._ttl_keys.append(key)
        elif not has_ttl and pos is not None:
            last = self._ttl_keys.pop()
            if last != key:
                self._ttl_keys[pos] = last
                self._ttl_pos[last] = pos
            del self._ttl_pos[key]

    def _live(self, key):
        """Return the node if present and unexpired; lazily delete it (firing on_delete) if expired."""
        node = self.map.get(key)
        if node is not None and node.expires_at is not None and time.time() >= node.expires_at:
            self._expire(key)
            return None
        return node

    def _expire(self, key):
        self.delete(key)
        self.expired_keys += 1

    def get(self, key):
        node = self._live(key)
        if node is None:
            self.misses += 1
            return None
        self.lru.move_to_front(node)
        self.hits += 1
        return node.value

    def set(self, key, value, ex=None):
        size = len(key) + len(value)
        if size > self.max_memory_bytes:
            # Can never fit: evicting everything else would just to end up evicting this entry too.
            # Drop the previous value (SET replaces it) and keep the rest of the cache intact.
            self.delete(key)
            return
        expires_at = None if ex is None else time.time() + ex
        node = self.map.get(key)
        if node is not None:
            self.used_memory_bytes += size - node.size_bytes
            node.value, node.size_bytes, node.expires_at = value, size, expires_at
            self.lru.move_to_front(node)
        else:
            node = Node(key, value, size, expires_at=expires_at)
            self.map[key] = node
            self.lru.push_front(node)
            self.used_memory_bytes += size
        self._track(key, expires_at is not None)
        try:
            self.on_set(key, value, expires_at)  # may raise (e.g. WAL I/O error) ...
        finally:
            self._evict()                        # ... but the memory bound must hold regardless

    def _evict(self):
        while self.used_memory_bytes > self.max_memory_bytes:
            victim = self.lru.pop_back()
            if victim is None:
                break
            del self.map[victim.key]
            self._track(victim.key, False)
            self.used_memory_bytes -= victim.size_bytes
            self.evictions += 1
            self.on_delete(victim.key)

    def delete(self, key):
        node = self.map.pop(key, None)
        if node is None:
            return False
        self.lru.remove(node)
        self._track(key, False)
        self.used_memory_bytes -= node.size_bytes
        self.on_delete(key)
        return True

    def exists(self, key):
        return self._live(key) is not None  # does not touch LRU order

    def expire(self, key, seconds):
        node = self._live(key)
        if node is None:
            return False
        if seconds <= 0:
            self.delete(key)
            return True
        node.expires_at = time.time() + seconds
        self._track(key, True)
        self.on_set(key, node.value, node.expires_at)
        return True

    def persist(self, key):
        node = self._live(key)
        if node is None or node.expires_at is None:
            return False
        node.expires_at = None
        self._track(key, False)
        self.on_set(key, node.value, None)
        return True

    def ttl(self, key):
        """-2 missing/expired, -1 no TTL, else remaining whole seconds (>= 0)."""
        node = self._live(key)
        if node is None:
            return -2
        if node.expires_at is None:
            return -1
        return max(0, math.ceil(node.expires_at - time.time()))

    def purge_expired(self, sample_size=20):
        """Active expiration: sample TTL keys, delete expired; repeat (max 5 rounds) while >25% expired."""
        total = 0
        for _ in range(5):
            if not self._ttl_keys:
                break
            sample = random.sample(self._ttl_keys, min(sample_size, len(self._ttl_keys)))
            now = time.time()
            dead = [k for k in sample if self.map[k].expires_at <= now]
            for k in dead:
                self._expire(k)
            total += len(dead)
            if len(dead) * 4 <= len(sample):
                break
        return total

    def keys(self, pattern="*"):
        now, out = time.time(), []
        for k, n in list(self.map.items()):
            if n.expires_at is not None and now >= n.expires_at:
                self._expire(k)
            elif fnmatchcase(k, pattern):
                out.append(k)
        return out

    def flush(self):
        self.map.clear()
        self.lru = DoublyLinkedList()
        self._ttl_keys, self._ttl_pos = [], {}
        self.used_memory_bytes = 0
        self.on_flush()

    def __len__(self):  # accurate non-expired count (scans only keys that have a TTL)
        now = time.time()
        return len(self.map) - sum(1 for k in self._ttl_keys if self.map[k].expires_at <= now)
