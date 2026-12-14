# VeloKV

A fast Redis-like in-memory key-value store in pure Python 3.11+ (standard library only).

## Architecture
```
TCP client ─► server.py (asyncio, one ClientSession per connection)
                 │  Parser (protocol.py: RESP2 arrays + inline, fragment-safe)
                 ▼
            Dispatcher.execute(argv, session)  (commands.py: registry of handler/min/max/is_write)
              ├─► StorageEngine (storage.py): dict + sentinel doubly-linked list = O(1) LRU,
              │      64 MB default cap, lazy + active TTL expiry
              │      └─ DurableStorageEngine (wal.py): hooks append CRC32-framed records to a WAL,
              │         replay + torn-tail truncation on startup, atomic compaction (BGREWRITEAOF)
              └─► PubSubBroker (pubsub.py): channels + glob patterns, pushes straight to subscriber writers
background task: purge_expired() every 0.2 s
```
* **LRU**: `get`/`set` move the node to the MRU head; `set` evicts from the LRU tail while over `max_memory`.
  A single entry larger than `max_memory` is never stored (any previous value of that key is dropped) and does
  **not** evict other keys; `SET` still replies `+OK`. `--max-memory 0` therefore stores nothing.
* **TTL**: wall-clock `expires_at`; deleted lazily on access and actively by a sampling purger.
  `EX`/`PX`/`EXPIRE` accept at most 2^40 seconds; larger values are rejected with `invalid expire time`.
* **WAL**: frame = `[crc32:u32][len:u32][RESP2 array]`; TTLs are stored as absolute `PXAT` ms so downtime counts.
  Expiry and eviction are logged as `DEL`. `PUBLISH` is never logged. A torn or corrupt tail is truncated on
  startup; a failed append is rolled back and reported to the client as `-ERR persistence failure`.
  A `<wal>.lock` side file (flock / `msvcrt.locking`) stops two servers from opening the same WAL.
  A failed `BGREWRITEAOF` leaves the old log untouched and appendable.
* **Pub/Sub**: a connection with subscriptions is in subscriber mode and may only run
  (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT. Slow subscribers (>16 MB unsent) are dropped and their connection is closed.

## Commands
| Command | Reply | Notes |
|---|---|---|
| `PING [msg]` | `+PONG` / bulk | in subscriber mode: `["pong", msg]` |
| `SET key value [EX s \| PX ms]` | `+OK` | write |
| `GET key` | bulk / `$-1` | |
| `DEL key [key ...]` | `:n` | write |
| `EXISTS key` | `:0/1` | |
| `EXPIRE key seconds` | `:0/1` | write; `<=0` deletes |
| `TTL key` | `:n` | `-2` missing, `-1` no TTL |
| `PERSIST key` | `:0/1` | write |
| `KEYS pattern` | array | glob |
| `DBSIZE`, `INFO`, `FLUSHDB` | | `INFO` has memory, stats, pubsub, persistence |
| `BGREWRITEAOF` | `+Background append only file rewriting started` | compacts the WAL |
| `SUBSCRIBE ch...` / `UNSUBSCRIBE [ch...]` | `["subscribe"\|"unsubscribe", ch, count]` per channel | |
| `PSUBSCRIBE pat...` / `PUNSUBSCRIBE [pat...]` | `["psubscribe"\|"punsubscribe", pat, count]` | |
| `PUBLISH ch msg` | `:receivers` | pushes `["message", ch, msg]` / `["pmessage", pat, ch, msg]` |
| `PUBSUB CHANNELS [pat]` / `NUMSUB [ch...]` / `NUMPAT` | array / array / int | |
| `QUIT` | `+OK` | closes the connection |

## Quickstart
```bash
python -m velokv.server --host 127.0.0.1 --port 6379 --max-memory 67108864 \
       [--wal-path velokv.wal|none] [--no-fsync]
python velokv_cli.py [--host 127.0.0.1] --port 6379  # REPL; quoting works: PUBLISH alerts "Server down"
python velokv_cli.py --cmd "SET a 1"                 # one-shot
python velokv_cli.py --cmd "SUBSCRIBE alerts"        # streams messages until Ctrl+C
python benchmark.py [-n 20000] [--batch 100] [--subscribers 10] [--host 127.0.0.1] [--port 6379]
                                                     # in-process server unless --port is given
python -m unittest discover -s tests -v
```
