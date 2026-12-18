<div align="center">

# ⚡ VeloKV

**A High-Throughput, Crash-Recoverable In-Memory Key-Value Store & Real-Time Pub/Sub Broker in Pure Python**

[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Dependencies](https://img.shields.io/badge/Dependencies-Zero%20(Stdlib%20Only)-2EA44F?style=for-the-badge)](https://docs.python.org/3/library/)
[![Protocol](https://img.shields.io/badge/Protocol-RESP2%20%26%20Inline-DC382D?style=for-the-badge&logo=redis&logoColor=white)](#supported-commands)
[![Tests](https://img.shields.io/badge/Tests-84%2F84%20Passing-success?style=for-the-badge)](#testing--verification-suite)
[![Platform](https://img.shields.io/badge/Platform-Linux%20%7C%20Windows%20%7C%20macOS-blueviolet?style=for-the-badge)](#quickstart)

*Sub-millisecond RAM operations • $O(1)$ LRU Eviction • Dual-Mode TTL Expiration • CRC32 Write-Ahead Logging • Real-Time Pub/Sub*

</div>

## 📖 Overview

**VeloKV** is a lightweight, Redis-compatible in-memory data store and message broker engineered from first principles using strictly the Python standard library. Built for ultra-low-latency workloads where operational simplicity, predictable memory bounds, and zero external dependencies matter, VeloKV combines the speed of volatile RAM data structures with durable **Write-Ahead Logging (WAL)** so critical state survives unexpected crashes or power loss.

Rather than wrapping existing database engines, VeloKV implements its entire systems stack from the raw TCP socket layer up:
- **Incremental RESP2 Wire Parser** capable of handling fragmented TCP streams, binary-safe bulk payloads, and high-throughput command pipelining.
- **Custom $O(1)$ LRU Cache Engine** backed by a sentinel Doubly Linked List and Hash Map with exact byte-level memory accounting.
- **Hybrid Lazy + Active TTL Reaper** ensuring expired keys never serve stale data or silently leak RAM.
- **CRC32-Checksummed Write-Ahead Log** with cross-platform file locking, torn-write rollback, and atomic `BGREWRITEAOF` compaction.
- **Event-Driven Pub/Sub Engine** supporting exact channel subscriptions, glob pattern matching, and automatic slow-consumer isolation.

---

## 🎯 Real-World Applications & Use Cases

VeloKV is designed to power modern backend architectures that require sub-millisecond state lookups, strict memory caps, or decoupled real-time messaging without deploying heavy external clusters:

### 1. 🚀 High-Speed Application & API Response Caching
* **The Challenge:** Repeatedly querying relational databases or downstream microservices for hot read paths—such as user profiles, product catalogs, permission trees, or rendered dashboard metrics—creates latency spikes and database bottlenecks.
* **How VeloKV Applies:** Acts as a low-latency cache-aside layer in front of primary databases. Hot records stay in RAM for sub-millisecond `GET` access, while the `--max-memory` ceiling triggers constant-time **$O(1)$ Least Recently Used (LRU) eviction** when full, guaranteeing the server never triggers Out-Of-Memory (OOM) crashes.
```text
SET cache:user:1042 '{"role":"admin","tier":"pro"}' EX 600
GET cache:user:1042

```

### 2. 🔐 Ephemeral Session Stores, OTP Verification & Distributed Lease Locks

* **The Challenge:** Authentication sessions, one-time passwords (OTPs), password-reset nonces, and short-lived worker lease locks must expire automatically at exact deadlines—yet they must **not** vanish if the service restarts mid-flight.
* **How VeloKV Applies:** Supports second (`EX`) and millisecond (`PX`) Time-To-Live timers while persisting absolute expiration timestamps (`PXAT`) into its Write-Ahead Log. Even across a sudden crash and restart, an OTP or session token still expires at its exact scheduled deadline.

```text
SET otp:9876543210 "482910" EX 120
TTL otp:9876543210

```

### 3. 📡 Real-Time Event Bus & Microservice Telemetry Fan-Out

* **The Challenge:** Asynchronous background workers, live monitoring dashboards, chat channels, and alerting pipelines need instant push notifications when system events fire, without hammering a database with polling queries.
* **How VeloKV Applies:** Provides an event-driven `PubSubBroker` supporting both exact channel subscriptions (`SUBSCRIBE`) and wildcard hierarchies (`PSUBSCRIBE`), broadcasting binary-safe messages instantaneously across concurrent TCP connections while disconnecting stalled readers before backpressure affects publishers.

```text
# Subscriber terminal
PSUBSCRIBE telemetry.node.*

# Publisher terminal
PUBLISH telemetry.node.eu1 "cpu=91% mem=74%"

```

### 4. 🛡️ Sliding-Window Rate Limiting & Abuse Mitigation

* **The Challenge:** Protecting login endpoints, payment gateways, and public APIs from credential stuffing or traffic bursts requires fast, atomic request counters per IP address or API token.
* **How VeloKV Applies:** Short-lived TTL keys serve as self-cleaning rate-limit buckets that automatically reclaim memory once the time window elapses—requiring zero external cron jobs or background cleanup scripts.

### 5. 📊 Live Leaderboards, Feature Flags & Dynamic Configuration

* **The Challenge:** Rolling out gradual feature toggles, A/B experiment flags, or live application configuration requires instant reads across services without redeploying application containers.
* **How VeloKV Applies:** Centralizes dynamic flags in RAM with instant updates (`SET`) and immediate propagation to subscribed services via `PUBLISH`, combining zero-latency reads with durable disk recovery.

### 6. 📦 Edge Gateways, Embedded Systems & Air-Gapped Environments

* **The Challenge:** IoT edge nodes, local developer sandboxes, and restricted enterprise environments often prohibit installing C/Rust daemons or external third-party `pip` packages.
* **How VeloKV Applies:** Runs anywhere **Python 3.11+** is available with **zero external dependencies**, delivering a self-contained RESP2 server, persistent WAL storage, and interactive CLI out of the box.

---

## 🏗️ System Architecture

```text
┌─────────────────────────────────────────────────────────────────────────┐
│                         TCP Clients & VeloKV CLI                        │
│            (RESP2 Multibulk Arrays  |  Plain Inline Commands)           │
└────────────────────────────────────┬────────────────────────────────────┘
                                     │ Asynchronous TCP Streams (asyncio)
                                     ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                  VeloServer & Incremental RESP2 Parser                  │
│     Per-Client Session  |  Command Pipelining  │  Subscriber Guard      │
└──────────────────┬───────────────────────────────────┬──────────────────┘
                   │                                   │
         Key-Value & Admin Ops                   Pub/Sub Ops
                   ▼                                   ▼
┌─────────────────────────────────────┐   ┌───────────────────────────────┐
│     DurableStorageEngine (RAM)      │   │         PubSubBroker          │
│  • Hash Map + Doubly Linked List    │   │  • Exact & Glob Subscriptions │
│  • O(1) LRU Eviction & Byte Cap     │   │  • 16 MB Backpressure Guard   │
│  • Lazy + Active TTL Expiration     │   │  • Auto-Prune Dead Sockets    │
└──────────────────┬──────────────────┘   └───────────────────────────────┘
                   │ Mutation Hooks (on_set, on_delete, on_flush)
                   ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                 Write-Ahead Log (CRC32 + Sidecar Lock)                  │
│   [CRC32 (4B)][Len (4B)][RESP2]  |  Crash Replay  │  Atomic Compaction  │
└─────────────────────────────────────────────────────────────────────────┘

```

---

## 🧠 Technical Skills & Systems Engineering Concepts

| Engineering Domain | Architecture & Implementation Details |
| --- | --- |
| **Data Structures & Algorithms** | Custom sentinel Doubly Linked List + Hash Map for $O(1)$ lookup, promotion, and LRU eviction; $O(1)$ swap-remove randomized array index for active TTL sampling |
| **Network & Wire Protocols** | Stateful incremental RESP2 stream parser handling arbitrary TCP packet fragmentation, command pipelining, binary-safe bulk strings, and inline text commands |
| **Concurrency & Async I/O** | Non-blocking `asyncio` TCP server managing concurrent client sessions, periodic background TTL sweeps, and backpressure-bounded Pub/Sub fan-out |
| **Storage Engines & Durability** | Binary Write-Ahead Logging with CRC32 integrity checksums, torn-frame rollback, cross-platform file locking (`fcntl.flock` / `msvcrt.locking`), and atomic `os.replace()` log compaction (`BGREWRITEAOF`) |
| **Defensive Security & Hardening** | Strict input and integer bounds validation, cumulative bulk payload caps against buffer-exhaustion DoS, and graceful socket teardown |
| **Verification & Fault Injection** | 84 automated unit, concurrency, property-fuzzing, and crash-recovery tests verified across POSIX and Windows with Python `-W error` |

---

## 🚀 Quickstart

### 1. Start the Server

Requires **Python 3.11+** (zero `pip` installation required):

```bash
# Start with defaults (127.0.0.1:6379, 64 MB RAM cap, WAL enabled at velokv.wal)
python -m velokv.server

# Custom host, port, memory limit (16 MB), and WAL file
python -m velokv.server --host 127.0.0.1 --port 6379 --max-memory 16777216 --wal-path velokv.wal

# Run purely in-memory without disk persistence
python -m velokv.server --wal-path none

```

**Server CLI Flags:**

| Flag | Default | Description |
| --- | --- | --- |
| `--host` | `127.0.0.1` | Network interface to bind |
| `--port` | `6379` | TCP listening port |
| `--max-memory` | `67108864` | Maximum RAM budget in bytes (`64 MB`) before LRU eviction triggers |
| `--wal-path` | `velokv.wal` | Write-Ahead Log file path (`""` or `none` disables persistence) |
| `--no-fsync` | `False` | Skip `os.fsync()` per append for higher throughput with OS-buffered writes |

### 2. Connect Using the CLI Client

**Interactive REPL Mode:**

```bash
python velokv_cli.py --host 127.0.0.1 --port 6379

```

```text
velokv> SET project "VeloKV" EX 300
OK
velokv> GET project
"VeloKV"
velokv> TTL project
(integer) 298
velokv> SUBSCRIBE releases
1) "subscribe"
2) "releases"
3) (integer) 1

```

**One-Shot Command Mode:**

```bash
python velokv_cli.py --host 127.0.0.1 --port 6379 --cmd 'PUBLISH releases "v0.3.0 live"'

```

---

## 🛠️ Supported Commands

### Key-Value & Keyspace Operations

| Command | Syntax | Description |
| --- | --- | --- |
| `SET` | `SET key value [EX sec / PX ms]` | Store a key-value pair with optional second or millisecond TTL |
| `GET` | `GET key` | Retrieve value, promote key to MRU, and lazily reap if expired |
| `DEL` | `DEL key [key ...]` | Delete one or more live keys; returns integer count removed |
| `EXISTS` | `EXISTS key` | Returns `1` if key exists and is not expired, otherwise `0` |
| `KEYS` | `KEYS pattern` | List all live keys matching glob pattern (`*`, `?`, `[]`) |

### TTL & Expiration Management

| Command | Syntax | Description |
| --- | --- | --- |
| `EXPIRE` | `EXPIRE key seconds` | Attach a timeout in seconds to an existing key |
| `TTL` | `TTL key` | Remaining lifetime in seconds (`-1` = persistent, `-2` = missing/expired) |
| `PERSIST` | `PERSIST key` | Remove an active expiration timer, making the key persistent |

### Real-Time Pub/Sub Messaging

| Command | Syntax | Description |
| --- | --- | --- |
| `SUBSCRIBE` | `SUBSCRIBE channel [channel ...]` | Subscribe client session to one or more exact channels |
| `UNSUBSCRIBE` | `UNSUBSCRIBE [channel ...]` | Unsubscribe from specified channels (or all channels if omitted) |
| `PSUBSCRIBE` | `PSUBSCRIBE pattern [pattern ...]` | Subscribe client session to glob patterns (e.g., `events.*`) |
| `PUNSUBSCRIBE` | `PUNSUBSCRIBE [pattern ...]` | Unsubscribe from specified patterns (or all patterns if omitted) |
| `PUBLISH` | `PUBLISH channel message` | Broadcast payload to matching channel & pattern subscribers |
| `PUBSUB` | `PUBSUB CHANNELS / NUMSUB / NUMPAT` | Inspect active channels and live subscriber counts |

### Server Diagnostics & Persistence Control

| Command | Syntax | Description |
| --- | --- | --- |
| `PING` | `PING [message]` | Health check returning `PONG` or echoing the supplied message |
| `DBSIZE` | `DBSIZE` | Return exact count of live, non-expired keys |
| `INFO` | `INFO` | Display memory usage, eviction stats, WAL status, keyspace, and Pub/Sub metrics |
| `BGREWRITEAOF` | `BGREWRITEAOF` | Atomically compact the Write-Ahead Log to live keys in LRU order |
| `FLUSHDB` | `FLUSHDB` | Delete all keys from memory and reset the WAL |
| `QUIT` | `QUIT` | Gracefully close the client TCP connection |

---

## 🧪 Testing & Verification Suite

VeloKV is validated by an **84-test cross-platform test suite** covering unit invariants, concurrent TCP clients, adversarial protocol fuzzing, and simulated crash recovery—executed with Python warnings elevated to errors (`-W error`):

```bash
python -W error -m unittest discover -s tests -v

```

| Test Suite | Tests | Verification Coverage |
| --- | --- | --- |
| `tests/test_phase1.py` | **12** | RESP2 array & inline parsing, fragmented TCP packets, pipelining, $O(1)$ LRU eviction ordering, memory cap enforcement |
| `tests/test_phase2.py` | **13** | `EX`/`PX`/`EXPIRE`/`TTL`/`PERSIST`, background active expiry, process-restart crash recovery, torn/corrupt WAL truncation, `BGREWRITEAOF` |
| `tests/test_phase3.py` | **12** | Multi-client `SUBSCRIBE`/`PSUBSCRIBE`/`PUBLISH` fan-out, subscriber-mode command isolation, disconnect cleanup, CLI REPL & one-shot execution |
| `tests/test_audit.py` | **47** | Every-byte-offset protocol split fuzzing, linear-time incremental bulk parsing, 4,000-step randomized storage invariant fuzzing, WAL sidecar locking, torn mid-log rollback, slow-subscriber backpressure eviction, 3 MiB bulk replies |
| **Total** | **84** | **100% passing across Linux (POSIX) & Windows** |

---

## ⚡ Benchmarks

Run the built-in self-contained benchmark (`n = 20,000` operations):

```bash
python benchmark.py --n 20000 --batch 100 --subscribers 10

```

| Workload | Linux (POSIX) Throughput | Windows Loopback Throughput |
| --- | --- | --- |
| **`SET` (sequential)** | ~18,100 – 20,800 ops/s | ~5,850 ops/s |
| **`GET` (sequential)** | ~33,400 – 39,000 ops/s | ~6,560 ops/s |
| **`SET` (pipelined ×100)** | **~140,700 – 159,000 ops/s** | **~65,000 ops/s** |
| **`PUBLISH` (→ 10 subscribers)** | ~59,600 deliveries/s | ~12,670 deliveries/s |

---

## 🛡️ Design Guarantees & Fault-Tolerance Highlights

| Guarantee | How VeloKV Enforces It |
| :--- | :--- |
| **Zero Torn-Write Corruption** | Every WAL record is wrapped in a `[CRC32 (4B)][Length (4B)][Payload]` frame; incomplete trailing bytes from power loss are rolled back or truncated safely on startup. |
| **Single-Writer Process Safety** | Acquires an exclusive OS-level sidecar lock (`fcntl.flock` on POSIX, `msvcrt.locking` on Windows) before touching the WAL or `.tmp` compaction files. |
| **Strict Memory Ceiling** | Oversized payloads exceeding `--max-memory` are rejected from retention without evicting existing healthy keys from the LRU cache. |
| **Publisher Isolation** | Subscribers exceeding the `16 MB` outbound buffer limit are automatically pruned and disconnected so a stalled consumer never degrades publisher latency. |

---

## 👨‍💻 Author & Developer

**ADITHYA N M**  
Full-Stack & Systems Developer • Focused on Distributed Systems, Backend Architecture, and Applied Cybersecurity 

Linkedin: https://www.linkedin.com/in/adithya-n-m-a397a837a

GitHub: [@adithyanm1982-gif](https://github.com/adithyanm1982-gif)

---

## 📄 License

This project is made available only for educational, research, and project purposes. All rights to the original work remain with the author.


<div align="center">
  <sub>Built with pure Python 3.11+ • Engineered for speed, determinism, and crash recovery</sub>
</div>
