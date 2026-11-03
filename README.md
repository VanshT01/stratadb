# StrataDB

[![CI](https://github.com/VanshT01/stratadb/actions/workflows/ci.yml/badge.svg)](https://github.com/VanshT01/stratadb/actions/workflows/ci.yml)
![Java 21+](https://img.shields.io/badge/Java-21%2B-orange)
![Dependencies: none](https://img.shields.io/badge/runtime%20dependencies-0-brightgreen)
[![Open in GitHub Codespaces](https://img.shields.io/badge/Open%20in-Codespaces-181717?logo=github)](https://codespaces.new/VanshT01/stratadb)

**A crash-safe LSM-tree key-value storage engine with a Redis-compatible network server, written from scratch in Java 21 with zero runtime dependencies.**

StrataDB implements the same storage architecture used by LevelDB, RocksDB, Cassandra and ScyllaDB (write-ahead log, memtable, SSTables, bloom filters, background compaction). It serves that engine over a multi-reactor NIO server that speaks the Redis wire protocol, so `redis-cli`, `redis-benchmark` and any Redis client library work with it unchanged.

```
$ redis-cli -p 6380
127.0.0.1:6380> SET user:42 "Ada Lovelace" EX 3600
OK
127.0.0.1:6380> INCR page:views
(integer) 1
127.0.0.1:6380> RANGE user: user;          # ordered range scan, which Redis's hash table can't do
1) "user:42"
2) "Ada Lovelace"
```

## Try it

| Option | What you get |
|---|---|
| **Live playground** (link below) | A browser console connected to a running instance, with a live view of the memtable, SSTables, flushes and compactions as you write data. |
| [![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/VanshT01/stratadb) | A full dev environment in the browser with the project built and `redis-cli` installed. Run `java -jar target/stratadb-1.0.0.jar --http-port 8080`. |
| Locally (JDK 21+) | `./mvnw package -DskipTests && java -jar target/stratadb-1.0.0.jar --http-port 8080`, then open `localhost:8080` or run `redis-cli -p 6380`. |

**Live playground:** _add your Render URL here after deploying_

<details>
<summary>Deploy your own playground (free, about 2 minutes)</summary>

[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/VanshT01/stratadb)

The repo includes a `render.yaml` blueprint and a `Dockerfile`, so Render builds and runs it with no extra setup. The free tier sleeps after 15 minutes idle, so the first visit afterwards takes about 30 seconds to wake. Its disk is also ephemeral, so the demo data resets on restart.
</details>

## Highlights

| | |
|---|---|
| **Storage engine** | LSM tree: WAL → concurrent skip-list memtable → immutable SSTables, with background flush and size-tiered compaction |
| **Durability** | CRC32C-checksummed WAL with torn-write recovery, three fsync policies, an atomic manifest (write-temp, fsync, rename), and orphan-file cleanup on startup |
| **Read path** | Bloom filters (MurmurHash64A, double hashing, ~1% false-positive rate), sparse block index with binary search, byte-bounded LRU block cache, and checksum-verified 4 KiB blocks |
| **Concurrency** | Single-writer and multi-reader design: lock-free memtable reads, a read-write lock held only for layer swaps, write stalls for backpressure, and atomic read-modify-write |
| **Networking** | Multi-reactor `java.nio` Selector event loops (Netty-style boss/worker), an incremental zero-copy-ish RESP2 parser, pipelining, and output backpressure |
| **Playground** | A built-in browser console (JDK `HttpServer`, still zero dependencies) that visualizes the memtable and SSTable stack live, with per-IP rate limiting for public hosting |
| **Compatibility** | 25+ Redis commands: `GET SET(NX/XX/EX/PX/GET/KEEPTTL) DEL EXISTS MGET MSET INCR/DECR[BY] EXPIRE TTL PERSIST KEYS DBSIZE INFO ...` |
| **Testing** | 54 JUnit 5 tests, including model-based randomized testing against a `TreeMap` across restarts, crash/corruption injection, concurrency stress tests, and end-to-end socket tests |

## Performance

The numbers below come from the included load generator on an Apple M2 (8 cores) laptop. The client and server run in the same JVM and share all cores, with 100-byte values, a 50/50 read/write mix, a 100K-key keyspace, and the default `batched` WAL fsync.

| Workload | Throughput | p50 | p99 |
|---|---|---|---|
| 50 clients, no pipelining | **~100,000 ops/sec** | 348 µs | 2.2 ms |
| 50 clients, pipeline depth 16 | **~226,000 ops/sec** | 2.5 ms / batch | 14.7 ms / batch |

During the run, bloom filters let the engine skip **over 2.4 million** SSTable probes that would otherwise have needed disk I/O.

```bash
./mvnw package -DskipTests
java -cp target/stratadb-1.0.0.jar io.stratadb.bench.Benchmark --embedded --pipeline 16 --requests 2000000
```

## Architecture

```mermaid
flowchart TB
    subgraph Network["Network layer (io.stratadb.server)"]
        A[Acceptor thread] -->|round-robin| L1[EventLoop 1]
        A --> L2[EventLoop 2]
        A --> LN[EventLoop N]
        L1 --> P[RespReader: incremental parser] --> H[CommandHandler]
    end

    subgraph Engine["LSM engine (io.stratadb.storage)"]
        H -->|put/delete/update| W[WriteAheadLog<br/>CRC32C records]
        W --> M[Active MemTable<br/>ConcurrentSkipListMap]
        M -->|full → freeze| I[Immutable MemTable]
        I -->|background flush| S0[SSTable newest]
        S0 --- S1[SSTable] --- S2[SSTable oldest]
        C[Compaction thread<br/>size-tiered k-way merge] -.->|merge & replace| S1
        H -->|get| M
        M -.miss.-> I -.miss.-> BF{Bloom filter} -->|maybe| BC[Block cache] --> S0
        MF[(MANIFEST<br/>atomic rename)] -.lists live tables.- S0
    end
```

### Write path
1. The record is appended to the **write-ahead log** as `crc32c | keyLen | valueLen | expiresAt | key | value`.
2. It is inserted into the **active memtable**, a `ConcurrentSkipListMap`, so readers never block.
3. When the memtable reaches its threshold (4 MiB by default), it is **frozen**. A new memtable and WAL take over, and a background thread writes the frozen one out as an SSTable. If a second memtable fills before that flush lands, writers **stall** (tracked in `write_stall_ms`) instead of letting memory grow without bound.
4. After the SSTable is fsync'd, the **manifest** is rewritten atomically and the old WAL is deleted.

### Read path
Lookups check the active memtable, then the immutable memtable, then SSTables from newest to oldest, and the first hit wins. Each SSTable is checked first against its **bloom filter**, which avoids I/O for ~99% of tables that don't hold the key. If the filter says the key might be there, a **binary search** of the in-memory sparse index finds the one 4 KiB block that could hold it. That block is served from the **LRU block cache** or read with a positional `pread`, then verified against its CRC.

Range scans (`RANGE`, `KEYS`, `DBSIZE`) use a **heap-based k-way merging iterator** over every layer. Newer versions shadow older ones, and tombstones hide deleted keys.

### SSTable format
```
[data block]…[data block][index][bloom filter][footer: 40 bytes]

data block : { keyLen:int | key | valueLen:int (-1 = tombstone) | expiresAt:long | value }*
index      : count, then { firstKey | offset:long | length:int | crc32c:int } per block
footer     : indexOffset | indexLen | bloomOffset | bloomLen | entryCount | magic "STRATADB"
```

### Compaction
`TieredCompactionPolicy` looks for the widest run of **age-adjacent tables with similar sizes** (largest/smallest ≤ 4×) and merges them into one table. This keeps write amplification logarithmic. Two subtleties are handled:
- **Tombstones** are kept unless the merge includes the oldest table. Dropping one too early would bring the deleted value back from an older table.
- **Expired keys** become tombstones in non-bottom merges for the same reason, and are removed entirely at the bottom.

Compaction does all its I/O without holding a lock. It takes the write lock only for the moment it swaps the new table list in, then closes and deletes the input files.

### Crash recovery
On `open()`, the engine:
1. Takes an exclusive `FileLock` on the directory.
2. Loads the tables listed in the manifest.
3. Deletes any `.sst` the manifest doesn't list. These are leftovers from a flush or compaction that crashed partway through.
4. Replays the surviving WALs in order. It stops at the first truncated or checksum-failing record (a torn write) and truncates the file there.
5. Flushes the recovered data to a new SSTable.

The WAL fsync policy is configurable:

| `--wal-sync` | Guarantee |
|---|---|
| `always` | fsync on every write; no acknowledged write is ever lost |
| `batched` (default) | fsync every second; matches Redis `appendfsync everysec` |
| `none` | the OS decides; survives process crashes but not power loss |

### Networking
An acceptor thread hands each connection to one of N **Selector-based event loops** (one per core). A connection belongs to one loop for its whole life, so per-connection state needs no locks.

On each read, the loop feeds bytes to an **incremental RESP parser**. The parser handles commands split across reads (it is tested one byte at a time) and many commands packed into one read (pipelining). The loop executes every complete command and sends all the replies with a single `write`. If a client stops reading its replies, the loop drops `OP_READ` for that client once 8 MiB of output is pending, so a slow consumer can't exhaust server memory.

Commands that read and then write a key (`INCR`, `SET NX`, `EXPIRE`, `DEL`) go through `LsmEngine.update()`. That method is atomic, so these commands stay correct even though event loops run in parallel. A test runs 16 concurrent clients × 250 `INCR`s and checks the counter ends at exactly 4000.

## Getting started

Requires **JDK 21+**. Maven comes with the project through the wrapper.

```bash
./mvnw verify                                   # build and run all 54 tests
java -jar target/stratadb-1.0.0.jar --port 6380 --dir ./data
```

Connect with `redis-cli -p 6380` if you have it installed, or use any Redis client:

```python
import redis
r = redis.Redis(port=6380)
r.set("hello", "world"); r.incr("counter"); print(r.get("hello"))
```

Or with Docker:
```bash
docker build -t stratadb . && docker run -p 6380:6380 -v stratadb-data:/data stratadb
```

### Server options
```
--port <n>          TCP port (default 6380)
--http-port <n>     also serve the browser playground on this port
--dir <path>        data directory (default ./data)
--io-threads <n>    event-loop threads (default: CPU count)
--memtable-mb <n>   memtable flush threshold (default 4)
--cache-mb <n>      block cache size (default 32)
--wal-sync <mode>   always | batched | none
```

### Commands
| Category | Commands |
|---|---|
| Strings | `GET`, `SET [NX\|XX] [GET] [EX s\|PX ms\|KEEPTTL]`, `SETNX`, `MGET`, `MSET`, `DEL`, `UNLINK`, `EXISTS` |
| Counters | `INCR`, `DECR`, `INCRBY`, `DECRBY` (overflow-checked) |
| Expiry | `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`, `PERSIST` |
| Keyspace | `KEYS pattern` (glob with `* ? [a-z] [^x] \`), `DBSIZE`, **`RANGE start end [LIMIT n]`** (ordered scan; `-`/`+` mean unbounded) |
| Admin | `INFO`, `COMPACT` (background full compaction), `FLUSHMEM`, `PING`, `ECHO`, `SELECT 0`, `QUIT` |

`INFO` reports engine internals, including flushes, compactions, bytes written, write-stall time, bloom-filter skips and false positives, and the block-cache hit rate.

## Project layout
```
src/main/java/io/stratadb/
├── storage/        LSM engine
│   ├── LsmEngine.java              orchestration, locking, flush/compaction, recovery
│   ├── WriteAheadLog.java          checksummed redo log + torn-tail recovery
│   ├── MemTable.java               concurrent skip list
│   ├── SSTableWriter/Reader.java   on-disk format, block index, pread
│   ├── BloomFilter.java            MurmurHash64A + double hashing
│   ├── BlockCache.java             byte-bounded LRU
│   ├── MergingIterator.java        heap-based k-way merge with shadowing
│   ├── TieredCompactionPolicy.java
│   └── Manifest.java               atomic table-set metadata
├── server/         RESP server
│   ├── StrataServer.java           acceptor + reactor pool
│   ├── EventLoop.java              Selector loop, pipelining, backpressure
│   ├── RespReader/RespWriter.java  incremental protocol codec
│   ├── CommandHandler.java         command implementations
│   ├── WebConsole.java             browser playground (HTTP + live engine stats)
│   └── Glob.java                   O(n·m) glob matcher
├── client/RespClient.java          minimal blocking client
└── bench/Benchmark.java            virtual-thread load generator with latency percentiles
```

## Design trade-offs and future work
- **Size-tiered vs. leveled compaction.** Tiered compaction rewrites less data per write but makes worse use of space and reads than leveled. A `LeveledCompactionPolicy` with non-overlapping key ranges per level would be the natural next step.
- **Single writer.** Writes are serialized, as in LevelDB. Group commit (batching concurrent writers into one WAL append and fsync) would raise write throughput under `--wal-sync always`.
- **No MVCC snapshots.** Scans hold a shared lock rather than pinning a sequence-numbered snapshot. Adding sequence numbers would allow long-running iterators without blocking table swaps.
- **Replication.** Raft-based replication of the WAL would turn this into a distributed store.
