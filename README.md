# mini-object-store

[![CI](https://github.com/msairisheesh1010/mini-object-store/actions/workflows/ci.yml/badge.svg)](https://github.com/msairisheesh1010/mini-object-store/actions/workflows/ci.yml)
![Java](https://img.shields.io/badge/Java-21-orange)
![Dependencies](https://img.shields.io/badge/runtime%20dependencies-0-brightgreen)
![License](https://img.shields.io/badge/license-MIT-green)

**A small S3-style distributed object store that survives two simultaneous node failures, notices silent
data corruption, and repairs itself.** Written in Java 21 with zero runtime dependencies. The consistent
hashing, Reed-Solomon erasure coding, write-ahead log and repair engine are all built from scratch.

```
$ curl -X PUT --data-binary @photo.jpg "localhost:8080/objects/photo.jpg?scheme=erasure"
{"key":"photo.jpg","version":1,"size":300000,"scheme":"ERASURE","shards":6,"sha256":"0de1aa8d..."}

$ docker compose kill node3 node6        # two nodes die at once
$ curl localhost:8080/objects/photo.jpg  # still returns the exact bytes, rebuilt from 4 of 6 shards
```

## What it does

| Feature | How |
|---|---|
| **Data placement** | Consistent hashing with 64 virtual nodes per server. Adding a node moves only ~1/N of the keys, and the load stays within ±25% across nodes (both are tested). |
| **Two durability schemes** | **3-way replication** (write quorum 2) or **Reed-Solomon RS(4,2) erasure coding**. Both survive any 2 failures; erasure coding uses **1.5x** storage instead of **3x**. |
| **Erasure coding from scratch** | GF(2⁸) arithmetic with log/exp tables, a systematic encoding matrix (identity stacked on a Cauchy matrix, so *any* 4 of 6 shards can rebuild the object), and Gauss-Jordan inversion to decode. |
| **Corruption detection** | Every shard has a SHA-256 checksum, verified on every read, plus an end-to-end checksum on the whole object. Bit rot is detected, routed around, and repaired. |
| **Self-healing** | Heartbeats mark a node DOWN after 2 missed beats. That triggers a rebuild of its shards onto other live nodes. **Read repair** fixes damage a read runs into, and a **scrub** re-verifies every shard. When a node comes back, objects that couldn't be fully rebuilt get topped up. |
| **Crash-safe metadata** | An append-only write-ahead log is written *before* memory is updated, and replayed on restart. A torn last line from a crash is detected and skipped. Repairs commit with **compare-and-set on the object version**, so a concurrent overwrite always wins. |
| **Atomic writes on nodes** | Write to a temp file, then `rename`. A reader never sees half a shard. Shard ids are validated to block path traversal. |

## Architecture

```mermaid
flowchart LR
    C[Client] -->|PUT/GET /objects/key| G[Gateway<br/>ObjectService]
    G --> R[HashRing<br/>64 vnodes/node]
    G --> M[(MetadataStore<br/>WAL on disk)]
    G -->|shards over HTTP| N1[node-1] & N2[node-2] & N3[node-3] & N4[node-4] & N5[node-5] & N6[node-6]
    H[Membership<br/>heartbeats] -.->|DOWN / UP events| RP[RepairService]
    G -.->|read repair queue| RP
    RP -->|rebuild missing shards| N1 & N6
    H -.->|/health| N1 & N2 & N3 & N4 & N5 & N6
```

**Write path (erasure).** Split into 4 data shards and compute 2 parity shards. Pick the first 6 live
nodes clockwise on the ring and write all shards in parallel on virtual threads. The write succeeds once
**k+1 = 5** shards are stored, so even a brand-new object can survive another failure. Metadata is
committed only after that, so a failed write is never visible.

**Read path.** Fetch shards in parallel, drop any that are missing or fail their checksum, and decode
from any 4. If anything was missing, the key goes on the repair queue.

**Storage nodes are deliberately dumb.** They store opaque blobs by id and know nothing about objects.
That's what lets the gateway move and rebuild pieces freely.

## Benchmark

`java -jar target/mini-object-store.jar bench`: 500 objects x 256 KiB, 16 concurrent clients, 8 nodes,
everything on one 2-core cloud VM. Numbers vary roughly ±15% between runs.

| metric | replicated (3x) | erasure RS(4,2) |
|---|---|---|
| PUT p50 / p99 (ms) | 47 / 350 | 38 / 118 |
| GET p50 / p99 (ms) | 16 / 51 | 24 / 46 |
| PUT throughput (MiB/s) | 62.5 | 91.1 |
| GET throughput (MiB/s) | 209.7 | 159.6 |
| **storage overhead** | **3.00x** | **1.50x** |
| GET p50 / p99 with 2 nodes down (ms) | 15 / 29 | 19 / 171 |
| failed reads with 2 nodes down | 0 / 500 | 0 / 500 |
| rebuild after 2 node failures | 744 ms, 372 shards, 93 MiB written | 1343 ms, 713 shards, 45 MiB written |
| objects back at full redundancy | 500 / 500 | 500 / 500 |
| **lost objects** | **0** | **0** |

**What the numbers show:**
- **Erasure coding writes faster** here because it sends 1.5x the data instead of 3x. **It reads slower**
  because it has to fetch 4+ shards and decode instead of streaming one replica.
- **Rebuilding erasure-coded data writes half the bytes but takes longer.** Each lost shard is recomputed
  from 4 surviving shards, which costs more reads and CPU. That's the classic repair-bandwidth trade-off,
  and why real systems keep hot data replicated and cold data erasure-coded.
- **Degraded p99 jumps for erasure coding** because a read that lands on a missing data shard has to do a
  full decode.

## Failure testing

27 tests, all against real HTTP servers and real files:

- **`ReedSolomonTest`**: all 21 ways to lose up to 2 of 6 shards recover the exact bytes, losing 3 fails
  loudly, every shard can be rebuilt bit-identically, and other geometries such as RS(10,4) work.
- **`ClusterIntegrationTest`**: reads with 2 nodes down; repair restores full redundancy on distinct
  nodes and then survives 2 *more* failures; a flipped byte on disk is detected, decoded around and
  healed by read repair; a scrub finds corruption nobody has read; losing 3 shards is reported as
  `unrecoverable` and never returns wrong data; writes succeed during an outage; a node-down event
  triggers a rebuild with no manual step; full HTTP API round trip.
- **`ChaosTest`**: 12 randomised rounds on 7 nodes. Kill 2 nodes, or kill 1 node and rot shards in 5
  objects. Keep writing and reading the whole time, then repair and restart. **Invariant: no
  acknowledged write is ever lost or returned wrong.**
- **`MetadataStoreTest`**: WAL replay after restart (including keys with tabs and commas), torn-write
  recovery, compare-and-set.

## Run it

```bash
# build, run tests
mvn -q package

# whole cluster in one process (8 nodes + gateway on :8080)
java -jar target/mini-object-store.jar demo

# or a real multi-container cluster (8 nodes + gateway), then break it
docker compose up -d --build
./scripts/chaos-demo.sh

# benchmark
java -jar target/mini-object-store.jar bench --objects 500 --size 262144
```

**API**

```
PUT    /objects/{key}?scheme=replicated|erasure    (default erasure)
GET    /objects/{key}
DELETE /objects/{key}
GET    /objects                                    list keys
GET    /cluster                                    node states + counters
POST   /admin/repair?scrub=true|false              run a repair pass, returns a report
```

## Design decisions and trade-offs

- **Erasure-write quorum is k+1, not k.** Acknowledging after only 4 of 6 shards would mean a fresh object
  could be lost to a single further failure. One extra shard buys a real safety margin for little latency.
- **Repair never overwrites a newer version.** It reads metadata at version *v*, rebuilds, and commits only
  if the object is still at *v*. If a client overwrote it meanwhile, the repair's work is thrown away.
- **Failure threshold of 2 heartbeats.** One lost ping shouldn't trigger moving gigabytes. Too many
  delays recovery.
- **Bounded repair concurrency (16).** After a failure, rebuilding everything at once would starve client
  traffic.
- **A 10x latency bug I found while benchmarking:** small GETs took about 45 ms. The cause was the JDK
  HTTP server sending headers and body as separate TCP writes, so Nagle's algorithm waited for a delayed
  ACK. Turning on `TCP_NODELAY` (`sun.net.httpserver.nodelay`) took reads to about 4 ms.

## Known limitations (what I'd build next)

- **The gateway is a single point of failure.** Its metadata lives on one machine. Next step: replicate
  the WAL with Raft across 3 gateways.
- **Objects are buffered in memory.** Large objects should be streamed in fixed-size stripes.
- **The WAL never compacts.** It needs periodic snapshots and truncation.
- **Orphaned shards** (for example, a node that was down during a delete) are not garbage-collected yet.

## Layout

```
src/main/java/io/github/msairisheesh/objectstore/
  ring/HashRing.java            consistent hashing, virtual nodes
  ec/GaloisField.java           GF(2^8) arithmetic
  ec/ReedSolomon.java           encode / decode / reconstruct single shard
  node/StorageNode.java         storage server (JDK HttpServer, virtual threads)
  node/NodeClient.java          HTTP client with timeouts
  meta/MetadataStore.java       in-memory map + write-ahead log
  cluster/Membership.java       heartbeats, UP/DOWN events
  gateway/ObjectService.java    read/write path, quorums, checksums
  gateway/RepairService.java    rebuild, read repair, scrub
  gateway/GatewayServer.java    client HTTP API
  bench/Benchmark.java          numbers above
src/test/java/...               27 tests incl. chaos test
```

## License

MIT © Sai Risheesh Meka
