# Distributed Cache System Design (End-to-End)

> Goal: design an in-memory caching layer (like Memcached, Redis Cluster, or Facebook's TAO/memcache fleet) that sits in front of databases and services, serving millions of reads per second with sub-millisecond latency, and that stays correct enough and stable under failures, hot keys, and traffic spikes.

---

## 0. Why this problem matters

Every earlier guide leaned on "cache it in Redis". This one opens that box. A cache looks trivial (`get`/`set` in a hash map) until:
- **It doesn't fit on one machine** → partitioning (consistent hashing again, from the KV store guide).
- **Memory is full** → eviction policies (LRU, LFU, TTL).
- **The source of truth changes** → invalidation and consistency (the famously hard problem).
- **A popular key expires** and 10,000 requests hit the database at once → **cache stampede**.
- **One key gets 1 M requests/s** → **hot keys** overwhelm a single node.
- **A cache node dies** → the database suddenly receives traffic it was never sized for.

The single most important insight:

> **A cache is an optimization you must be able to lose, so design for misses, not hits.** Partition keys with consistent hashing, bound memory with eviction (LRU/LFU + TTL), and keep data correct enough with **cache-aside + delete-on-write + TTL as a safety net**. Then protect the database from the cache's failure modes: **request coalescing / leases** against stampedes, **local L1 caches and key replication** against hot keys, **jittered TTLs** against synchronized expiry, and **gradual warm-up** when nodes are replaced. The database must survive the cache's worst day.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | `get(key)`, `set(key, value, ttl)`, `delete(key)`; optional multi-get. |
| F2 | TTL per key; automatic eviction when memory is full. |
| F3 | Optional: atomic ops (`incr`, `CAS`), richer types (lists, sorted sets: Redis). |

### 1.2 Out of scope (mention)
Persistence-as-a-database (Redis as primary store), CDN/HTTP caching (mention as another layer), cross-region active-active details.

### 1.3 Non-functional
| Property | Target |
|---|---|
| **Latency** | p99 < 1 ms within a data center |
| **Throughput** | Millions of ops/s; scale horizontally |
| **Hit ratio** | High (e.g. > 95%) for the workloads it serves |
| **Availability** | Node failures shouldn't take down the app or overload the DB |
| **Consistency** | Eventual; staleness bounded (seconds) and invalidation reliable |
| **Memory efficiency** | Low overhead per item; predictable memory usage |

---

## 2. Back-of-the-envelope estimation
Assumptions: **10 M reads/s** at peak, 95% hit ratio, hot data set **5 TB**, avg item **1 KB**.

| Metric | Value |
|---|---|
| Cache QPS | **10 M/s**; a single Memcached/Redis node does ~100 K–1 M ops/s → **~20–100 nodes** for throughput |
| Memory | 5 TB / 64 GB usable per node ≈ **~80 nodes** (+ replication if used) |
| DB traffic | 5% misses → **500 K/s** to the DB. If the hit ratio drops to 80% → **2 M/s** (4× more!) |
| Network | 10 M × 1 KB ≈ **10 GB/s** cluster-wide → per node ~100+ MB/s (NIC limits matter for big values) |

What the numbers tell you:
- **Small hit-ratio changes have big DB effects.** Going from 95% to 90% doubles DB load. Losing a cache node or a cold restart can overload the DB.
- Network bandwidth per node, not CPU, often limits throughput with large values → keep values small, compress, avoid huge keys.

---

## 3. Where Caches Live

```
Client (browser/app cache) → CDN → API servers [L1 in-process cache] → distributed cache [L2] → DB [buffer pool]
```
| Layer | Pros | Cons |
|---|---|---|
| In-process (L1, e.g. Caffeine/Guava) | Nanoseconds, no network | Small, duplicated per server, hard to invalidate everywhere |
| Distributed (L2: Memcached/Redis) | Shared, large, one place to invalidate | Network hop (~0.2–1 ms) |
| Sidecar/proxy (mcrouter, Twemproxy, Envoy) | Routing, pooling, replication logic out of apps | Extra hop |

This guide focuses on the distributed tier, plus L1 for hot keys.

---

## 4. Caching Patterns

| Pattern | Read | Write | Notes |
|---|---|---|---|
| **Cache-aside (lazy loading)** | App reads cache; on miss reads DB and sets cache | App writes DB, then **deletes** cache key | Most common (Facebook memcache). Cache only holds what's read. |
| **Read-through** | Cache library loads from DB on miss | — | Same as cache-aside but encapsulated |
| **Write-through** | — | Write cache and DB synchronously | Cache always warm for written keys; slower writes; caches data that may never be read |
| **Write-behind (write-back)** | — | Write cache; flush to DB asynchronously | Fast writes; **risk of data loss**; use for counters/metrics, not money |
| **Refresh-ahead** | Refresh popular keys before they expire | — | Avoids misses on hot keys; wastes work on cold ones |

**Default answer: cache-aside with delete-on-write and TTL.**

### 4.1 Why delete instead of update on write?
```
T1: write DB x=1          T2: write DB x=2
T2: set cache x=2         T1: set cache x=1     ← cache ends with stale 1 forever (until TTL)
```
Concurrent updates can land in the wrong order. **Deleting** is idempotent and order-independent; the next read repopulates from the DB.

### 4.2 The remaining race (and leases)
```
Reader: miss → read DB (x=1) ............................. set cache x=1  ← stale!
Writer:                     write DB x=2 → delete cache
```
The reader read the old value before the write and set it after the delete. Fixes:
- **Leases** (Facebook memcache): on a miss, the cache gives the reader a **lease token**. A `delete` invalidates outstanding leases. The reader's `set` is rejected if its lease is no longer valid.
- **Versioned sets**: store a version (DB row version / updated_at); only set if newer (`CAS`).
- **Short TTL** as a safety net: stale data lives at most TTL seconds.
- **Delayed double delete**: delete, then delete again after ~1 s. Crude but common.

### 4.3 Making invalidation reliable
If the app crashes between "write DB" and "delete cache", the cache stays stale. More robust: **invalidate from the DB's change stream** (CDC: MySQL binlog / Postgres WAL → invalidation service → delete keys). Facebook's **mcsqueal** reads MySQL commit logs and broadcasts deletes; this also handles cross-region invalidation.

---

## 5. Deep Dive #1: Partitioning and Topology

### 5.1 Consistent hashing
Same as the KV store guide: hash keys onto a ring with **virtual nodes**; adding/removing a node remaps only ~1/N of keys (those keys become misses, not errors). With `hash mod N`, adding one node would invalidate almost the entire cache → DB meltdown.

Redis Cluster uses **16,384 hash slots** assigned to nodes (fixed partitions); moving a slot = moving its keys. Same effect.

### 5.2 Who routes?
| Option | How | Example |
|---|---|---|
| Client-side | Smart client library knows the ring | Memcached clients (ketama), Redis Cluster clients (MOVED redirects) |
| Proxy | Apps talk to a local proxy that routes | Facebook **mcrouter**, Twemproxy, Envoy |
| Server-side | Any node forwards | Some systems |

Proxies centralize routing config, connection pooling (fewer connections to each cache server), replication, and failover logic.

### 5.3 Replication: yes or no?
- **Memcached style**: no replication; a lost node = misses that hit the DB. Simple, max memory efficiency. OK if the DB can absorb one node's share of misses.
- **Redis style**: primary + replica per shard; failover via Sentinel/Cluster. Fewer misses on failure, reads can scale to replicas, but 2× memory and replicas can be slightly behind.
- **Pools**: Facebook splits keys into pools by access pattern (e.g. a small replicated pool for very hot keys, a large unreplicated pool for the rest).

---

## 6. Deep Dive #2: Eviction and Memory Management

### 6.1 Policies
| Policy | Evicts | Good for |
|---|---|---|
| **LRU** | Least recently used | General workloads; default |
| **LFU** | Least frequently used (with decay) | Stable popularity; resists one-time scans |
| **TTL-based** | Expired keys first | Time-bound data |
| **FIFO / random** | Oldest / random | Cheap; random is surprisingly decent |
| **W-TinyLFU** | Admission filter (frequency sketch) + LRU | Best hit ratio in many benchmarks (Caffeine) |

Implementation notes:
- **Exact LRU** = hash map + doubly linked list, O(1) per op, but list updates on every read cause lock contention. **Redis uses approximate LRU/LFU**: sample ~5 random keys, evict the best candidate. Close to real LRU at much lower cost.
- **Scan resistance**: a batch job reading many keys once can flush the hot set from LRU. LFU, segmented LRU (probation + protected segments), or TinyLFU admission fix this.
- **TTL expiry**: lazy (check on access) + active (background sampling of keys with TTLs). Redis does both.

### 6.2 Memory allocation
- Memcached **slab allocator**: memory split into slab classes by item size (64 B, 128 B, ...); avoids fragmentation, but memory can get stuck in the wrong slab class when the size mix changes (slab rebalancing fixes it).
- Redis uses jemalloc; watch **fragmentation ratio**; active defragmentation.
- Per-item overhead (~50–100 B) matters for tiny values: 1 B items in 100 B overhead waste memory → pack small items into hashes.
- Set `maxmemory` below physical RAM (leave room for fragmentation, replication buffers, forks for snapshots).

---

## 7. Deep Dive #3: Cache Stampede (Thundering Herd)

A hot key expires (or is deleted) → thousands of concurrent requests miss → all query the DB for the same value → DB overload → timeouts → more retries.

Fixes (use several):
| Technique | How |
|---|---|
| **Request coalescing / single-flight** | Per key, only one request loads from DB; others wait for its result (in-process: Go `singleflight`; distributed: a short lock `SET lock:key NX EX 5`) |
| **Leases** (Facebook) | Cache hands out one lease per key per few seconds; other clients get "wait and retry" (or a slightly stale value) |
| **Serve stale while revalidating** | Keep the old value past its soft TTL; one request refreshes in background, others get stale data |
| **Probabilistic early expiration** (XFetch) | Each reader recomputes early with probability increasing as expiry approaches; spreads refresh before the actual expiry |
| **TTL jitter** | `ttl = base ± random(10%)` so keys written together don't expire together |
| **Refresh-ahead for known hot keys** | Background job refreshes them before expiry |

Related: **cache penetration** (requests for keys that don't exist in the DB, e.g. attacks with random IDs) → cache **negative results** ("not found" with a short TTL) and/or a **Bloom filter** of existing keys in front.

---

## 8. Deep Dive #4: Hot Keys

One key (a celebrity profile, a flash-sale product, a config value) gets 1 M reads/s, but it lives on **one** cache node that handles maybe 200 K/s.

Fixes:
- **Local L1 cache** in app servers with a short TTL (1–5 s): the hot key is served from process memory; the cache node sees only a trickle. This is the most effective fix.
- **Key replication / splitting**: store N copies `key#1 ... key#N` on different nodes; readers pick a random suffix; writers delete/update all N.
- **Read replicas** of the shard (Redis) for read scaling.
- **Hot key detection**: sample requests in the proxy/client (heavy-hitter algorithms from the leaderboard guide), then automatically promote detected hot keys to L1 or replication.
- **Big values** (multi-MB) are their own hot spot (network): compress, split, or move to a blob store/CDN.

Write-hot keys (counters): shard the counter (`likes:post:1#0..#15`), sum on read; or aggregate in-process and flush periodically.

---

## 9. Deep Dive #5: Failures and Cold Starts

### 9.1 Node failure
- Misses for that node's keys go to the DB. With 100 nodes, it's ~1% of keys (fine). With 10 nodes, 10% of traffic suddenly hits the DB (maybe not fine).
- **Don't immediately remap** keys of a briefly flapping node to other nodes, or both get cold. Facebook uses a small pool of **Gutter servers**: when a node fails, clients send its traffic to gutter servers (short TTLs) instead of rehashing across the ring or going to the DB.
- With replication (Redis), promote a replica; a few writes may be lost (async replication), acceptable for a cache.

### 9.2 Cold start / new cluster
A brand-new, empty cluster at full traffic = 100% miss rate = DB down. Fixes:
- **Warm-up**: replay recent traffic or copy hot keys from an existing cluster before switching traffic.
- **Cold cluster warm-up** (Facebook): on a miss in the cold cluster, read from a warm cluster before going to the DB.
- **Gradual traffic shift**: 1% → 10% → 100%.

### 9.3 Protect the database
- DB-side **concurrency limits** and **load shedding**, so cache failures degrade latency instead of taking the DB down.
- Circuit breakers in the app: if the DB is overloaded, serve stale or degraded responses.

### 9.4 Cross-region
- Each region has its own cache. Writes go to the primary region's DB; invalidations propagate to all regions via the replication stream (CDC), so remote caches are deleted **after** the replica DB has the new data (otherwise a remote reader re-caches old data from a lagging replica). Facebook adds a "remote marker" trick for this.

---

## 10. High-Level Architecture

```
 App servers
 ┌──────────────────────────────────────────────┐
 │ app code → L1 cache (in-process, hot keys,    │
 │            TTL 1-5 s)                         │
 │         → cache client / local proxy           │
 │           (consistent hashing, pooling,        │
 │            single-flight, failover to gutter)  │
 └───────────────┬──────────────────────────────┘
                 │ get/set/delete (multiget batched)
                 ▼
 ┌─────────────────────────────────────────────────────┐
 │ Cache cluster (sharded by hash slot / ring)          │
 │  shard 1: primary (+ replica)   shard 2 ...  shard N │
 │  each: hash table, LRU/LFU eviction, TTL expiry,      │
 │        slab/jemalloc memory, leases                    │
 └─────────────────────────────────────────────────────┘
        ▲ delete keys                            │ misses
        │                                        ▼
 ┌──────────────────┐      CDC (binlog/WAL)  ┌────────────────┐
 │ Invalidation svc │◄───────────────────────│ Database        │
 └──────────────────┘                        └────────────────┘
 Gutter pool (small, short TTL) for failed shards
 Config service: shard map, membership, hot key list
 Metrics: hit ratio, evictions, latency, hot keys, memory, connections
```

---

## 11. End-to-End Flows

### 11.1 Read
1. App asks L1 for `user:42` → miss.
2. Client hashes key → shard 17 → `get` → miss.
3. Single-flight: this request takes the lease; others wait ~10 ms.
4. Load from DB, `set user:42 <v> ttl=3600±jitter` with the lease → success → waiters read from cache.

### 11.2 Write
1. App updates `users` row 42 in the DB.
2. App deletes `user:42` from the cache (fast path), and CDC also emits a delete (reliable path), invalidating any outstanding lease.
3. Next read repopulates.

### 11.3 Flash sale hot key
1. Proxy's sampler detects `product:991` at 400 K reads/s.
2. Config service marks it hot → clients cache it in L1 for 2 s (and/or replicate to 8 shards).
3. Shard 5 load drops from saturation to normal; staleness bounded by 2 s.

---

## 12. Scaling and Failure Modes

| Failure / pressure | Mitigation |
|---|---|
| Node failure | Consistent hashing limits impact; gutter pool or replica failover; DB load shedding |
| Stampede on hot key expiry | Single-flight/leases, stale-while-revalidate, early probabilistic refresh, TTL jitter |
| Hot key | L1 cache, key replication, read replicas, automatic detection |
| Stale data after write | Delete-on-write + CDC invalidation + leases/versioned sets + TTL |
| Penetration (nonexistent keys) | Negative caching, Bloom filter, input validation |
| Cold cluster | Warm-up from existing cluster, gradual traffic shift |
| Memory fragmentation / slab imbalance | Defrag, slab rebalancing, `maxmemory` headroom |
| Big values | Compress, split, or keep out of the cache |
| Connection explosion (thousands of app servers × hundreds of shards) | Proxies with connection pooling; UDP for gets (Facebook) |

---

## 13. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Pattern | Cache-aside, delete on write | Write-through / update on write | Simple, order-independent, caches only what's read |
| Invalidation | App delete + CDC deletes + TTL | TTL only | Fast and reliable; TTL as safety net |
| Race protection | Leases / versioned sets | Ignore | Prevents long-lived stale values |
| Partitioning | Consistent hashing / hash slots | Mod N | Adding nodes only invalidates ~1/N |
| Replication | Per use case (hot pool replicated, big pool not) | Always / never | Memory cost vs miss impact |
| Eviction | Approximate LRU/LFU (TinyLFU) + TTL | Exact LRU | Cheaper, scan-resistant |
| Stampede | Single-flight + stale-while-revalidate + jitter | Nothing | Protects the DB |
| Hot keys | L1 + replication + detection | Bigger node | One node can't serve 1 M QPS for one key |
| Node failure | Gutter pool | Rehash across ring | Avoids cascading cold misses |

---

## 14. Interview Walkthrough (45 min)
1. **(5)** Requirements: what's cached, read/write ratio, staleness tolerance, size, QPS.
2. **(5)** Estimates: nodes for memory and throughput; hit ratio → DB load sensitivity.
3. **(5)** Patterns: cache-aside vs write-through vs write-behind; delete vs update on write.
4. **(10)** Distribution: consistent hashing, client vs proxy routing, replication choices; eviction policies and memory.
5. **(15)** Deep dives: consistency races and leases/CDC; stampede; hot keys; penetration; node failure and cold start.
6. **(5)** Metrics to watch (hit ratio, evictions, p99, hot keys) and failure walkthrough.

---

## 15. Practice Questions (with short answers)
1. **Why delete the cache key on write instead of updating it?** Concurrent writers can apply cache updates out of order and leave a stale value; delete is idempotent and order-independent.
2. **What race remains with cache-aside, and how do you fix it?** A slow reader can set a value it read before a write that already deleted the key. Leases, versioned/CAS sets, and short TTLs fix it.
3. **What is a cache stampede?** Many requests miss the same hot key at once and all hit the DB. Fix with single-flight/leases, stale-while-revalidate, early refresh, TTL jitter.
4. **How do you handle a key getting 1 M reads/s?** In-process L1 cache with a short TTL, replicate the key across shards, read replicas; detect hot keys automatically.
5. **Why consistent hashing for caches?** Adding/removing a node remaps only ~1/N keys; with mod-N, nearly every key would miss and the DB would melt.
6. **LRU vs LFU?** LRU adapts quickly but is vulnerable to scans; LFU keeps consistently popular items but adapts slower (needs decay). TinyLFU combines both.
7. **What is cache penetration?** Requests for keys that don't exist anywhere bypass the cache every time. Cache negative results and use a Bloom filter.
8. **A cache node dies. What happens to the DB?** Its keys miss and hit the DB; bounded by consistent hashing; mitigate with replicas, gutter servers, and DB load shedding.
9. **How do you bring up a new empty cache cluster safely?** Warm it from an existing cluster or replay traffic; shift traffic gradually.
10. **When is write-behind acceptable?** For data where losing the last few seconds is OK (view counters, metrics), never for money or orders.
11. **How do you keep caches in another region consistent?** Invalidate from the replication stream after the regional DB replica has applied the change, so readers don't re-cache old data.

---

## 16. References
- Nishtala et al., "Scaling Memcache at Facebook" (NSDI 2013): leases, gutter pools, mcsqueal, regional invalidation.
- Bronson et al., "TAO: Facebook's Distributed Data Store for the Social Graph" (USENIX ATC 2013).
- Einziger, Friedman, Manes, "TinyLFU: A Highly Efficient Cache Admission Policy" (2017); Caffeine wiki.
- Vattani, Chierichetti, Lowenstein, "Optimal Probabilistic Cache Stampede Prevention" (XFetch, VLDB 2015).
- Redis documentation: eviction policies (approximate LRU/LFU), Redis Cluster hash slots, replication.
- Karger et al., "Consistent Hashing and Random Trees" (1997).
- AWS whitepaper: "Database Caching Strategies Using Redis".
