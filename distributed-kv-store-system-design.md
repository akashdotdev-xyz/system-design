# Distributed Key-Value Store System Design (End-to-End)

> Goal: design a highly available, horizontally scalable key-value store: `put(key, value)` and `get(key)` across hundreds of machines, surviving node and data-center failures. Think Amazon Dynamo / DynamoDB, Apache Cassandra, Riak, or (on the strongly consistent side) etcd and TiKV.

---

## 0. Why this problem matters

Every earlier guide said "store it in Redis/Cassandra/DynamoDB". This one opens that box. It's the problem where the **fundamental distributed systems trade-offs** show up directly:
- **Partitioning**: how do you spread keys across nodes and add nodes without reshuffling everything? (**consistent hashing**)
- **Replication**: how many copies, where, and how do they agree? (**quorums**, **leader vs leaderless**)
- **CAP / PACELC**: during a network partition, do you stay available or stay consistent?
- **Conflicts**: two writes to the same key on different replicas: which wins? (**vector clocks**, **last-writer-wins**, **CRDTs**)
- **Failure detection and repair**: **gossip**, **hinted handoff**, **read repair**, **Merkle trees**.
- **Storage engine**: why write-heavy stores use **LSM trees**.

The single most important insight:

> **Partition with consistent hashing, replicate each key to N nodes, and make consistency a tunable dial via quorums: with N replicas, writes waiting for W acks and reads waiting for R replies overlap whenever R + W > N.** A Dynamo-style (leaderless) store picks availability: any replica can take writes, conflicts are detected with vector clocks (or resolved with timestamps), and divergence is repaired in the background (hinted handoff, read repair, Merkle-tree anti-entropy). If you need linearizability instead, put a **consensus group (Raft) per partition**, and accept that a partition without a majority can't take writes.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | `put(key, value)`, `get(key)`, `delete(key)`. Keys up to ~1 KB, values up to ~1 MB (typically < 10 KB). |
| F2 | Optional per-request consistency level (ONE, QUORUM, ALL). |
| F3 | Optional TTL per key. |

### 1.2 Out of scope (mention)
Secondary indexes, range scans across partitions, multi-key transactions (mention how Spanner/FoundationDB do them), SQL.

### 1.3 Non-functional
| Property | Target |
|---|---|
| **Scale** | Petabytes, millions of ops/s; add nodes without downtime |
| **Availability** | "Always writable" (Dynamo's shopping-cart requirement), survives node and AZ failures |
| **Latency** | p99 < 10 ms for single-key ops within a region |
| **Durability** | Acknowledged writes survive node crashes |
| **Consistency** | Tunable: eventual by default, strong when requested |
| **Operations** | Automatic failure detection, rebalancing, repair; heterogeneous hardware |

---

## 2. Back-of-the-envelope estimation
Assumptions: **100 TB** of data, replication factor **3**, **1 M ops/s** (70% reads), avg value 1 KB.

| Metric | Value |
|---|---|
| Raw storage | 100 TB × 3 = **300 TB** (+ overhead for compaction ~1.5×) ≈ **450 TB** |
| Nodes (4 TB usable SSD each) | ~**115 nodes**; at 50% target fill → **~230 nodes** |
| Throughput per node | 1 M ops/s × 3 replicas (writes) / 230 ≈ **~5–10 K ops/s/node**: comfortable for SSD + LSM |
| Network | 1 M × 1 KB × ~3 ≈ **3 GB/s** cluster-wide |

What the numbers tell you:
- No single machine holds the data → **partitioning** is mandatory.
- At ~200 nodes, **some node is always failing** → replication and automatic repair are not optional.
- Per-node load is modest; the design challenge is **coordination**, not raw speed.

---

## 3. Single-Node Building Block: the Storage Engine

Before distributing, each node needs a fast local store.

### 3.1 LSM tree (Cassandra, RocksDB, LevelDB, HBase, ScyllaDB)
```
put(k, v) ──► commit log (append, fsync)  ──►  memtable (sorted, in memory)
                                                   │ when full
                                                   ▼
                                         flush → SSTable (immutable, sorted file on disk)
                                                   │
                                     background compaction merges SSTables,
                                     drops overwritten/deleted values
get(k) ──► memtable → Bloom filter per SSTable → newest SSTable containing k
```
- **Writes are sequential appends** → very fast; ideal for write-heavy workloads.
- **Reads** may check several SSTables; **Bloom filters** skip files that definitely don't have the key; a **block cache** keeps hot blocks.
- **Deletes** are writes of a **tombstone**, removed later by compaction (after a grace period so replicas can learn about the delete).
- Compaction strategies: **size-tiered** (write-optimized) vs **leveled** (read-optimized, less space amplification).

### 3.2 B-tree (most SQL DBs, BoltDB, WiredTiger)
In-place updates; better read latency, worse write amplification for random writes. Mention as the alternative.

---

## 4. Deep Dive #1: Partitioning with Consistent Hashing

### 4.1 Why not `hash(key) mod N`?
Adding one node changes `N`, so almost every key moves. Rebalancing petabytes for one node is unacceptable.

### 4.2 Consistent hashing
- Hash both nodes and keys onto a ring `[0, 2^64)`.
- A key belongs to the **first node clockwise** from its hash.
- Adding/removing a node only moves keys between it and its neighbor: **~1/N of the data**.

```
            0
       N3 ● ─── ● N1
      /             \
   k2 ×              × k1 → N1? no: first node clockwise from k1
     |                |
   N2 ●──────────────●  N4
```

### 4.3 Virtual nodes (vnodes)
Plain consistent hashing gives uneven ranges and, when a node dies, dumps all its load on one neighbor. Fix: each physical node owns **many points on the ring** (e.g. 128–256 vnodes).
- Load spreads evenly; a failed node's ranges are taken over by many nodes in parallel (faster recovery).
- **Heterogeneous hardware**: a bigger machine gets more vnodes.
- Alternative used by DynamoDB/Cassandra (newer) and Kafka-style systems: **fixed number of partitions** (e.g. 4,096) assigned to nodes by a placement service; moving a partition is the unit of rebalancing. Easier to reason about; same goal.

### 4.4 Replication placement
Key `k` is stored on the **N distinct physical nodes** found walking clockwise from its position (the **preference list**), skipping vnodes of nodes already chosen, and spreading across **racks/AZs** so one AZ failure doesn't take all replicas.

---

## 5. Deep Dive #2: Replication and Quorums

### 5.1 Leaderless (Dynamo, Cassandra, Riak)
Any replica can accept writes. A **coordinator** (any node that receives the request, or the first node in the preference list) forwards to all N replicas and waits for:
- **W** acks for a write,
- **R** replies for a read.

```
N = 3, W = 2, R = 2
client ──put──► coordinator ──► A ✓
                            ──► B ✓   → 2 acks = success
                            ──► C (slow, will get it later)
client ──get──► coordinator ──► A (v2)
                            ──► C (v1)   → returns newest (v2), repairs C
```

**R + W > N** → every read quorum overlaps every write quorum in at least one node → reads see the latest acknowledged write (in the absence of concurrent writes and sloppy quorums).

| Config (N=3) | Behavior |
|---|---|
| W=1, R=1 | Fastest, most available, may read stale data |
| W=2, R=2 | Balanced; overlaps; typical "QUORUM" |
| W=3, R=1 | Fast reads, writes fail if any replica is down |
| W=1, R=3 | Fast writes, slow reads |

Quorum overlap is **not** full linearizability (concurrent writes, failed writes partially applied, clock-based conflict resolution can still produce anomalies). Say this in an interview; it shows depth.

### 5.2 Leader-based per partition (Raft/Paxos: etcd, TiKV, CockroachDB, Spanner, DynamoDB internally)
Each partition is a **Raft group** of 3–5 replicas. One leader orders all writes; a write commits once a **majority** has it in their log.
- **Linearizable** reads and writes (reads go through the leader with a lease or read-index).
- During a partition, the minority side **can't write** (CP).
- Leader election takes a few seconds after a failure → brief unavailability per partition.

### 5.3 CAP and PACELC
- **CAP**: during a **P**artition, choose **C**onsistency (reject some requests) or **A**vailability (accept, risk divergence).
- **PACELC**: **E**lse (no partition), choose **L**atency or **C**onsistency. Dynamo/Cassandra: PA/EL. Spanner/etcd: PC/EC.
- A good answer: "Shopping cart / session / feed data → AP with conflict resolution. Account balances, locks, config → CP."

---

## 6. Deep Dive #3: Conflict Detection and Resolution (leaderless)

With W < N and concurrent writers, replicas can hold **different versions** of a key.

### 6.1 Last-writer-wins (LWW)
Attach a timestamp; the highest wins. Simple (Cassandra does this per column). **Danger**: clock skew silently drops writes; concurrent writes lose data. Fine when overwrites are idempotent or data is append-only.

### 6.2 Vector clocks (Dynamo, Riak)
Each version carries a list of `(node, counter)`:
```
v1 [Sx:1]               written via node Sx
v2 [Sx:2]               updated via Sx           (v2 descends from v1)
v3 [Sx:2, Sy:1]         updated via Sy from v2
v4 [Sx:2, Sz:1]         updated via Sz from v2   (concurrent with v3!)
```
- If one clock ≥ the other in every entry, it **descends** → keep the newer, discard the older.
- Otherwise they're **concurrent** → keep **both** as siblings; the next `get` returns both and the **client merges** (Dynamo's shopping cart: union of items) and writes back with the merged context.
- Clocks are pruned when too long (bounded size), which can cause false conflicts (rare).

### 6.3 CRDTs
Data types whose concurrent updates merge automatically and deterministically: G-Counter, PN-Counter, OR-Set, LWW-Register, maps. Riak and Redis Enterprise (active-active) use them. Great for counters, sets, flags, collaborative state.

### 6.4 Which to choose?
| Data | Resolution |
|---|---|
| Idempotent overwrites (user profile field, cache) | LWW |
| Shopping cart, set membership | Vector clocks + app merge, or OR-Set CRDT |
| Counters (likes) | PN-Counter CRDT |
| Money, uniqueness constraints | Don't use leaderless; use consensus (CP) |

---

## 7. Deep Dive #4: Failure Handling

### 7.1 Failure detection: gossip
- No central master that tracks liveness (it would be a single point of failure and a bottleneck).
- Every second, each node sends its **membership list with heartbeat counters** to a few random peers; they merge. Information spreads in O(log N) rounds.
- A node whose heartbeat hasn't increased for T seconds is **suspected**, then declared down. **Phi accrual failure detector** (Cassandra) outputs a suspicion level instead of a binary timeout, adapting to network jitter.
- Gossip also spreads ring membership/token ownership and schema.

### 7.2 Temporary failures: sloppy quorum + hinted handoff
If a replica in the preference list is down, the coordinator writes to the **next healthy node** on the ring along with a **hint**: "this belongs to node C". When C comes back, the hint is handed off and deleted. Writes stay available even when preferred replicas are down ("always writable"). Trade-off: a sloppy quorum may not overlap a read quorum, so consistency is weaker during failures.

### 7.3 Permanent failures and drift: anti-entropy with Merkle trees
Replicas can still diverge (missed hints, bit rot). Background repair:
- Each node builds a **Merkle tree** per key range: leaves = hashes of key buckets, parents = hash of children.
- Two replicas compare roots; if equal, done. Otherwise descend only into differing subtrees → find differing buckets → exchange only those keys.
- Data transferred is proportional to the **difference**, not the data size.

### 7.4 Read repair
During a read with R > 1, if the coordinator sees a stale replica, it writes the newest version back to it (synchronously or async). Cheap, opportunistic, fixes hot keys fast.

### 7.5 Data center failure
Replicate across DCs (e.g. 3 replicas per DC). Use **LOCAL_QUORUM** for low latency (quorum within the local DC) and async replication between DCs. If a DC fails, clients fail over; some recent writes may be in-flight (RPO > 0 unless you use cross-DC quorums at a latency cost).

---

## 8. High-Level Architecture

```
 Clients (smart client knows the ring, or any node as coordinator)
     │ put/get(key, consistency)
     ▼
┌──────────────────────────────────────────────────────────────┐
│                         Ring of nodes                         │
│  ┌─────────┐   ┌─────────┐   ┌─────────┐   ┌─────────┐        │
│  │ Node A  │◄─►│ Node B  │◄─►│ Node C  │◄─►│ Node D  │ ...    │  gossip (membership,
│  │ vnodes  │   │ vnodes  │   │ vnodes  │   │ vnodes  │        │  ring, health)
│  └─────────┘   └─────────┘   └─────────┘   └─────────┘        │
│  each node: request coordinator + replica + storage engine     │
└──────────────────────────────────────────────────────────────┘

Per node:
  ┌──────────────────────────────────────────┐
  │ API / coordinator: route by ring, quorum │
  │ Replication: hints, read repair          │
  │ Failure detector (gossip, phi accrual)   │
  │ Anti-entropy (Merkle trees)              │
  │ Storage engine: commit log → memtable →   │
  │   SSTables + Bloom filters, compaction   │
  └──────────────────────────────────────────┘
```

**Symmetric design**: every node runs the same code and can coordinate any request. No special master for the data path (Dynamo principle: decentralization, symmetry). Some systems add a small metadata service (ZooKeeper/etcd) only for cluster config.

**Client routing**: either a **smart client** that knows the ring and sends directly to a replica (saves a hop), or any node coordinates and forwards.

---

## 9. End-to-End Flows

### 9.1 Write with N=3, W=2
1. Client `put("cart:42", v, ctx)` → coordinator computes `hash(key)` → preference list [A, B, C].
2. Coordinator increments its entry in the vector clock (or attaches a timestamp), sends to A, B, C.
3. Each replica: append to commit log (fsync policy), insert into memtable, ack.
4. A and B ack → success to client. C acks later or misses it.
5. If C was down: the write went to D with a hint for C; D replays it when gossip says C is back.

### 9.2 Read with R=2
1. Coordinator asks A, B, C (or the 2 fastest + a digest request to the third).
2. A returns v5, C returns v4 → v5 descends v4 → return v5; read-repair C.
3. If two versions are concurrent → return both siblings to the client for merge.

### 9.3 Adding a node
1. New node E joins, picks vnode tokens, gossips its arrival.
2. For each range E now owns, it **streams** data from the current replicas (while those keep serving).
3. Once caught up, ownership switches; old replicas drop data they no longer own (cleanup).

---

## 10. Scaling and Failure Modes

| Failure / pressure | Mitigation |
|---|---|
| Node crash | Replicas serve; hinted handoff buffers writes; rejoin and catch up |
| Node lost permanently | Remove from ring; vnodes' ranges re-replicated from surviving replicas in parallel |
| Network partition | AP: both sides accept writes, reconcile later. CP: minority side rejects writes |
| Hot key | Cache in front; split the key (`key#shard`); replicate reads; client-side caching |
| Clock skew (LWW) | NTP, bounded skew assumptions, or use vector clocks/hybrid logical clocks |
| Tombstone build-up | `gc_grace` period then compaction; avoid delete-heavy patterns (queues) |
| Compaction storms | Throttle compaction; leveled vs size-tiered choice by workload |
| Large partitions (wide rows) | Bound partition size in data modeling; split by time bucket |
| Cross-DC latency | LOCAL_QUORUM + async cross-DC replication |

---

## 11. Trade-off Summary

| Decision | Chosen (AP design) | Alternative | Why |
|---|---|---|---|
| Partitioning | Consistent hashing with vnodes | Mod-N hashing; range partitioning | Minimal movement on resize; even load |
| Replication | Leaderless, N=3 across AZs | Leader per partition (Raft) | Always writable; no election pause |
| Consistency | Tunable R/W quorums | Fixed strong consistency | Per-request latency vs freshness |
| Conflicts | Vector clocks + app merge (or LWW where safe) | LWW everywhere | Don't silently lose concurrent writes |
| Temporary failures | Sloppy quorum + hinted handoff | Strict quorum (fail writes) | Availability during failures |
| Divergence repair | Read repair + Merkle trees | Full data comparison | Transfer only differences |
| Membership | Gossip + phi accrual | Central coordinator heartbeats | No SPOF, scales to many nodes |
| Storage engine | LSM tree | B-tree | Write-heavy, sequential I/O |
| When correctness is critical | Raft per partition (CP) | Leaderless | Linearizability for money, locks |

---

## 12. Interview Walkthrough (45 min)
1. **(5)** Requirements: API, value size, consistency needs, availability needs, scale. Ask: "Is availability or consistency more important?"
2. **(5)** Estimates: data size × RF, node count, ops per node.
3. **(5)** Single node: LSM tree (commit log, memtable, SSTables, Bloom filters, compaction).
4. **(10)** Partitioning: mod-N problem → consistent hashing → vnodes → preference lists across AZs.
5. **(15)** Replication: quorums (R + W > N), CAP/PACELC, leaderless vs Raft; conflicts with vector clocks/LWW/CRDTs; failures with gossip, hinted handoff, read repair, Merkle trees.
6. **(5)** Flows (write, read, add node) and failure modes.

---

## 13. Practice Questions (with short answers)
1. **Why consistent hashing over mod-N?** Adding/removing a node moves only ~1/N of keys instead of nearly all.
2. **Why virtual nodes?** Even load distribution, parallel recovery when a node fails, and weighting by hardware capacity.
3. **What does R + W > N guarantee?** Read and write quorums overlap, so a read contacts at least one replica with the latest acknowledged write. It's not full linearizability under concurrency or sloppy quorums.
4. **What's a sloppy quorum?** When preferred replicas are down, writes go to other healthy nodes with hints; improves availability but weakens the overlap guarantee.
5. **How do vector clocks detect conflicts?** If neither version's clock dominates the other, they're concurrent; keep both and let the client merge.
6. **Why is LWW dangerous?** Clock skew or concurrent writes cause silent data loss.
7. **How do replicas find differences cheaply?** Merkle trees per key range: compare hashes top-down and sync only differing buckets.
8. **How does the cluster know a node is down without a master?** Gossip of heartbeat counters plus a phi accrual failure detector.
9. **When would you use Raft instead of leaderless replication?** When you need linearizability (locks, balances, unique constraints) and can accept unavailability on the minority side of a partition and brief election pauses.
10. **Why LSM trees for this?** Writes become sequential appends; Bloom filters and caching keep reads fast enough; compaction reclaims space.
11. **How do deletes work in a leaderless store?** Tombstones, replicated like writes, removed only after a grace period so a stale replica doesn't resurrect the value.

---

## 14. References
- DeCandia et al., "Dynamo: Amazon's Highly Available Key-value Store" (SOSP 2007).
- Lakshman & Malik, "Cassandra: A Decentralized Structured Storage System" (2010).
- Karger et al., "Consistent Hashing and Random Trees" (1997).
- Ongaro & Ousterhout, "In Search of an Understandable Consensus Algorithm (Raft)" (2014).
- O'Neil et al., "The Log-Structured Merge-Tree" (1996); RocksDB wiki.
- Shapiro et al., "Conflict-free Replicated Data Types" (2011).
- Hayashibara et al., "The φ Accrual Failure Detector" (2004).
- Abadi, "Consistency Tradeoffs in Modern Distributed Database System Design" (PACELC, 2012).
- Martin Kleppmann, *Designing Data-Intensive Applications*, ch. 3, 5, 6, 9.
- *System Design Interview Vol. 1* (Alex Xu), ch. 6 "Design a Key-Value Store".
