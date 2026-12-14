# Distributed Message Queue (Kafka) System Design (End-to-End)

> Goal: design a durable, high-throughput, horizontally scalable messaging system where producers publish messages to topics and many independent consumer groups read them, with ordering, replay, and configurable delivery guarantees. Think Apache Kafka, AWS Kinesis, Apache Pulsar, Redpanda.

---

## 0. Why this problem matters

Almost every earlier guide had a box labeled "Kafka": news feed fan-out, chat persistence, notification pipelines, crawler frontier, location streams. This guide opens that box. It teaches:
- **The log as a data structure**: an append-only, ordered, immutable sequence that many readers consume at their own pace.
- **Partitioning for scale, ordering within a partition**.
- **Replication with leaders, followers, and an in-sync replica set (ISR)**.
- **Consumer groups and offsets**: how one topic feeds many independent applications, each with load-balanced workers.
- **Delivery semantics**: at-most-once, at-least-once, and what "exactly-once" really means.

The single most important insight:

> **A topic is a partitioned, replicated, append-only log, and consumers track their own position (offset) in it.** Brokers don't track per-message acknowledgment or delete on consume; they append sequentially and serve reads from the page cache, which is why throughput is huge. Ordering is guaranteed **only within a partition**, so you pick the partition key (e.g. `user_id`) to keep related events in order. Durability comes from replicating each partition to an ISR and acknowledging with `acks=all`; delivery semantics come from **when the consumer commits its offset** relative to processing.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | Producers publish messages (key, value, headers, timestamp) to a named **topic**. |
| F2 | Consumers subscribe to topics in **consumer groups**: each message delivered to one consumer per group; every group gets all messages. |
| F3 | **Ordering**: messages with the same key are consumed in the order produced. |
| F4 | **Retention**: keep messages for a configured time/size (e.g. 7 days) regardless of consumption; consumers can **replay** from any retained offset. |
| F5 | Configurable delivery: at-most-once, at-least-once, exactly-once (within the system). |
| F6 | Optional: log compaction (keep only latest value per key). |

### 1.2 Out of scope (mention)
Complex routing (RabbitMQ exchanges), per-message TTL/priority, delayed messages (mention how to build them), stream processing engines (Flink/Kafka Streams) internals.

### 1.3 Non-functional
| Property | Target |
|---|---|
| **Throughput** | Millions of messages/s per cluster; GB/s |
| **Latency** | p99 publish-to-consume of a few ms to tens of ms |
| **Durability** | No acknowledged message lost on single-broker failure (or AZ failure) |
| **Availability** | Survive broker failures with automatic leader failover |
| **Scalability** | Add brokers and partitions without downtime |

---

## 2. Back-of-the-envelope estimation
Assumptions: **1 M messages/s** produced, avg **1 KB**, replication factor **3**, retention **7 days**, ~3 consumer groups reading everything.

| Metric | Value |
|---|---|
| Ingest | 1 M × 1 KB = **1 GB/s** |
| Replication traffic | 2 extra copies → **2 GB/s** between brokers |
| Consumer egress | 3 groups × 1 GB/s = **3 GB/s** |
| Storage | 1 GB/s × 86,400 × 7 × 3 ≈ **1.8 PB** (compression ~3–5× brings it to ~400–600 TB) |
| Brokers | at ~100 MB/s produce per broker (with replication + consumer reads) → **~10–30 brokers**, sized by disk too |

What the numbers tell you:
- **Network and disk sequential throughput** are the limits, not CPU. Design around sequential I/O, batching, compression, and zero-copy.
- **Storage is large but cheap** if written sequentially to HDD/SSD; **tiered storage** (old segments to S3) cuts cost further.

---

## 3. Core Concepts

```
Topic "orders" (3 partitions, RF=3)

Partition 0:  [0][1][2][3][4][5][6] ...  → append at the end
Partition 1:  [0][1][2][3] ...
Partition 2:  [0][1][2][3][4] ...
               ▲ offset: position in the partition's log

Consumer group "billing":   C1 ← P0, P1     C2 ← P2         (each partition → exactly one consumer in the group)
Consumer group "analytics": C3 ← P0, P1, P2                  (independent offsets)
```

| Concept | Meaning |
|---|---|
| **Topic** | Named stream of messages |
| **Partition** | Ordered, append-only log; the unit of parallelism, ordering, and replication |
| **Offset** | Message's position within a partition (monotonic integer) |
| **Producer** | Picks a partition (hash of key, or round robin / sticky if no key) and appends |
| **Broker** | Server storing partition replicas and serving reads/writes |
| **Leader / follower** | Each partition has one leader replica (handles reads/writes) and followers that copy it |
| **ISR** | In-sync replicas: followers caught up within a threshold |
| **Consumer group** | Set of consumers sharing the work; each partition assigned to one member |
| **Committed offset** | The group's progress per partition, stored durably (in Kafka: internal `__consumer_offsets` topic) |

### Queue vs log (why Kafka is different from RabbitMQ/SQS)
| Traditional queue (SQS, RabbitMQ) | Log (Kafka) |
|---|---|
| Message deleted after ack | Message retained for a time; consumers move an offset |
| Broker tracks per-message state | Consumer tracks one offset per partition |
| Natural for task queues, per-message retry, priorities | Natural for event streams, replay, many independent readers |
| Ordering weak or per-queue | Ordering per partition |

---

## 4. API Design

```
Producer
  send(topic, key, value, headers) → future<{partition, offset}>
  config: acks = 0 | 1 | all, linger.ms, batch.size, compression, enable.idempotence

Consumer
  subscribe([topics], group_id)
  poll(timeout) → [records]
  commit(offsets)                 (sync or async; or auto-commit)
  seek(partition, offset)         (replay)

Admin
  create_topic(name, partitions, replication_factor, retention, cleanup.policy=delete|compact)
  add_partitions, reassign_partitions, describe_consumer_groups (lag)
```

Wire protocol: binary over TCP, **batched**: a produce request carries many messages for many partitions; a fetch request returns up to N MB per partition.

---

## 5. High-Level Architecture

```
 Producers ──(batches, compressed, by partition leader)──┐
                                                         ▼
┌─────────────────────────────────────────────────────────────────────┐
│                               Brokers                                │
│  Broker 1                 Broker 2                 Broker 3           │
│  P0 (leader)              P0 (follower)            P0 (follower)      │
│  P1 (follower)            P1 (leader)              P1 (follower)      │
│  P2 (follower)            P2 (follower)            P2 (leader)        │
│   ▲  followers fetch from leaders (replication = pull)                │
└───┼─────────────────────────────────────────────────────────────────┘
    │                              ▲
    │                              │ metadata: which broker leads which partition
    │                    ┌─────────┴──────────────┐
    │                    │ Controller (KRaft quorum│  cluster metadata, leader election,
    │                    │ or ZooKeeper in old Kafka)│  partition assignment
    │                    └─────────────────────────┘
    ▼
 Consumer groups (fetch from leaders, or nearest follower), group coordinator broker
 tracks membership + committed offsets (__consumer_offsets topic)

 Optional: tiered storage (old segments → S3), schema registry, MirrorMaker (cross-DC)
```

### Components
- **Brokers**: store partition logs on disk; leaders serve produce/fetch.
- **Controller**: manages metadata (topics, partitions, leaders, ISR) via a Raft quorum (KRaft). Elects new leaders when brokers fail.
- **Group coordinator**: a broker that manages a consumer group's membership, rebalances, and offset commits.
- **Clients**: smart; they cache metadata and talk directly to partition leaders.

---

## 6. Deep Dive #1: Storage on a Broker

### 6.1 Segments
Each partition is a directory of **segment files**:
```
orders-0/
  00000000000000000000.log     (messages, 1 GB max)
  00000000000000000000.index   (sparse offset → byte position)
  00000000000000000000.timeindex
  00000000000005123311.log     ← active segment (appends go here)
  ...
```
- **Append-only** to the active segment; roll a new segment at 1 GB or after a time.
- **Retention** deletes whole old segments (cheap: delete a file), not individual messages.
- **Sparse index**: offset → file position every ~4 KB; to find offset X, binary-search the index, then scan forward a little.

### 6.2 Why it's fast
- **Sequential writes and reads**: disks (even HDDs) do hundreds of MB/s sequentially.
- **OS page cache**: Kafka doesn't keep its own cache; recently written data is in the page cache, so consumers reading near the tail never touch disk.
- **Zero-copy** (`sendfile`): data goes from page cache to the network socket without being copied into user space.
- **Batching + compression** end to end: producers compress batches; brokers store them compressed; consumers decompress. Fewer syscalls, fewer bytes.
- **No per-message state** on the broker: consumers track offsets.

### 6.3 Log compaction
For `cleanup.policy=compact`, a background cleaner keeps only the **latest message per key** (and removes keys with a null "tombstone" after a while). The topic becomes a durable changelog/table snapshot: e.g. `user_settings` keyed by user_id. Used for Kafka Streams state, `__consumer_offsets`, CDC.

### 6.4 Tiered storage
Old segments are uploaded to object storage and deleted locally; brokers fetch them on demand for old-offset reads. Enables long retention cheaply and makes brokers lighter to rebalance.

---

## 7. Deep Dive #2: Replication and Durability

### 7.1 Leader-follower with ISR
- Producer writes to the partition **leader**.
- Followers continuously **fetch** from the leader (pull-based replication, same protocol as consumers).
- **ISR** = replicas within `replica.lag.time.max.ms` (e.g. 30 s) of the leader.
- **High watermark (HW)** = highest offset replicated to all ISR members. **Consumers only see messages up to the HW**, so they never read something that could disappear after a failover.

### 7.2 `acks` setting
| acks | Producer waits for | Risk |
|---|---|---|
| `0` | nothing | Lost on any failure; fastest |
| `1` | leader wrote it | Lost if leader dies before followers copy it |
| `all` | all ISR members have it | Safe as long as ≥ 1 ISR replica survives |

Combine `acks=all` with `min.insync.replicas=2` (RF=3): a write succeeds only if at least 2 replicas have it; if the ISR shrinks to 1, writes are **rejected** (choosing consistency over availability). That's the standard durable config.

### 7.3 Leader failover
- Controller detects the broker is gone (session/heartbeat), picks a new leader **from the ISR** (so it has all committed messages), bumps the **leader epoch**, and publishes metadata.
- Clients refresh metadata and switch to the new leader. Failover takes seconds.
- **Unclean leader election** (choosing an out-of-sync replica) restores availability but **loses data**; disabled by default.
- Followers that were ahead of the HW truncate to the new leader's log using the leader epoch, so all replicas converge.

### 7.4 Placement
Spread replicas across racks/AZs (rack-aware assignment). Cross-region: replicate with **MirrorMaker 2 / Cluster Linking** asynchronously (separate cluster per region).

---

## 8. Deep Dive #3: Producers and Partitioning

- **Partitioner**: `partition = murmur2(key) % num_partitions`. Same key → same partition → ordered.
- No key → **sticky partitioning** (fill a batch for one partition, then switch) for better batching.
- **Choosing the key** is the main design decision: `order_id` (order events in order), `user_id` (all of a user's events in order), `device_id`. Bad key choice → hot partitions (one celebrity user) or lost ordering.
- **Batching**: `linger.ms` (wait a few ms to fill batches) and `batch.size` trade latency for throughput.
- **Idempotent producer** (`enable.idempotence=true`): each producer has an ID and a sequence number per partition; the broker drops duplicates from producer retries. This makes retries safe **and preserves order** even with several in-flight requests.
- **Changing partition count** changes `key → partition` mapping, breaking ordering for existing keys. So **over-provision partitions** up front (e.g. tens to hundreds per topic) rather than adding later.

---

## 9. Deep Dive #4: Consumers, Groups, and Rebalancing

### 9.1 Assignment
- Each partition is consumed by **exactly one** consumer in a group, so **max parallelism = number of partitions**. More consumers than partitions → idle consumers.
- Different groups are fully independent (billing and analytics both read everything).

### 9.2 Offsets
- Consumer commits `(group, topic, partition) → next offset to read` to the `__consumer_offsets` compacted topic.
- On restart or reassignment, the new owner resumes from the committed offset.
- **Lag** = log end offset − committed offset: the #1 operational metric.

### 9.3 Rebalancing
When a consumer joins, leaves, or dies (missed heartbeats / exceeded `max.poll.interval.ms`), the coordinator reassigns partitions.
- Old protocol: **stop-the-world** (everyone revokes everything). Painful for large groups.
- **Cooperative/incremental rebalancing**: only partitions that move are revoked. **Static membership**: a restarting consumer keeps its assignment for a grace period (no rebalance on rolling deploys).

### 9.4 Push vs pull
Kafka consumers **pull**: they fetch at their own pace, batch naturally, and a slow consumer doesn't affect the broker or other consumers (it just lags). Push systems must handle flow control per consumer. Long-polling fetch (`fetch.max.wait.ms`) keeps latency low without busy polling.

---

## 10. Deep Dive #5: Delivery Semantics

The guarantee is decided by **when you commit the offset relative to processing**:

| Semantics | Consumer pattern | Failure outcome |
|---|---|---|
| **At-most-once** | commit, then process | crash after commit → message skipped (lost) |
| **At-least-once** | process, then commit | crash before commit → message reprocessed (duplicate) |
| **Exactly-once (effectively)** | process + commit atomically | neither lost nor duplicated |

### Exactly-once in practice
1. **Within Kafka** (read from topic A → process → write to topic B): **transactions**. The producer writes output messages *and* the consumer offsets in one atomic transaction; consumers of B use `isolation.level=read_committed` to skip aborted data. Kafka Streams uses this (`processing.guarantee=exactly_once_v2`).
2. **To an external system** (DB, API): Kafka can't make your DB transactional with it. Options:
   - **Idempotent sink**: upsert by a unique key (`message_id` or `(partition, offset)`) so duplicates are no-ops. The most common answer.
   - **Store the offset in the same DB transaction as the result** and, on restart, seek to the offset stored in the DB.

So the honest summary (same as the notification guide): **at-least-once delivery + idempotent processing = effectively exactly-once**.

---

## 11. Extras Commonly Asked

- **Retries and DLQ**: Kafka has no per-message retry. Pattern: on failure, publish to `topic.retry-1m`, `topic.retry-10m`, then `topic.dlq` (as in the notification guide), and commit the original offset so the partition isn't blocked.
- **Delayed messages**: retry topics with a consumer that waits until `timestamp + delay`; or a separate scheduler service.
- **Ordering + parallelism inside one consumer**: process different keys in parallel but same-key messages sequentially (key-based worker pools), committing only offsets below the lowest unfinished message.
- **Schemas**: a schema registry (Avro/Protobuf) with compatibility rules prevents producers from breaking consumers.
- **Multi-tenancy**: quotas per client (bytes/s) to stop noisy neighbors.

---

## 12. End-to-End Flow: one message

1. Order service calls `send("orders", key="order_77", value=...)`. Partitioner → partition 4. Message waits ~5 ms in a batch with others for P4, compressed.
2. Producer sends the batch to P4's leader (broker 2) with `acks=all`, producer ID + sequence number.
3. Broker 2 appends the batch to the active segment (page cache), returns nothing yet.
4. Followers on brokers 5 and 7 fetch from broker 2, append, and report their offsets. HW advances; broker 2 acks the producer with offset 918,233.
5. Billing consumer (owns P4 in group "billing") long-polls, receives the batch (zero-copy from page cache), processes it, upserts into its DB keyed by order event ID, then commits offset 918,234.
6. Analytics group reads the same message independently, hours later after a backfill, by seeking to an older offset.
7. After 7 days, the segment containing it is deleted (or moved to S3).

---

## 13. Scaling and Failure Modes

| Failure / pressure | Mitigation |
|---|---|
| Broker crash | Controller elects new leaders from ISR; clients refresh metadata |
| Follower slow | Drops out of ISR; with `min.insync.replicas` writes continue if enough remain |
| All but one replica down | `acks=all` + `min.insync.replicas=2` rejects writes (no silent data loss) |
| Consumer crash | Rebalance; new owner resumes from committed offset (duplicates possible) |
| Slow consumer / lag | Add consumers (up to partition count), add partitions (careful with keys), optimize processing |
| Hot partition (skewed key) | Better key, salting (`key#n`) if strict ordering isn't needed, split heavy tenants to their own topic |
| Poison message | Catch, send to DLQ, commit, continue |
| Disk full | Retention by size, tiered storage, alerts on disk usage |
| Rebalance storms | Cooperative rebalancing, static membership, tuned timeouts |
| Region failure | Mirrored cluster in another region; consumers fail over with offset translation |

Scaling: more partitions → more parallelism (but each partition costs file handles, memory, and slows failover; thousands per broker is fine with KRaft). More brokers → more disk and network; **reassign partitions** to rebalance (data copy, throttled).

---

## 14. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Data structure | Append-only partitioned log | Queue with per-message ack/delete | Replay, many independent consumers, sequential I/O |
| Ordering | Per partition, by key | Global ordering | Global order kills parallelism |
| Consumption | Pull with offsets | Broker push | Consumer-controlled pace, natural batching |
| Replication | Leader + ISR, `acks=all`, `min.insync=2` | Quorum writes to all / async only | Durability with tolerable latency |
| Failover | Elect from ISR only | Unclean election | No loss of committed data |
| Caching | OS page cache + zero-copy | Application cache | Less GC, less copying |
| Metadata | KRaft (Raft quorum) | ZooKeeper | One system to run, faster failover, more partitions |
| Exactly-once | Transactions inside Kafka, idempotent sinks outside | Distributed 2PC | Practical, performant |
| Retention | Time/size + tiered storage | Delete on consume | Replay and backfills |

---

## 15. Interview Walkthrough (45 min)
1. **(5)** Requirements: pub/sub vs queue, ordering, retention/replay, delivery guarantees, throughput.
2. **(5)** Estimates: 1 GB/s in, 3× replication, consumer fan-out, PB storage → sequential disk + network bound.
3. **(5)** Concepts and API: topics, partitions, offsets, consumer groups; produce/poll/commit.
4. **(10)** Architecture: brokers with partition replicas, controller (KRaft), group coordinator; storage as segments with sparse index.
5. **(15)** Deep dives: why it's fast (sequential I/O, page cache, zero-copy, batching); replication (ISR, HW, acks, min ISR, failover); consumer groups and rebalancing; delivery semantics and exactly-once.
6. **(5)** Failure modes: hot partitions, poison messages, lag, broker loss.

---

## 16. Practice Questions (with short answers)
1. **How does Kafka guarantee ordering?** Only within a partition. Messages with the same key go to the same partition, so they're ordered per key.
2. **Why can't you have more active consumers than partitions in a group?** Each partition is assigned to one consumer per group; extra consumers sit idle.
3. **What does `acks=all` with `min.insync.replicas=2` guarantee?** An acknowledged write is on at least 2 replicas; if fewer are in sync, writes fail instead of risking loss.
4. **What is the high watermark?** The offset up to which all ISR replicas have the data; consumers can't read beyond it, so they never see data that a failover could remove.
5. **Why is Kafka so fast?** Sequential appends, OS page cache, zero-copy sendfile, batching and compression, no per-message broker state.
6. **At-least-once vs at-most-once?** Process then commit → duplicates possible; commit then process → losses possible.
7. **How do you get exactly-once into a database?** At-least-once consumption plus idempotent upserts keyed by a message ID, or store offsets in the same DB transaction.
8. **What happens when you add partitions to a topic?** Key → partition mapping changes, so ordering per key breaks across the change; plan partition counts up front.
9. **How do you handle a message that always fails?** Send it to a retry topic/DLQ, commit the offset, alert; don't block the partition.
10. **Kafka vs SQS/RabbitMQ?** Kafka: retained log, replay, many groups, per-partition order, very high throughput. SQS/RabbitMQ: per-message ack/visibility, easy task queues, per-message retry/priority/delay.
11. **What is log compaction for?** Keeping the latest value per key indefinitely: changelogs, state restore, CDC topics.

---

## 17. References
- Kreps, Narkhede, Rao, "Kafka: a Distributed Messaging System for Log Processing" (2011).
- Jay Kreps, "The Log: What every software engineer should know about real-time data's unifying abstraction" (2013).
- Apache Kafka documentation: design section (persistence, efficiency, replication, delivery semantics).
- KIP-98 (idempotence and transactions), KIP-500 (KRaft), KIP-405 (tiered storage), KIP-429 (cooperative rebalancing).
- Confluent blog: "Exactly-once Semantics Are Possible: Here's How Kafka Does It".
- *System Design Interview Vol. 2*, ch. 4 "Distributed Message Queue".
