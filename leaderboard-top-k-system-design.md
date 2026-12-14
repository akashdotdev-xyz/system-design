# Leaderboard / Top-K System Design (End-to-End)

> Goal: design two related systems. (1) A **game leaderboard**: millions of players' scores update in real time; show the top 10, and "what's my rank?" for any player. (2) **Top-K heavy hitters**: "top 100 most-played songs / trending hashtags / most-viewed videos in the last hour / day", computed over a huge event stream. Think a mobile game's global ranking, Spotify charts, Twitter trends, YouTube trending.

---

## 0. Why this problem matters

Both look like `ORDER BY score DESC LIMIT 10`, which works on 10 K rows and dies on 100 M with constant updates:
- **Ranking a single player** ("you are #4,812,331") needs an order-statistics structure, not a sort.
- **Counting billions of events per day** exactly per item is expensive; you need **stream aggregation**, sometimes **approximate** counting.
- **Time windows** (last hour, today, this week) add sliding/tumbling window logic.

It teaches **Redis sorted sets (skip lists)**, **sharding a ranking** (and why that's hard), **stream processing with windows**, and **probabilistic sketches** (Count-Min Sketch, Space-Saving).

The single most important insight:

> **Pick the data structure for the query, and pre-aggregate on the way in.** For a leaderboard, a **sorted set** (skip list + hash: O(log N) update, O(log N) rank, O(log N + K) top-K) answers every query directly, and 100 M members fit in a few GB of Redis memory. For top-K over a firehose, never count raw events in a database: **aggregate in a stream processor per time window** (exactly with partitioned counters, or approximately with Count-Min Sketch + heap), **merge per-partition top-K lists**, and serve precomputed results from a cache.

---

## Part A: Real-Time Game Leaderboard

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | Update a player's score when they win a match (increment, or set to best score). |
| F2 | Show the **top 10** (or top N) players globally. |
| F3 | Show a player's **rank** and the players **around them** (±4). |
| F4 | Leaderboards per **season/month** (reset), optionally per region and among friends. |

### 1.2 Non-functional
| Property | Target |
|---|---|
| **Freshness** | Score changes reflected within ~1 s |
| **Latency** | p99 < 50 ms for top-10 and rank queries |
| **Scale** | 25 M DAU, 100 M total players; peak ~2,500 score updates/s, ~10 K reads/s |
| **Durability** | Scores must not be lost (source of truth in a DB); leaderboard can be rebuilt |
| **Ties** | Deterministic tie-breaking (earlier achiever ranks higher) |

## 2. Estimation
| Metric | Value |
|---|---|
| Score updates | 25 M DAU × 10 matches/day / 86,400 ≈ **~2,900/s** avg, ~**15 K/s** peak |
| Leaderboard reads | Top-10 shown on many screens → **~10–50 K/s** (cacheable) |
| Sorted set memory | 100 M members × (~40 B id + 8 B score + skip-list overhead ~50 B) ≈ **~10 GB** |

10 GB and 15 K writes/s: **one Redis primary handles this** (Redis does ~100 K+ ops/s). Add replicas for reads.

## 3. Why not SQL?
```sql
SELECT COUNT(*) + 1 FROM scores WHERE score > (SELECT score FROM scores WHERE user_id = ?);
```
- Rank = count of rows with a higher score: an index range scan over potentially millions of rows **per query**.
- `ORDER BY score DESC LIMIT 10` is fine with an index, but rank and "around me" are not.
- Hot index pages under 15 K updates/s.

SQL remains the **source of truth** for scores/match history; the leaderboard is a derived, rebuildable view.

## 4. API
```
POST /v1/leaderboards/{board}/scores   { "user_id": "u1", "delta": 25 }    (internal, from game server)
GET  /v1/leaderboards/{board}/top?limit=10
GET  /v1/leaderboards/{board}/users/{user_id}          → { rank, score }
GET  /v1/leaderboards/{board}/users/{user_id}/around?n=4
```
Score updates come from the **game server** after it validates the match, never directly from clients (anti-cheat).

## 5. Redis Sorted Sets
A sorted set is a **skip list** (ordered by score) plus a **hash** (member → score).
| Operation | Command | Complexity |
|---|---|---|
| Add points | `ZINCRBY lb:2026-12 25 u1` | O(log N) |
| Top 10 | `ZREVRANGE lb:2026-12 0 9 WITHSCORES` | O(log N + 10) |
| My rank | `ZREVRANK lb:2026-12 u1` | O(log N) |
| Around me | `ZREVRANGE lb:2026-12 rank-4 rank+4` | O(log N + 9) |
| Best score only | `ZADD lb GT u1 980` | O(log N) |

Skip list ranks are O(log N) because each forward pointer stores a **span** (how many nodes it skips), so rank is the sum of spans along the search path.

**Tie-breaking**: encode time into the score so equal points sort by who got there first: `score = points × 10^10 + (MAX_TS − timestamp)`. (A double has 53 bits of integer precision, so keep the combined value below 2^53, or use a second key.)

**Seasons**: one key per period (`lb:2026-12`); new month → new key; old keys archived to the DB and expired.

## 6. Architecture
```
 Game client ──► Game server (validates match) ──► Score service
                                                    │ 1. INSERT match result, UPDATE user total (SQL, source of truth)
                                                    │ 2. ZINCRBY lb:{season} (Redis primary)
                                                    │    (or via Kafka for decoupling + replay)
                                                    ▼
 Client ──► Leaderboard API ──► Redis replicas (rank/around) 
                         └──► cache "top 10" (TTL 1 s, or pushed) ──► CDN/edge for global top
 User profiles (names, avatars) hydrated from the user cache for the returned IDs
```
- Redis persistence (AOF) + replica; if Redis is lost, **rebuild** from the SQL totals (`ZADD` in batches, minutes for 100 M).
- Write path via Kafka is nice: replayable, and multiple leaderboards (global, regional, friends) can be updated by consumers.

## 7. Scaling beyond one Redis
If you have 1 B players or 500 K updates/s:
- **Shard by user (hash)**: writes spread evenly. Top-10 = ask each shard for its top 10 and merge (scatter-gather, cheap). But **rank of a user** = sum over shards of "how many have a higher score" (`ZCOUNT lb (score +inf` on every shard) → N calls per rank query. Acceptable for a moderate shard count.
- **Shard by score range** (0–1000, 1001–5000, ...): rank = (users in higher shards, cached counts) + rank within own shard. Fast rank, but **hot shards** (most players have low scores) and players **move between shards** as scores change.
- **Approximate rank for the long tail**: nobody cares whether they're #4,812,331 or #4,812,400. Keep exact sorted sets for the top ~100 K and a **histogram of score buckets** for everyone else: `rank ≈ Σ counts of buckets above + position estimate within the bucket`. Cheap and scalable; show "top 12%".
- **Friends leaderboard**: fetch friend IDs (~hundreds), `ZMSCORE` for their scores, sort in app. No separate structure needed.

---

## Part B: Top-K Heavy Hitters over a Stream

## 8. Requirements
| # | Requirement |
|---|---|
| F1 | Top K (e.g. 100) most frequent items (songs played, hashtags, video views) for windows: last 1 min / 1 h / 1 day. |
| F2 | Queryable with low latency; results refreshed every ~minute. |
| F3 | Scale: **billions of events/day**, peak ~**1 M events/s**, item space of hundreds of millions (long tail). |
| F4 | Accuracy: exact for daily charts (they may affect royalties); approximate OK for "trending now". |

## 9. Estimation
| Metric | Value |
|---|---|
| Events | 10 B/day → ~**115 K/s** avg, ~**1 M/s** peak |
| Distinct items/day | ~**100 M** |
| Exact counters per window | 100 M × (8 B id + 8 B count) ≈ 1.6 GB per window per partition set: feasible but heavy for many sliding windows |

## 10. Naive approaches and why they fail
- `UPDATE counts SET c = c + 1 WHERE item = ?` per event → 1 M writes/s to a DB, hot rows for viral items.
- One machine with a hash map + heap → can't ingest 1 M events/s and is a single point of failure.

## 11. Architecture
```
 Clients/services ──► Kafka: play-events (partitioned by item_id)
                           │
                           ▼
            Stream processor (Flink / Kafka Streams), parallel tasks
            each task: owns a subset of items (by partition)
              - tumbling 1-min windows: count per item (exact, in memory/RocksDB state)
              - emit local top-K per window (or all counts above a threshold)
                           │
                           ▼
            Merge stage: combine per-partition top-K lists → global top-K per minute
                           │
              ┌────────────┴───────────────┐
              ▼                            ▼
   Serving store (Redis / KV)       Batch path (Spark on data lake, daily)
   topk:1m:{ts}, topk:1h, topk:1d   exact daily counts for charts/royalties
   rolled up from 1-min results     (lambda architecture: batch corrects stream)
              ▲
 Client ──► Top-K API (cache, CDN)
```

### 11.1 Why partition by item
If all events for an item go to the same task, that task's count for the item is **exact and complete**, so each task's local top-K contains the true top-K candidates for its items, and **merging local top-Ks gives the exact global top-K** (each item lives in exactly one partition).

If you partitioned randomly instead, an item's count would be split across tasks, and merging local top-Ks could miss an item that's #101 everywhere but #1 globally. (Fixable with a two-phase approach: pre-aggregate locally, then shuffle partial counts by item.)

### 11.2 Hot items
A viral song sends 30% of events to one partition. Fix: **two-stage aggregation**: stage 1 pre-aggregates randomly (combiner: per-task counts every second), stage 2 is keyed by item and receives only small partial sums. Same idea as MapReduce combiners.

### 11.3 Windows
- **Tumbling** 1-min windows → store per-minute counts (or per-minute top-K with extra candidates).
- **Last hour** = sum of last 60 minute buckets. Rolling it: `hour_count += new_minute − minute_that_fell_out`. To get an exact hourly top-K you need counts for the candidates across all minutes, not only each minute's top-K: keep per-minute top **K' ≫ K** (e.g. 1,000 for K = 100) or keep full per-item counts in the stateful operator for the hour window.
- **Daily**: batch job over the data lake is exact and cheap; stream gives the early estimate.
- **Late events**: watermarks allow, e.g., 1 min of lateness; later events go to a correction path (batch).

## 12. Approximate counting: Count-Min Sketch + heap

When the item space or number of windows is too large for exact counts:
### 12.1 Count-Min Sketch
A 2D array of counters `d rows × w columns` with `d` independent hash functions.
```
add(x):    for i in 1..d: C[i][h_i(x)] += 1
estimate(x): min over i of C[i][h_i(x)]
```
- Never underestimates; overestimates by at most `ε × total` with probability `1 − δ`, where `w = e/ε`, `d = ln(1/δ)`. E.g. ε = 0.001, δ = 0.01 → w ≈ 2,718, d ≈ 5 → ~14 K counters (~100 KB) **no matter how many distinct items**.
- Sketches are **mergeable** (element-wise add), perfect for combining partitions and time buckets.
- Keep a **min-heap of size K**: after each add, if `estimate(x)` > heap minimum, insert/update `x`. The heap gives the top-K candidates.

### 12.2 Space-Saving / Misra-Gries
Keep exactly `m` counters; when a new item arrives and all counters are taken, replace the smallest one and inherit its count (+1). Guarantees that any item with frequency > N/m is tracked. Very accurate for heavy hitters; used in many stream systems.

### 12.3 When to use what
| Need | Approach |
|---|---|
| Exact daily charts, royalties | Batch exact counting (Spark), stream for preview |
| "Trending now" with millions of windows (per region × category) | Count-Min Sketch + heap, or Space-Saving |
| Moderate item space | Exact counts in stream state, partitioned by item |

## 13. Serving
- Results are small (100 items per window per dimension) → store in Redis/KV: `topk:{window}:{region}:{ts} → [(item, count)]`.
- API reads the latest completed window; CDN-cache for 30–60 s.
- Hydrate item metadata (song title, artwork) from a cache.

---

## 14. End-to-End Flows

### 14.1 Player wins a match
1. Game server validates the match → Score service: `INSERT match`, `UPDATE totals` (SQL) → `ZINCRBY lb:2026-12 25 u1` (or via Kafka).
2. Player opens the leaderboard: `ZREVRANK` → #48,211 and `ZREVRANGE 48206 48215` → neighbors; top-10 from a 1-s cache.

### 14.2 A song goes viral
1. Play events → Kafka partitioned by song → stage-1 random pre-aggregation → stage-2 keyed counts per minute.
2. Each minute: local top-1,000 per task → merger → global top-100 for the minute; hour/day rollups updated.
3. Redis `topk:1h:US` refreshed; Trending API shows it within ~1–2 minutes.
4. Next morning: batch job computes exact daily counts; the official chart uses those.

---

## 15. Scaling and Failure Modes

| Failure / pressure | Mitigation |
|---|---|
| Redis leaderboard lost | Rebuild from SQL source of truth; AOF + replica for fast recovery |
| Write spikes (tournament end) | Kafka buffer; batch `ZINCRBY` via pipelining |
| Cheating (fake scores) | Only game servers write; server-side validation; anomaly detection |
| Too many players for one sorted set | Shard by user + scatter-gather top-K; approximate rank via histograms |
| Hot item in stream | Two-stage aggregation |
| Stream processor failure | Checkpointed state (Flink), replay from Kafka offsets → exactly-once state |
| Late/out-of-order events | Watermarks + allowed lateness; batch correction |
| Sketch overestimation | Choose ε, δ appropriately; verify top candidates with exact counts if needed |

---

## 16. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Leaderboard structure | Redis sorted set | SQL ORDER BY / COUNT | O(log N) rank and top-K |
| Source of truth | SQL; sorted set derived | Redis only | Rebuildable, durable |
| Tie-break | Encode timestamp in score | Arbitrary | Deterministic, fair |
| Massive leaderboards | Exact top + approximate rank histograms | Exact rank for all | Nobody needs exact rank #4,812,331 |
| Stream counting | Partition by item + windowed aggregation | DB increments | 1 M events/s, hot rows |
| Hot items | Two-stage (combiner) aggregation | Single keyed stage | Avoid one overloaded task |
| Huge item/window space | Count-Min Sketch + heap / Space-Saving | Exact maps | Fixed memory, mergeable |
| Accuracy for money | Batch exact (lambda) | Stream only | Late data, exactness for royalties |

---

## 17. Interview Walkthrough (45 min)
1. **(5)** Clarify which problem: leaderboard (rank of a user) or heavy hitters (top-K over a stream)? Windows? Exact or approximate?
2. **(5)** Estimates: leaderboard fits in one Redis; stream at 1 M events/s needs partitioned aggregation.
3. **(10)** Leaderboard: why SQL fails at rank, sorted sets, commands and complexity, ties, seasons, source of truth.
4. **(10)** Top-K: Kafka → keyed windowed aggregation → merge local top-Ks → serving store; hot keys; window rollups.
5. **(10)** Approximation: Count-Min Sketch + heap, Space-Saving; lambda batch for exactness.
6. **(5)** Scaling beyond one node; failures.

---

## 18. Practice Questions (with short answers)
1. **How do you get a player's rank in O(log N)?** Sorted set / skip list with spans (or an order-statistic tree): `ZREVRANK`.
2. **How do you break ties fairly?** Encode a timestamp component into the score so the earlier achiever ranks higher.
3. **The leaderboard outgrows one Redis. Now what?** Shard by user; top-K by scatter-gather and merge; rank via counting higher scores on each shard, or approximate rank with score histograms.
4. **Why partition the event stream by item for top-K?** Each item's count is complete in one task, so merging local top-Ks yields the exact global top-K.
5. **How do you handle a viral item overloading one partition?** Two-stage aggregation: pre-aggregate randomly, then combine partial sums by key.
6. **What is a Count-Min Sketch?** A fixed-size 2D counter array with d hash functions; estimate = min of d counters; never underestimates, bounded overestimate, mergeable.
7. **How do you compute "top songs in the last hour" every minute?** Per-minute aggregates, sum of the last 60 buckets (keeping enough candidates or full counts), updated incrementally.
8. **Why keep a batch path?** Late data, exactness for business-critical charts, and correcting stream approximations.
9. **Should clients send their own scores?** No. Game servers validate matches and write scores; clients only read.
10. **How do you build a friends leaderboard?** Fetch friend IDs, fetch their scores in one multi-get (`ZMSCORE`), sort in the app.

---

## 19. References
- Redis documentation: sorted sets, `ZADD GT/LT`, skip-list implementation notes.
- Pugh, "Skip Lists: A Probabilistic Alternative to Balanced Trees" (1990).
- Cormode & Muthukrishnan, "An Improved Data Stream Summary: The Count-Min Sketch" (2005).
- Metwally, Agrawal, El Abbadi, "Efficient Computation of Frequent and Top-k Elements in Data Streams" (Space-Saving, 2005).
- Apache Flink docs: windows, watermarks, state and checkpoints.
- *System Design Interview Vol. 2*, ch. 10 "Real-time Gaming Leaderboard".
- Twitter Engineering: trends detection and the "Summingbird" lambda framework.
