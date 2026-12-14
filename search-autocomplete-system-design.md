# Search Autocomplete (Typeahead) System Design (End-to-End)

> Goal: design the "search as you type" box behind Google, Amazon, YouTube, or LinkedIn. As the user types each character, return the **top 5–10 most relevant completions** for the prefix in well under 100 ms, based on what millions of other people searched.

---

## 0. Why this problem matters

Earlier guides were mostly about writes and fan-out. Autocomplete is the opposite: an **extremely read-heavy, latency-critical** service whose data is **computed offline** and served from memory. It teaches:
- **Choosing a data structure for the access pattern** (trie with precomputed top-K, not "search then sort").
- **Separating the data collection path from the serving path** (offline aggregation → immutable snapshot → in-memory serving).
- **Caching at every layer**, down to the browser, because every keystroke is a request.
- **Freshness vs cost**: trending queries need minutes, the long tail can wait a day.

The single most important insight:

> **Do the work offline, not per keystroke.** Aggregate query logs in batch (plus a small streaming layer for trends), build a **trie where every node already stores its top-K completions**, ship it as an immutable snapshot to stateless in-memory servers, and cache the results aggressively (browser → CDN → server). A request then becomes "walk `len(prefix)` nodes and return a precomputed list": O(prefix length), no sorting, no database.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | As the user types, return the top **K = 5–10** completions for the current prefix. |
| F2 | Rank by **popularity** (search frequency), with recency weighting so trends surface. |
| F3 | Support updates: new popular queries show up within **minutes (trending)** to **a day (long tail)**. |
| F4 | **Filter** offensive, illegal, or policy-violating suggestions; support manual blocklists. |
| F5 | Optional: personalization (user's own recent searches), multi-language, typo tolerance. |

### 1.2 Out of scope (mention)
The search results page itself, full-text search ranking, spell-correction models, ads in suggestions, voice input.

### 1.3 Non-functional
| Property | Target | Why |
|---|---|---|
| **Latency** | p99 < **100 ms** end-to-end, server time < 10–20 ms | Suggestions must appear before the next keystroke (~150 ms between keys). |
| **Availability** | Very high; degrade to stale or empty suggestions, never block search | Autocomplete is an enhancement; search must work without it. |
| **Consistency** | Eventual; different users seeing slightly different lists is fine | |
| **Scale** | Tens of thousands to ~1 M QPS at peak | One search = several keystrokes = several requests. |
| **Relevance** | Results ordered by popularity; nothing offensive | Bad suggestions become news stories. |

---

## 2. Back-of-the-envelope estimation
Assumptions: **10 B searches/day** (Google-ish), average query ~20 characters, but debouncing means ~**6 autocomplete requests per search**.

| Metric | Value |
|---|---|
| Autocomplete requests/day | 10 B × 6 = **60 B** |
| Avg QPS | 60 B / 86,400 ≈ **700 K/s** |
| Peak QPS | ~2× → **~1.4 M/s** |
| Distinct queries worth suggesting | Long tail is huge; keep queries seen ≥ N times in 30 days → **~100 M–1 B** |
| Trie size (100 M queries × ~20 chars, prefix sharing, top-10 IDs per node) | **tens of GB** → shard or prune |
| Query log ingest | 10 B × ~100 B ≈ **1 TB/day** raw |

What the numbers tell you:
- **~1 M QPS of tiny reads** → everything must be in memory, and **caching** absorbs most of the traffic. Short prefixes ("a", "th", "how") are a tiny set of keys with a huge share of requests; they're perfect for CDN/browser caching.
- **The serving data is small enough to fit in memory**, maybe after sharding. No DB on the read path.
- **The log is big but processed offline**: a MapReduce/Spark job is a natural fit.

For a smaller company (say, an e-commerce site with 10 M queries/day), the whole thing fits on one machine and you can use Elasticsearch's completion suggester. Say this in an interview; it shows judgment.

---

## 3. API Design

```
GET /v1/suggest?q=how%20to%20m&limit=8&lang=en&region=US
→ 200 OK
Cache-Control: public, max-age=300
{
  "prefix": "how to m",
  "suggestions": [
    {"text": "how to make pancakes", "score": 98213},
    {"text": "how to meditate",      "score": 75110},
    ...
  ]
}
```

Notes:
- **GET with the prefix in the URL** so CDNs and browsers can cache it. Normalize (lowercase, trim, collapse spaces) on the client *and* server so cache keys match.
- **Client-side behavior matters as much as the server**:
  - **Debounce** (~50–150 ms) so fast typists don't send a request per keystroke.
  - **Cancel** in-flight requests when a new character is typed (and ignore out-of-order responses: tag each with the prefix).
  - **Local cache** of recent prefix → results; also filter locally: if you have results for "how to m" and the user types "a", filter the cached list for "how to ma" while waiting for the server.
- Personalization (user history) is a separate call or merged at the edge, so the main response stays cacheable and user-independent.

Logging: the search itself (when the user presses enter or clicks a suggestion) is logged by the search service. You don't need to log every keystroke for ranking, but logging *which suggestion was clicked at which position* is useful for quality metrics.

---

## 4. Data Model

### 4.1 Raw query logs (append-only)
```
query_log: timestamp, query_text, user_id (hashed), region, lang, source (typed / suggestion_click)
```
Stored in a data lake (S3/HDFS) partitioned by hour. Also streamed through Kafka for the trending path.

### 4.2 Aggregated frequency table (offline output)
```
query_freq: query_text, region, lang, count_7d, count_30d, weighted_score, last_seen
```
`weighted_score` uses **time decay**: e.g. `Σ count_day × 0.9^(age_in_days)`, so yesterday's queries count more than last month's.

### 4.3 Serving structure: trie with top-K per node
```
root
 └─ h
     └─ o
         └─ w  top-K: ["how to tie a tie", "how old is ...", "how to screenshot", ...]
             └─ ' '
                 └─ t ─ o  top-K: ["how to tie a tie", "how to screenshot", ...]
```
Each node stores:
- `children`: map char → child
- `topK`: list of (query_id or string, score), **precomputed**, sorted

Without precomputed top-K, a lookup would need to traverse the whole subtree under "h" (millions of nodes) and sort. With it, a lookup is O(len(prefix)) + O(K).

### 4.4 Alternative: prefix hash table
Instead of a pointer-based trie, store `prefix → topK list` in a flat key-value map for every prefix up to length ~20:
```
"h"     → [...]
"ho"    → [...]
"how"   → [...]
"how "  → [...]
```
- **Pros**: trivial O(1) lookup; trivially shardable; can live in Redis, RocksDB, or even static files on a CDN.
- **Cons**: more memory (no prefix sharing), but each value is only K IDs, so it's fine. Most production systems end up close to this.

Both are valid; the trie is easier to explain, the flat map is easier to operate. Mention both.

---

## 5. High-Level Architecture

```
                      ┌─────────────────────────── SERVING PATH ───────────────────────────┐
 Browser/app ──► (local cache, debounce) ──► CDN / edge cache ──► LB ──► Suggest servers
   │                                          (short prefixes,         (in-memory trie/map
   │                                           TTL minutes)             snapshot, sharded
   │                                                                    by prefix; replicas)
   │                                                                          ▲
   │ search submitted / suggestion clicked                                    │ load new snapshot
   ▼                                                                          │ (blue/green)
 Search service ──► Kafka: query-log ──┬──► Data lake (S3, hourly partitions) │
                                       │          │                           │
                                       │          ▼                           │
                                       │   Batch aggregation (Spark, daily)   │
                                       │   normalize → filter → count →       │
                                       │   decay → build trie/top-K → snapshot ──► Blob store
                                       │                                      │   (versioned)
                                       └──► Streaming aggregation (Flink)     │
                                            sliding-window counts of          │
                                            trending queries ──► Trending store (Redis)
                                                                     │
                                       Suggest servers merge base top-K + trending at query time
```

### Components
- **Client**: debounce, cancel, local cache. Cuts request volume by a big factor for free.
- **CDN/edge cache**: caches `GET /suggest?q=...` for popular prefixes. Short prefixes have a tiny key space and huge hit rate.
- **Suggest servers**: stateless apart from a **read-only in-memory snapshot**. Load the snapshot at startup, swap it atomically when a new version appears.
- **Batch aggregation**: the "data collection" side. Runs daily (or hourly), produces a versioned snapshot file.
- **Streaming aggregation**: counts queries over sliding windows (e.g. last 15 min vs baseline) to detect trends and pushes a small "trending" overlay.
- **Filter service / blocklist**: applied during the build and again at serve time (so a newly blocked term disappears immediately without waiting for a rebuild).

---

## 6. Deep Dive #1: Building the Trie Offline

### 6.1 Pipeline
1. **Collect**: hourly partitions of query logs.
2. **Normalize**: lowercase, Unicode NFKC, trim, collapse whitespace, strip trailing punctuation.
3. **Filter**: drop queries with PII (emails, phone numbers), very rare queries (count < threshold, which also helps privacy: a query typed by one person shouldn't be suggested to others), and blocklisted terms.
4. **Count with decay**: `score = Σ_d count_d × decay^age_d`. Keep `count_7d`, `count_30d` for analysis.
5. **Build top-K per prefix**: for every query, for every prefix of it (up to max length L), emit `(prefix, query, score)`. Group by prefix, keep top K. This is a classic MapReduce:
   ```
   map(query, score):     for i in 1..min(len, L): emit(query[:i], (score, query))
   reduce(prefix, list):  emit(prefix, topK(list, K))
   ```
   With 100 M queries × average 20 prefixes = 2 B intermediate records. Spark handles this easily, and a **combiner** (local top-K before shuffle) cuts the shuffle size massively.
6. **Serialize** to a compact format (sorted prefix → topK, e.g. an SSTable or a succinct trie like a FST), version it (`snapshot_v2026_12_14_00`), upload to blob storage.
7. **Validate** before rollout: size within ±X% of the previous one, sample prefixes return sensible results, no blocklisted terms. A bad snapshot can embarrass you globally, so gate it.
8. **Roll out**: servers download the new version in the background, load into a second buffer, then atomically switch the pointer (blue/green in memory). Keep the previous version for instant rollback.

### 6.2 Why not update the trie in place on every search?
- 115 K searches/s, each touching ~20 nodes and each node's top-K list → huge write contention on hot nodes ("h", "ho").
- Top-K maintenance on increment is tricky: when a query's score rises, you must update top-K on every ancestor.
- Snapshots are **immutable** → lock-free reads, trivial replication, easy rollback.

The trade-off is freshness, which the streaming layer fixes for the part that matters (trends).

### 6.3 Memory optimizations
- Store **query IDs** in top-K lists, not full strings; keep one string table.
- Limit max prefix length (e.g. 20–30 chars); beyond that, suggestions add little.
- Compress the trie: **radix/Patricia trie** (merge single-child chains), or a **finite state transducer** (Lucene's FST) which shares suffixes too.
- Don't store top-K at every node: store it only at nodes with depth ≤ 3 or with large subtrees, and compute it on the fly for deep nodes whose subtrees are small. A trade of a bit of CPU for memory.

---

## 7. Deep Dive #2: Serving at ~1 M QPS

### 7.1 Caching layers (most important)
| Layer | What it caches | Hit rate driver |
|---|---|---|
| Browser/app | Recent prefixes this user typed; also filters locally | Backspace + retype, repeated searches |
| CDN/edge | `q=...&region=..&lang=..` responses, TTL 5–60 min | Short prefixes: "a" to "zz" is only ~700 keys for English |
| Server L1 | Hot prefixes → serialized response bytes | Skips even the trie walk |

With good caching, only a fraction of the 1 M QPS reaches the suggest servers. Short TTLs are fine because the data changes slowly.

### 7.2 Sharding the serving data
If the snapshot fits in one machine's RAM (tens of GB), **don't shard: replicate**. Every server holds the full snapshot, the LB spreads load, and adding capacity = adding replicas. Simplest and most robust.

If it doesn't fit (many languages/regions, huge tail):
- **Shard by region/language first**: natural boundary, and each request has exactly one.
- **Then by prefix range**: e.g. `a–f`, `g–m`, ... But letter distribution is very skewed ("s" and "c" are huge, "x" and "z" are tiny), so **split by data volume**, not alphabet: compute split points during the build so each shard has similar size and traffic.
- A small routing table (`prefix range → shard`) lives in the gateway; it's shipped with the snapshot.

Since the first character decides the shard, every request goes to exactly one shard: no scatter-gather.

### 7.3 Request path in a server
```
normalize(q) → L1 cache? → walk trie to node(prefix) → node.topK
            → drop blocklisted ids (live blocklist) → merge trending overlay
            → (optional) re-rank by region/lang → return K
```
All in-memory, typically < 1 ms of CPU.

---

## 8. Deep Dive #3: Freshness and Trending Queries

A daily batch can't surface "earthquake in tokyo" until tomorrow. Add a **speed layer** (lambda architecture):

1. Flink consumes `query-log` from Kafka.
2. Counts queries in **sliding windows** (e.g. 5 min, 1 h) per region.
3. Compares to a baseline (e.g. same hour last week, or the batch score). A query is **trending** if `recent_rate / baseline_rate` is high and its absolute count passes a minimum.
4. For trending queries, compute their prefixes and push a small overlay to Redis or directly to suggest servers: `prefix → [(trending_query, boosted_score)]`.
5. At serve time, **merge** base top-K with the overlay for that prefix and re-sort. The overlay is small (thousands of queries), so it's cheap.
6. Trending entries expire when the burst fades; tomorrow's batch picks them up as normal popular queries if they stay popular.

Counting the long tail exactly in streaming is expensive. Use **heavy hitters** algorithms: **Count-Min Sketch** + a min-heap of top candidates, or **Space-Saving**. They use fixed memory and are accurate for the frequent items you care about. (More in the Leaderboard / Top-K guide.)

---

## 9. Deep Dive #4: Ranking, Filtering, Personalization

### 9.1 Ranking signals
Start with decayed frequency. Then add, in order of value:
- **Region and language** (separate tries or score boosts).
- **Click-through on suggestions** (a suggestion shown often but rarely clicked is weaker).
- **Freshness/trending boost** (§8).
- **Personal history**: the user's own recent searches, merged on top (see 9.3).
- An ML re-ranker on the top ~50 candidates (only for big players; mention, don't design).

### 9.2 Filtering
- **Offline**: blocklist (hate, violence, adult, defamation), PII regexes, legal takedowns, minimum-count threshold.
- **Online**: a live blocklist checked at serve time so removals take effect in seconds, not at the next build. This is a hard requirement: when a bad suggestion trends on social media, you need a kill switch *now*.
- Sensitive prefixes (names of people, medical terms) may have stricter rules.

### 9.3 Personalization without killing the cache
- Keep the global response **user-independent and cacheable**.
- Store per-user recent searches (last ~100) in a small KV store or on the device.
- Merge on the client or at the edge: user's matching recent queries first (marked with a clock icon), then global suggestions, deduped.

---

## 10. Typos, Multi-word, and Other Extensions
- **Typo tolerance**: fuzzy prefix match within edit distance 1 is expensive on a trie (branching). Options: precompute common misspellings → canonical query mapping in the build; or use a separate spell-correction service when the prefix has no results.
- **Mid-string matching** ("pancakes" matching "how to make pancakes"): index each word start as a prefix too (n-gram/word-level index), which is how Elasticsearch's `search_as_you_type` works.
- **Non-Latin scripts**: Chinese/Japanese input goes through IMEs; key by the composed characters, and sometimes by pinyin/romaji too.
- **Small scale shortcut**: Elasticsearch completion suggester (FST in memory) or Redis sorted sets (`ZRANGEBYLEX`) are perfectly fine for millions of queries.

---

## 11. End-to-End Flows

### 11.1 User types "how to m"
1. User types `h`: debounce timer starts; local cache miss → `GET /suggest?q=h`. CDN hit (super common prefix) → response in ~10 ms.
2. Types `ow to ` quickly: debounce suppresses intermediate requests; one request for `how to` → CDN hit.
3. Types `m`: request `how to m` → CDN miss → suggest server → L1 miss → trie walk (8 nodes) → top-K → live blocklist filter → merge trending overlay → response ~20 ms; CDN caches it for 5 min.
4. User clicks "how to make pancakes" → search service runs the search and logs `(query, source=suggestion_click, position=1)` to Kafka.

### 11.2 A new query starts trending
1. Thousands of users search "solar eclipse live" within 10 minutes.
2. Flink window count jumps far above baseline → marked trending.
3. Overlay for prefixes "s", "so", "sol", ... "solar eclipse" is pushed to Redis; servers poll/subscribe every few seconds.
4. New requests for "sol" merge the overlay; CDN TTL (few minutes) bounds staleness.
5. Next daily build includes it via normal counting.

### 11.3 Daily rebuild
1. 02:00 UTC: Spark job reads last 30 days (or yesterday's counts + previous aggregate), applies decay, filters, builds top-K, writes `snapshot_v...`.
2. Validation job compares to yesterday's snapshot; passes.
3. Config service flips "current version"; servers download, load into the standby buffer, swap. Canary first (5% of servers), then all.

---

## 12. Scaling and Failure Modes

| Failure / pressure | Impact | Mitigation |
|---|---|---|
| Suggest server down | Fewer replicas | LB health checks; replicas are identical, so no data loss |
| Bad snapshot (empty, offensive) | Global bad suggestions | Validation gate, canary rollout, instant rollback to previous version |
| Batch job fails | Suggestions get a day staler | Keep serving last snapshot; alert. Staleness is acceptable. |
| Streaming layer down | No trending | Serve base results; nothing breaks |
| Traffic spike (big event) | Load on servers | CDN absorbs short prefixes; autoscale replicas; shed load by returning empty (search still works) |
| Hot prefix | One cache key super hot | CDN + L1 cache; replicated, not sharded |
| Offensive suggestion goes viral | PR incident | Live blocklist at serve time, purge CDN for affected prefixes |
| Snapshot too big for RAM | OOM | Prune tail (raise min count), compress (FST), shard by region then prefix |

Always fail **soft**: on any error the client shows no suggestions, and the user can still search.

---

## 13. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| When to compute top-K | Offline, stored per prefix | At query time by subtree scan + sort | O(prefix) lookups at 1 M QPS |
| Data structure | Trie / prefix → topK map | DB `LIKE 'prefix%'` | DB can't do 1 M QPS at < 10 ms with ranking |
| Update model | Immutable snapshots + trending overlay | In-place trie updates | Lock-free reads, easy rollback; overlay gives freshness where it matters |
| Distribution | Replicate full snapshot; shard only if needed | Always shard | Replication is simpler and avoids routing |
| Shard key (if sharding) | Region/lang, then prefix ranges by volume | Alphabetical first letter | Letter distribution is very skewed |
| Caching | Browser + CDN + L1 | Server only | Most requests are short popular prefixes |
| Personalization | Merge at client/edge | Personalize server response | Keeps global responses cacheable |
| Counting trends | Sketch / heavy hitters in streaming | Exact counts of every query | Bounded memory |

---

## 14. Interview Walkthrough (45 min)
1. **(5)** Requirements: top-K by popularity, latency target, freshness expectation, filtering, personalization? Clarify scale.
2. **(5)** Estimates: 10 B searches × ~6 requests → ~700 K QPS; data fits in memory; logs ~1 TB/day processed offline.
3. **(5)** API: `GET /suggest?q=` cacheable; client debounce/cancel/local cache.
4. **(10)** Data structure: trie → why naive top-K at query time is too slow → **top-K cached at each node** → alternative flat prefix map.
5. **(10)** Architecture: two paths. Data collection (logs → Kafka → Spark → snapshot) and serving (CDN → in-memory servers). Snapshot rollout.
6. **(10)** Deep dives: trending via Flink + overlay; sharding by volume; filtering + live blocklist; caching layers; personalization merge.

---

## 15. Practice Questions (with short answers)
1. **Why store top-K at each trie node?** Without it, every lookup scans the subtree and sorts; for "a" that's millions of nodes. With it, lookup is O(len(prefix) + K).
2. **How do you update the trie?** Rebuild offline into an immutable snapshot and swap it in; add a streaming overlay for trending queries. In-place updates cause contention and complicate top-K maintenance.
3. **How do you shard?** Prefer full replication. If too big, shard by region/language, then by prefix ranges chosen by data volume (not alphabet) so shards are balanced.
4. **How do you handle a sudden trend?** Streaming sliding-window counts vs baseline detect it; push prefix overlays to servers; merge at serve time; short CDN TTL bounds staleness.
5. **How do you remove an offensive suggestion immediately?** Live blocklist applied at serve time plus a CDN purge for affected prefixes; then fix it in the next build.
6. **How do you cut request volume?** Debounce, cancel stale requests, local prefix cache with local filtering, CDN caching of popular prefixes.
7. **Why not use a database `LIKE 'prefix%'` query?** Even with an index, you'd need to rank by popularity across many matches per request at ~1 M QPS with < 10 ms latency. Precompute instead.
8. **How do you personalize without breaking caching?** Keep the global list user-independent and cacheable; merge the user's own history on the client or at the edge.
9. **How do you protect privacy?** Only suggest queries seen by many distinct users (k-anonymity threshold), strip PII patterns, hash user IDs in logs.
10. **What if the batch job fails for 3 days?** Keep serving the last good snapshot; suggestions are a bit stale but correct. Trending overlay keeps things somewhat fresh.

---

## 16. References
- *System Design Interview Vol. 1* (Alex Xu), ch. 13 "Design a Search Autocomplete System".
- Lucene/Elasticsearch: completion suggester and FSTs (`search_as_you_type`).
- "Space-Saving" (Metwally et al., 2005) and Count-Min Sketch (Cormode & Muthukrishnan) for heavy hitters.
- LinkedIn Engineering: "Cleo: the open source technology behind LinkedIn's typeahead search".
- Nathan Marz, *Big Data*: lambda architecture (batch + speed layer).
