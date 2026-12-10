# URL Shortener System Design (End-to-End)

> Goal: design a service like bit.ly / TinyURL. Given a long URL, return a short one (`sho.rt/aZ3kP9q`); visiting the short URL redirects to the original.

---

## 0. Why this problem matters

It looks trivial, but it's the cleanest example of a **read-heavy key-value system at massive scale**. It teaches:
- **Unique ID / key generation** without coordination bottlenecks
- **Encoding** (base62) and keyspace sizing
- **Caching** for a 100:1 read-heavy workload
- **Redirect semantics** (301 vs 302) and their product consequences
- Async **analytics pipelines** kept off the hot path

The single most important insight:

> **The whole problem reduces to: "generate a short, unique key quickly and safely across many servers", then serve `key → URL` lookups from cache at very low latency.** Every interesting trade-off lives in key generation.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | Given a long URL, create a **short URL**. |
| F2 | Visiting the short URL **redirects** to the long URL. |
| F3 | Optional **custom alias** (`sho.rt/my-launch`). |
| F4 | Optional **expiration** time. |
| F5 | (Extension) **Click analytics**: counts, referrer, country, device. |

### 1.2 Out of scope
User accounts/dashboards UI, link editing, QR codes, billing.

### 1.3 Non-functional
| Property | Target | Why |
|---|---|---|
| **Redirect latency** | p99 < 50–100 ms | A redirect is an extra hop before the user reaches their page. Every ms is felt. |
| **Availability** | 99.99%+ for redirects | Broken short links in printed ads, tweets, emails are permanent damage. |
| **Durability** | A created link must never be lost or remapped | A link pointing somewhere *wrong* is worse than a dead link (security issue). |
| **Uniqueness** | No two long URLs share a code (except intentional dedup) | Correctness. |
| **Non-predictability** | Codes shouldn't be trivially enumerable | Prevents scraping all links (some are private, e.g. shared docs). |

---

## 2. Back-of-the-envelope estimation

Assumptions:
- **100 M new short URLs/day**
- **Read:write = 100:1** → 10 B redirects/day
- Keep links **10 years**

### 2.1 Throughput
| Operation | Per day | Avg QPS | Peak (~3×) |
|---|---|---|---|
| Create | 100 M | ~1.2 K/s | ~3.5 K/s |
| Redirect | 10 B | ~115 K/s | ~350 K/s |

### 2.2 Keyspace: how long must the code be?
Total links in 10 years: 100 M × 365 × 10 ≈ **365 B**.

Use **base62** (`[0-9a-zA-Z]`, URL-safe, no special chars):
| Length | Combinations |
|---|---|
| 6 | 62⁶ ≈ 56.8 B (not enough) |
| **7** | **62⁷ ≈ 3.5 T** (≈10× headroom) |
| 8 | 62⁸ ≈ 218 T |

→ **7 characters**. The ~10× headroom also keeps the space sparse, so random codes are hard to guess.

### 2.3 Storage
Record ≈ code (7 B) + long URL (avg ~100 B, max 2 KB) + created_at, expires_at, owner_id, metadata → **~500 B**.
365 B × 500 B ≈ **~180 TB** (before replication ×3 → ~550 TB). Needs a horizontally scalable store.

### 2.4 Cache
Redirect traffic follows a power law: a small set of links gets most clicks.
Cache the hottest ~20% of a day's *distinct* accessed links. If ~1 B distinct links are hit per day: 0.2 × 1 B × 500 B ≈ **100 GB**. Fits in a small Redis cluster. Expect a **>90% hit rate**.

---

## 3. API Design

```http
POST /v1/urls
Headers: Authorization: Bearer <api_key>   (optional for anonymous, with stricter rate limits)
Body:    { "long_url": "https://example.com/very/long/path?x=1",
           "custom_alias": "my-launch",      // optional
           "expires_at": "2027-01-01T00:00:00Z" }   // optional
→ 201 { "short_url": "https://sho.rt/aZ3kP9q", "code": "aZ3kP9q", "expires_at": ... }
→ 409 if custom alias taken
→ 400 if URL invalid / blocked as malicious

GET /{code}
→ 302 Found   Location: https://example.com/very/long/path?x=1
→ 404 if unknown, 410 Gone if expired

GET /v1/urls/{code}/stats?from=...&to=...   (extension)
→ 200 { "clicks": 12345, "by_country": {...}, "by_day": [...] }
```

### 3.1 301 vs 302: a real product decision
| | **301 Moved Permanently** | **302 Found / 307 Temporary** |
|---|---|---|
| Browser caches redirect? | **Yes**: subsequent clicks never reach us | No: every click hits us |
| Server load | Lower | Higher |
| Analytics | **Lost** after first click per browser | Accurate |
| Can change/expire destination? | Effectively no (cached forever) | Yes |

**Choose 302** if you sell analytics (bit.ly does) or support expiry/editing. Choose 301 for pure "save bandwidth" shorteners. Say this out loud in an interview: it shows product thinking.

---

## 4. Data Model

```
url_mapping
  code         VARCHAR(16)  PK       -- 7 chars generated, longer for custom aliases
  long_url     TEXT
  owner_id     BIGINT  NULL
  created_at   TIMESTAMP
  expires_at   TIMESTAMP NULL
  is_custom    BOOL

-- optional, only if we dedupe identical long URLs
long_url_index
  long_url_hash  BINARY(32) PK  (SHA-256 of normalized URL)
  code           VARCHAR(16)
```

### 4.1 Store choice
Access pattern: **single-key lookup by `code`**, no joins, no range queries, huge volume.
→ A distributed **key-value / wide-column store** (DynamoDB, Cassandra, Bigtable) fits perfectly. Partition by `code`; since codes are random-ish, load spreads evenly.

A sharded relational DB also works (and is fine to propose), but you gain little from SQL here.

### 4.2 To dedupe or not?
"Same long URL → same short code?"
- **Dedupe**: saves space; but needs a second index and a lookup on every write, and **leaks info** (user B learns user A shortened the same URL; per-user analytics get mixed).
- **No dedupe** (common choice): every create gets a fresh code. Simpler; analytics per link stay clean. Dedupe *per user* if needed.

---

## 5. High-Level Architecture

```
                    ┌──────────────┐
  Browser ─────────►│ CDN / Edge   │  (optional: cache hot redirects at the edge)
                    └──────┬───────┘
                           ▼
                    ┌──────────────┐
                    │ Load Balancer│ + rate limiting
                    └──┬────────┬──┘
           create      │        │   redirect (99% of traffic)
                       ▼        ▼
            ┌───────────────┐  ┌──────────────────┐
            │ Write Service │  │ Redirect Service │ (stateless, many replicas)
            └──┬─────────┬──┘  └───┬──────────┬───┘
               │         │         │ 1. cache  │ 3. click event
   get ID block│         │         ▼           ▼
               ▼         │   ┌──────────┐  ┌───────┐   ┌────────────┐   ┌─────────────┐
     ┌──────────────────┐│   │  Redis   │  │ Kafka │──►│ Stream agg │──►│ OLAP store  │
     │ ID / Key Service ││   │  cache   │  └───────┘   │ (Flink)    │   │ (ClickHouse)│
     │ (ranges / KGS)   ││   └────┬─────┘              └────────────┘   └─────────────┘
     └──────────────────┘│        │ 2. miss
                         ▼        ▼
                    ┌─────────────────────┐
                    │ KV Store (Cassandra/│
                    │ DynamoDB), sharded  │
                    └─────────────────────┘
```

Separate **read** and **write** services: they scale differently (100:1) and have different failure tolerances (redirect must stay up even if creation is degraded).

---

## 6. Deep Dive #1: Generating the Short Code

This is the heart of the problem. Four approaches:

### 6.1 Hash the long URL
`code = base62(first 43 bits of SHA-256(long_url))` → 7 chars.

| Pros | Cons |
|---|---|
| Stateless; no coordination | **Collisions**: different URLs → same 7 chars. Birthday paradox: with 3.5 T slots and 365 B entries, collisions are frequent |
| Same URL → same code (free dedupe) | Must check DB on every write; on collision, append a salt and rehash, which means extra round trips |
| | Write path requires a conditional insert (`INSERT IF NOT EXISTS`) to be race-safe |

Workable, but collision handling makes it clunky at scale.

### 6.2 Global counter + base62 encoding
Keep an incrementing integer; `code = base62(counter)`. Counter 1,000,000,000 → `15ftgG`.

| Pros | Cons |
|---|---|
| **Zero collisions** by construction | A single counter is a **bottleneck + SPOF** |
| Short codes | Codes are **sequential → enumerable** (scrape every link by incrementing) |

Fix both problems:
- **Bottleneck → range allocation.** Each Write Service instance leases a block (e.g. 1 M IDs) from a coordinator (ZooKeeper/etcd, or a DB row updated with `UPDATE ... SET next = next + 1000000`). It hands out IDs from memory with no network calls. If an instance dies, its unused range is simply wasted (fine: 3.5 T keyspace).
- **Enumerability → scramble the integer** before encoding with a **reversible bijection** over the 62⁷ space (e.g. a small Feistel network or multiply-by-coprime mod 62⁷). Still collision-free (it's a permutation), but consecutive IDs produce unrelated-looking codes.

```
id   = next_from_local_range()          # 1000000001, 1000000002, ...
perm = feistel_permute(id, key, domain=62**7)
code = base62(perm).rjust(7, '0')       # 'q8Zt1Ka', 'B03xLpe', ...
```

### 6.3 Pre-generated Key Generation Service (KGS)
Offline, generate random 7-char codes, store them in a `unused_keys` table. Servers grab batches into memory and move them to `used`.

| Pros | Cons |
|---|---|
| No collisions at request time; random codes | Extra service + storage for keys (3.5 T × 7 B ≈ 25 TB if fully materialized; usually generate on demand in chunks) |
| Very fast writes | Must guarantee two servers never get the same batch (transactional claim) |

### 6.4 Snowflake-style 64-bit IDs
Unique and coordination-free, but 64 bits in base62 = **11 chars**: too long for a "short" URL. Fine if length isn't critical.

### 6.5 Recommendation
> **Counter with range allocation + bijective scramble + base62.** Collision-free, no per-request coordination, short, non-sequential. Mention KGS as an equivalent alternative.

### 6.6 Custom aliases
- Validate charset/length, block reserved words (`api`, `admin`, offensive terms).
- Insert with a **conditional write** (`PutItem ... ConditionExpression attribute_not_exists(code)` / `INSERT ... IF NOT EXISTS`). This handles the race where two users request the same alias simultaneously: exactly one wins, the other gets 409.
- Custom aliases share the table; generated codes are exactly 7 chars from the scrambled space, so a collision with a custom alias is possible only if the alias is 7 chars → either forbid 7-char custom aliases or conditional-insert generated codes too.

---

## 7. Deep Dive #2: The Redirect Path (hot path)

```
GET /aZ3kP9q
1. Redirect Service: validate code format (cheap reject of garbage / scanners)
2. Redis GET url:aZ3kP9q
     hit  → (long_url, expires_at)
     miss → KV store read → populate cache (TTL ~ hours/days) → continue
     not found anywhere → cache a NEGATIVE entry for ~minutes (prevents DB hammering by bots)
3. if expired → 410
4. Emit click event to Kafka (fire-and-forget, async, never block the redirect)
5. Return 302 Location: long_url
```

Latency: Redis ~1 ms, KV miss ~5–10 ms, plus network. Easily under 50 ms.

### 7.1 Caching details
- **Read-through, LRU** eviction; links are immutable (or nearly), so invalidation is trivial: you only invalidate on delete/expiry change.
- **Negative caching** for non-existent codes: bots try random codes constantly.
- **Bloom filter** (optional) in front of the DB to cheaply answer "definitely doesn't exist".
- **Edge caching**: cache 302 responses at the CDN for a short TTL (e.g. 60 s) for viral links. Analytics then come from CDN logs instead.
- **Hot key** (one link in a Super Bowl ad): in-process L1 cache in every Redirect Service instance with a few-seconds TTL removes Redis as a bottleneck.

### 7.2 Analytics pipeline (kept off the hot path)
```
Redirect Service → Kafka "clicks" {code, ts, ip, user_agent, referrer}
                → Flink: enrich (geo-IP, device parse), aggregate per (code, minute, country)
                → ClickHouse / Druid (OLAP) for dashboard queries
                → raw events to S3 (data lake) for reprocessing
```
Why async: if analytics is slow or down, redirects must still work. Kafka buffers.
For exact unique visitor counts at scale, use **HyperLogLog** sketches.

---

## 8. End-to-End Flows

### 8.1 Create
```
1. POST /v1/urls {long_url}
2. Validate: well-formed, scheme http/https, length ≤ 2 KB
3. Safety: check against malware/phishing lists (e.g. Google Safe Browsing). Can be async with
   a "pending" state, but blocking at create time prevents abuse of your domain's reputation.
4. Normalize URL (lowercase host, strip default port) only if deduping
5. Generate code (range-allocated counter → scramble → base62)  OR  conditional insert custom alias
6. Write to KV store (quorum write for durability)
7. Optionally write-through to cache (new links often get clicked immediately after sharing)
8. Return 201 short_url
```

### 8.2 Expiration & cleanup
- **Lazy**: check `expires_at` on every read → 410. Correct immediately.
- **Active**: DB-native TTL (Cassandra/DynamoDB TTL) or a background sweeper deletes expired rows to reclaim space.
- Should expired codes be **reused**? **No.** A reused code would send old links (in old emails) to a new, unrelated destination: a security risk. The keyspace is big enough to never reuse.

---

## 9. Scaling & Partitioning
| Component | Scaling approach |
|---|---|
| Redirect Service | Stateless; horizontal behind LB; autoscale on QPS |
| Write Service | Stateless (holds only an ID range in memory) |
| ID coordinator | Touched once per 1 M creates → trivially low load. Run as a 3–5 node ZooKeeper/etcd or a single DB row with replication |
| KV store | Partition by `code` (hash partitioning). Random codes → uniform distribution, no hot partitions for writes |
| Cache | Redis Cluster, consistent hashing by code; replicas for read scale |
| Multi-region | Redirects served in every region from local cache + replicated KV (async replication fine: a link created in US is clicked in EU seconds later at the earliest). Partition ID ranges per region so regions never collide. |

**Read-after-write across regions**: a user creates a link in US and a friend clicks it in EU 200 ms later before replication arrives → 404. Fixes: on miss, fall back to the home region (encode region in the code or try a cross-region read), or briefly retry.

---

## 10. Reliability, Security & Abuse
| Concern | Handling |
|---|---|
| Cache cluster down | Fall through to KV store (provision it to survive full read load, or degrade with rate limiting) |
| KV store partition down | Replicas (RF=3); cached links keep working |
| ID coordinator down | Servers still have leased ranges (minutes/hours of capacity); creates fail only after ranges run out |
| Analytics down | Kafka buffers; redirects unaffected |
| **Phishing/malware links** | Scan at creation, re-scan periodically, takedown endpoint; interstitial warning page for flagged links |
| **Spam creation** | Rate limit per API key/IP (see Rate Limiter design), CAPTCHA for anonymous users |
| **Enumeration** | Scrambled codes + rate limit 404s per IP |
| Open redirect abuse | Your domain's reputation suffers; that's why scanning and takedowns matter |

---

## 11. Trade-off Summary
| Decision | Choice | Alternative | Why |
|---|---|---|---|
| Code generation | Range counter + bijective scramble + base62 | Hash + collision check; KGS | No collisions, no per-request coordination, non-guessable |
| Code length | 7 chars base62 | 6 or 8 | 3.5 T ≈ 10× needed keyspace |
| Redirect | 302 | 301 | Analytics + expiry control |
| Store | Distributed KV | Sharded SQL | Pure key lookups, huge scale |
| Dedupe | No (or per-user) | Global | Simpler, private, clean analytics |
| Analytics | Async via Kafka | Synchronous DB counter increment | Keeps redirect fast and available |
| Expired codes | Never reused | Recycle | Safety |

---

## 12. Interview Walkthrough (45 min)
1. **(5)** Requirements: shorten, redirect, custom alias, expiry, analytics; latency + availability.
2. **(5)** Estimates: 1.2 K writes/s, 115 K reads/s, 365 B links → **7-char base62**, ~180 TB, ~100 GB cache.
3. **(5)** API + **301 vs 302**.
4. **(10)** High-level design: separate read/write services, KV store, cache, analytics pipeline.
5. **(15)** Deep dive: **key generation options** → recommendation; custom alias race; caching/hot keys.
6. **(5)** Expiry, abuse, multi-region, failures.

---

## 13. Practice Questions (with short answers)
1. **Why base62 and not base64?** Base64 includes `+` and `/`, which need URL-escaping. (URL-safe base64 uses `-` and `_`: also fine, but base62 avoids confusing characters.)
2. **How do you avoid collisions with hashing?** Conditional insert; on conflict, rehash with a salt/counter. Or avoid hashing entirely and use a counter.
3. **What if the ID coordinator dies?** Servers continue from in-memory ranges; the coordinator is replicated (ZooKeeper quorum). Unused ranges from crashed servers are just skipped.
4. **Can someone guess other people's links?** With sequential IDs, yes. With a bijective scramble and a sparse keyspace (≈10% used), random guessing mostly fails; plus rate-limit 404s.
5. **A link goes viral (1 M clicks/s). What breaks?** One Redis key gets hammered → in-process L1 cache + CDN caching of the 302; analytics from Kafka/CDN logs.
6. **How do you count unique visitors per link cheaply?** HyperLogLog per (link, day): ~12 KB, ~0.8% error.
7. **How would you support editing the destination?** Update the row + invalidate cache; requires 302 (301s are cached by browsers forever).
8. **Why not reuse expired codes?** Old references would silently point at new destinations: security/phishing risk.

---

## 14. References
- *System Design Interview Vol. 1* (Alex Xu), ch. 8 "Design a URL Shortener".
- Instagram Engineering, "Sharding & IDs at Instagram": time-based ID generation.
- Twitter Snowflake (2010): distributed ID generation.
- Feistel networks / format-preserving encryption: for bijective ID scrambling.
