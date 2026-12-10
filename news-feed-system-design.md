# News Feed System Design (End-to-End)

> Goal: design the home feed of a social network (Facebook / Instagram / X / LinkedIn style).
> A user follows other users; their home feed shows recent (and/or relevant) posts from those people.

---

## 0. How to approach this problem

Every design problem follows the same arc. Keep it in your head:

1. **Clarify requirements**: what we build and what we skip.
2. **Estimate scale**: the numbers decide the architecture.
3. **API + data model**: the contract.
4. **High-level design**: boxes and arrows that work.
5. **Deep dives**: the 2–3 hard parts. For a news feed that's **fan-out**, **feed storage/caching**, and **ranking**.
6. **Bottlenecks, failures, trade-offs**: what breaks and how you'd handle it.

The single most important insight in news feed design:

> **Reads massively outnumber writes, and a feed is a *join* (my followees × their posts, sorted by time) that is too expensive to compute on every read. So we precompute it. The whole design is about *when* and *for whom* we precompute.**

---

## 1. Requirements

### 1.1 Functional (in scope)
| # | Requirement |
|---|---|
| F1 | User can **publish a post** (text, optionally images/video). |
| F2 | User can **follow / unfollow** other users (asymmetric, like Instagram/X). |
| F3 | User can **view their home feed**: posts from people they follow, newest first (ranked feed is a later extension). |
| F4 | Feed is **paginated / infinitely scrollable**. |
| F5 | Post shows author, content, media, like/comment counts. |

### 1.2 Out of scope (mention, then park)
Comments/likes write paths, notifications, search, ads, DMs, stories, profile timelines (similar, simpler problem).

### 1.3 Non-functional
| Property | Target | Why |
|---|---|---|
| **Feed read latency** | p99 < 200–300 ms | Opening the app = loading the feed. It's the most latency-sensitive path. |
| **Availability** | 99.99% for reads | A stale feed is better than an error page. **Prefer availability over consistency (AP)**. |
| **Freshness** | New post appears in followers' feeds within a few seconds (≤ ~5–10 s OK) | **Eventual consistency** is acceptable. No one notices a 3-second delay. |
| **Durability** | Posts are never lost | Posts are user-generated content: they're the source of truth. Feeds are *derived* and can be rebuilt. |
| **Scale** | Hundreds of millions of DAU | See estimates. |

> **Key framing**: *posts* need strong durability; *feeds* are a disposable, rebuildable cache. That distinction gives us a lot of freedom.

---

## 2. Back-of-the-envelope estimation

Assumptions (state them out loud in an interview):

- **DAU**: 500 M
- **Avg followees per user**: 200 (follower distribution is **heavily skewed**: most have < 500, a few have 100 M+)
- **Posts**: 20% of DAU post once a day → **100 M posts/day**
- **Feed loads**: each DAU opens feed ~10 times/day → **5 B feed reads/day**

### 2.1 Throughput
| Operation | Per day | Avg QPS | Peak (~3×) |
|---|---|---|---|
| Post writes | 100 M | ~1.2 K/s | ~3.5 K/s |
| Feed reads | 5 B | ~58 K/s | ~175 K/s |
| **Fan-out writes** (posts × avg followers = 100 M × 200) | **20 B** | **~230 K/s** | **~700 K/s** |

**Read:write ratio ≈ 50:1.** And notice that **fan-out writes** (inserting a post ID into every follower's feed) are **200× the raw post rate**. That's the number that drives the design.

### 2.2 Storage
- **Post metadata**: ~1 KB (ids, text, timestamps, media refs) × 100 M/day = **~100 GB/day → ~36 TB/year** (before replication ×3).
- **Media**: say 10% of posts have a 1 MB image (after compression) → **~10 TB/day**. Goes to object storage + CDN, never the DB.
- **Precomputed feed cache**: store only **post IDs**, not posts.
  - Entry ≈ 8 B post_id + 8 B score/timestamp (+ maybe author_id) ≈ 16–24 B.
  - Keep last ~500 entries per user → ~10 KB/user.
  - For **all** 500 M DAU: ~5 TB raw; with Redis overhead (×2–3) ~10–15 TB of RAM. Expensive but feasible across a few hundred nodes.
  - Optimisation: only keep feeds for **active** users (e.g. active in last 7–30 days). Rebuild on demand for others.
- **Social graph**: 500 M users × 200 edges × ~16 B (two ids) ×2 (both directions indexed) ≈ **3.2 TB**.

### 2.3 Bandwidth
Feed page = 20 posts × ~1 KB metadata = ~20 KB → 175 K/s × 20 KB ≈ **3.5 GB/s** egress for metadata at peak. Media is served from a CDN, so it's not our servers' problem.

---

## 3. API Design

REST is fine; mention gRPC between internal services.

```http
POST /v1/posts
Headers: Authorization: Bearer <token>, Idempotency-Key: <uuid>
Body:    { "text": "hello", "media_ids": ["m_123"] }
→ 201  { "post_id": "1789...", "created_at": "..." }

POST   /v1/users/{user_id}/follow      → 204
DELETE /v1/users/{user_id}/follow      → 204

GET /v1/feed?limit=20&cursor=<opaque>
→ 200 {
    "posts": [ { "post_id", "author": {id, name, avatar_url}, "text",
                 "media": [{url, type, w, h}], "like_count", "comment_count",
                 "created_at", "liked_by_me" } ],
    "next_cursor": "eyJsYXN0X2lkIjoiMTc4OS4uLiJ9"
  }

POST /v1/media/upload-url   → { "media_id", "upload_url" (pre-signed S3 URL) }
```

Design notes:
- **Idempotency-Key** on post creation: mobile clients retry on flaky networks; without it you get duplicate posts.
- **Cursor pagination, not offset.** Feeds change constantly: with `?page=2`, new posts arriving at the top shift everything and you see duplicates. A cursor (`last_seen_post_id` / score) is stable. Also `OFFSET 10000` is O(n) in most stores.
- **Media is uploaded directly to object storage** via pre-signed URL; the post only references `media_id`. Keeps big bytes off the app servers.

---

## 4. Data Model

### 4.1 Entities
```
User        (user_id PK, username, name, avatar_url, created_at, follower_count, ...)
Post        (post_id PK, author_id, text, media_ids[], created_at, visibility, is_deleted)
Follow      (follower_id, followee_id, created_at)        -- the social graph
Media       (media_id PK, owner_id, type, storage_key, variants{thumb, 720p...}, status)
FeedEntry   (user_id, post_id, author_id, score)          -- derived, lives in cache
PostStats   (post_id, like_count, comment_count, share_count)   -- hot counters, separate
```

### 4.2 Storage choices and *why*
| Data | Store | Reasoning |
|---|---|---|
| **Posts** | Wide-column / NoSQL (Cassandra, DynamoDB) **or** sharded MySQL/Postgres | Huge write volume, simple key access (`get by post_id`), little need for joins. Shard by `post_id`. |
| **Users** | Sharded relational DB (MySQL/Postgres) + cache | Smaller, needs consistency (unique usernames), relational fields. |
| **Follow graph** | Sharded relational table *or* a graph store (FB's TAO, LinkedIn's graph). Two indexes: `(follower_id → followees)` and `(followee_id → followers)` | Fan-out needs "who follows X?" fast; feed rebuild needs "whom does Y follow?". Store edges **twice**, sharded by each side, so both queries hit a single shard. |
| **Feed (precomputed)** | **Redis** (sorted set or list) / Memcached, with an optional persistent backing store | Needs microsecond reads, bounded size, cheap insert-and-trim. It's derived data so loss is survivable. |
| **Media** | Object storage (S3/GCS) + **CDN** | Blob storage is cheap, durable; CDN handles global latency. |
| **Counters** | Redis counters + async batched flush to DB | Likes on a viral post = thousands of writes/s to one row → **hot key**. Aggregate in memory. |

### 4.3 Post ID generation: use time-sortable IDs
Use a **Snowflake-style 64-bit ID**:
```
| 1 bit unused | 41 bits ms timestamp | 10 bits machine id | 12 bits sequence |
```
Why this matters for a feed:
- IDs are **roughly sorted by time**, so you can sort feeds by ID alone: no separate timestamp needed, cursor = last ID.
- Generated **without coordination** (no central auto-increment bottleneck).
- 64-bit fits nicely as a sorted-set score / compact feed entry.

---

## 5. High-Level Architecture

```
                         ┌──────────────┐
         Clients  ───────►   CDN        │◄──── media (images/video)
     (iOS/Android/Web)   └──────────────┘
            │
            ▼
   ┌─────────────────┐
   │  API Gateway /  │  auth, rate limiting, routing, TLS termination
   │  Load Balancer  │
   └───┬─────────┬───┘
       │         │
 write │         │ read
       ▼         ▼
┌────────────┐  ┌──────────────┐        ┌──────────────────┐
│ Post       │  │ Feed Service │──────► │ Feed Cache       │  (Redis: user_id → [post_ids])
│ Service    │  │ (read path)  │        └──────────────────┘
└──┬───┬─────┘  └──┬────┬──────┘
   │   │           │    │ hydrate
   │   │           │    ▼
   │   │           │ ┌──────────────┐   ┌────────────┐  ┌────────────┐
   │   │           │ │ Post Cache   │   │ User Cache │  │ Stats Cache│
   │   │           │ └──────┬───────┘   └─────┬──────┘  └─────┬──────┘
   │   ▼           │        ▼                 ▼               ▼
   │ ┌─────────┐   │    ┌────────┐       ┌────────┐      ┌────────┐
   │ │ Post DB │◄──┼────│        │       │User DB │      │Stats DB│
   │ └─────────┘   │    └────────┘       └────────┘      └────────┘
   │               │
   │ publish event │ (celebrity posts pulled at read time)
   ▼               │
┌──────────────────┴──┐       ┌─────────────────┐     ┌────────────────┐
│ Message Queue       │──────►│ Fan-out Workers │────►│ Graph Service  │
│ (Kafka: post-events)│       │ (many, stateless)│◄───│ (who follows X)│
└─────────────────────┘       └────────┬────────┘     └────────────────┘
                                       │ ZADD feed:{follower} post_id
                                       ▼
                               Feed Cache (Redis)
```

### Services
- **API Gateway**: authentication, per-user rate limiting (anti-spam), request routing.
- **Post Service**: validates and persists posts, emits `PostCreated` events.
- **Graph Service**: follow/unfollow, "followers of X" (paginated), "followees of Y".
- **Fan-out Service** (async workers): consumes post events and pushes post IDs into followers' feeds.
- **Feed Service**: serves `GET /feed`: reads precomputed IDs, merges celebrity posts, ranks, hydrates.
- **Media Service**: upload URLs, transcoding pipeline, CDN URLs.
- **Ranking Service** (optional): scores candidates with an ML model.

---

## 6. Deep Dive #1: Feed Generation (Fan-out)

This is *the* core of the problem. Three strategies:

### 6.1 Fan-out on **read** (pull model)
On `GET /feed`:
1. Get the list of user's followees (200 IDs).
2. For each followee, fetch their recent posts.
3. Merge (k-way merge by time), take top N.

| Pros | Cons |
|---|---|
| Writes are trivial: just store the post | **Reads are slow**: 200 lookups (possibly across 200 shards) per feed load, × 175 K QPS = ~35 M lookups/s |
| No wasted work for inactive users | Latency dominated by the slowest shard (tail latency amplification) |
| Celebrity posts cost nothing extra | Hard to hit p99 < 200 ms |
| Always fresh, unfollow is instant | Ranking over a huge candidate set at request time is expensive |

### 6.2 Fan-out on **write** (push model)
On `POST /posts`:
1. Save post.
2. Async: look up all followers, and **insert `post_id` into each follower's precomputed feed**.

On `GET /feed`: read the precomputed list (one key lookup), then hydrate.

| Pros | Cons |
|---|---|
| **Reads are O(1)**: one Redis call. Super fast. | **Write amplification**: 1 post → N feed writes |
| Reads dominate traffic, so we optimise the common path | **Celebrity problem**: a user with 100 M followers → 100 M writes per post. At ~1 M writes/s that's ~100 s of lag, and it hogs the workers |
| Ranking can be precomputed | Wasted work: pushing to followers who never log in |
| | Unfollow/delete requires cleanup in many feeds |

### 6.3 **Hybrid** (what real systems do)
- **Normal users (followers < threshold, e.g. 10 K–100 K)**: fan-out on write.
- **Celebrities / high-follower accounts**: **don't fan out**. Their posts are stored once (in a "celebrity recent posts" cache).
- **At read time**: Feed Service fetches the user's precomputed feed **and** pulls recent posts from the (usually few) celebrities they follow, then merges.

```
feed(user) = precomputed_feed[user]                          // pushed
           ∪ ⋃ recent_posts[c] for c in followed_celebrities(user)   // pulled
           → sort/rank → top N
```

Why this works: a typical user follows **maybe 0–20 celebrities**, so the read-time pull is small and those celebrity timelines are extremely hot, so they're always in cache.

**Further refinements:**
- **Skip inactive followers** during fan-out: only push to users active in the last N days. When an inactive user returns, **rebuild their feed on demand** via pull (one-time cost). This alone can cut fan-out volume by 50%+.
- **Prioritised fan-out**: push to recently active / close-friend followers first, others later.
- **Threshold isn't just follower count**: also consider posting frequency (a 50 K-follower account posting 100×/day is expensive too).

> **Interview soundbite**: "Push for the many, pull for the few. Fan-out on write for regular users so reads are a single cache lookup; fan-out on read for celebrities to avoid write storms; merge at read time."

### 6.4 Fan-out worker flow in detail
```
PostService ── PostCreated{post_id, author_id, ts} ──► Kafka topic "post-events"
                                                     (partition by author_id)
FanoutWorker:
  author = getUser(author_id)
  if author.follower_count > CELEB_THRESHOLD:
      ZADD celeb_posts:{author_id} ts post_id      # stored once
      return
  for page in GraphService.followers(author_id, page_size=1000):   # paginated!
      enqueue FanoutBatch{post_id, follower_ids=page}             # 2nd-level queue
FanoutBatchWorker:
  pipeline:
    for f in follower_ids if isActive(f):
        ZADD feed:{f} ts post_id
        ZREMRANGEBYRANK feed:{f} 0 -(MAX_FEED+1)   # trim to 500 entries
```
Points worth calling out:
- **Two-stage fan-out** (split followers into batches of ~1 K) lets many workers parallelise one big post, and keeps each task small and retryable.
- **Idempotent writes**: `ZADD` with the same member is a no-op, so at-least-once Kafka delivery is fine.
- **Redis pipelining** batches writes per shard: huge throughput gain.
- **Backpressure**: if queue lag grows, autoscale workers; feeds are just a bit delayed, nothing breaks.

---

## 7. Deep Dive #2: Feed Storage & Caching

### 7.1 What exactly is in the feed cache?
**Only IDs**, never full post objects.
```
feed:{user_id}  →  Redis Sorted Set  { member: post_id, score: timestamp or rank_score }
                   capped at ~500–1000 entries
```
Why IDs only:
- A post appears in thousands of feeds; storing copies wastes memory 1000× over.
- Edits/deletes/like counts change: with IDs you update one place.
- Hydration happens from a separate **post cache** which has a very high hit rate (recent posts are hot).

Why sorted set (vs list): ordering by score handles out-of-order arrival (Kafka retries), gives easy range queries for cursors (`ZREVRANGEBYSCORE feed:u (cursor -inf LIMIT 0 20`), and dedupes naturally. A Redis list is cheaper in memory if you're strictly chronological.

Why capped: nobody scrolls 10,000 posts deep. If they do, fall back to a pull-based query (slow path, rare).

### 7.2 Cache layers
| Layer | Content | Notes |
|---|---|---|
| **Client cache** | Last fetched feed page | Instant app open; show stale, refresh in background. |
| **CDN** | Images, video, avatars | Majority of bytes. |
| **Feed cache** | user → post IDs | Sharded by `user_id` (consistent hashing). |
| **Post cache** | post_id → post object | Read-through, LRU. Hot set = last few days of posts. |
| **User cache** | user_id → name, avatar | Very high hit rate. |
| **Stats cache** | post_id → counts | Updated via counters; slightly stale is fine. |
| **Social graph cache** | user_id → followee list / celeb followee list | Needed on every read in the hybrid model. |

### 7.3 Durability of feeds
Options:
1. **Pure cache**: if a Redis node dies, affected users' feeds are rebuilt via pull on next read. Simple; brief latency spike.
2. **Redis with replicas + AOF**: replica promotion on failure.
3. **Persistent feed store** (e.g. Cassandra table `feed(user_id, post_id)`) behind the cache. More cost, faster recovery.

Most designs: Redis with replicas + ability to rebuild from source of truth. **Because feeds are derived, we don't need them to be bulletproof.**

---

## 8. End-to-End Flows

### 8.1 Publish a post (write path)
```
1. Client → (optional) POST /media/upload-url → uploads image directly to S3.
2. S3 event → Media pipeline: virus scan, transcode/resize (thumb, 480p, 1080p), mark media READY.
3. Client → POST /posts {text, media_ids} with Idempotency-Key.
4. Post Service:
     a. authN/Z, rate limit, content validation (spam/abuse classifier, can be async)
     b. generate Snowflake post_id
     c. write to Post DB (durable)  ──► return 201 to client   (fast! ~50 ms)
     d. publish PostCreated to Kafka (use outbox pattern / CDC so DB write and event never diverge)
5. Fan-out workers asynchronously insert post_id into followers' feeds (seconds).
6. Author's own feed + profile timeline updated immediately (read-your-own-writes).
```
**Read-your-own-writes**: the author must see their own post instantly even though fan-out is async. Insert into the author's own feed synchronously, or have the client optimistically prepend it.

**Outbox pattern**: write the post and an `outbox` row in the same DB transaction; a relay publishes outbox rows to Kafka. Prevents "post saved but event lost" (or vice versa).

### 8.2 Load the feed (read path)
```
GET /feed?cursor=X&limit=20

Feed Service:
  1. ids_pushed = ZREVRANGEBYSCORE feed:{uid} (X -inf LIMIT 0 ~50)       # over-fetch for filtering
     - cache miss? → rebuild via pull (followees' recent posts), write back, continue
  2. celebs = graphCache.celebFollowees(uid)
     ids_pulled = for c in celebs: ZREVRANGEBYSCORE celeb_posts:{c} (X -inf LIMIT 0 20)   # parallel
  3. candidates = merge(ids_pushed, ids_pulled)
  4. filter: deleted posts, blocked/muted authors, unfollowed authors, already-seen, privacy
  5. rank (chronological sort, or call Ranking Service)
  6. take top 20
  7. hydrate in parallel (multi-get): posts, authors, stats, "liked_by_me", media CDN URLs
  8. return posts + next_cursor (encodes last score/post_id)
```
Latency budget (p99 ~200 ms): feed cache 2–5 ms, celeb pulls 5–10 ms (parallel), ranking 20–50 ms, hydration 10–20 ms (parallel multi-get), network/serialisation the rest.

### 8.3 Follow / unfollow
- **Follow**: write edge to both indexes. Optionally **backfill**: push the followee's last ~N posts into the follower's feed (async) so the follow feels immediate.
- **Unfollow**: delete edges. For the feed, either:
  - lazily **filter at read time** (check author ∈ current followees) — cheap and correct, or
  - async job removes that author's posts from the feed.
  Read-time filtering is the usual primary mechanism, with async cleanup as hygiene.

### 8.4 Delete / edit a post
- **Delete**: mark `is_deleted` in Post DB + invalidate post cache. Feeds still hold the ID, but hydration finds it deleted and drops it. No need to touch millions of feeds. (Optionally an async cleanup.)
- **Edit**: update the post record + invalidate cache. Since feeds store only IDs, everyone sees the edit automatically. **This is the payoff of the ID-only design.**

---

## 9. Deep Dive #3: Ranking (beyond chronological)

Modern feeds are ranked, not chronological. The standard **multi-stage funnel**:

```
  Candidate generation      Lightweight ranking       Heavy ranking          Re-ranking / policy
  (~1000s of posts)    ──►  (~500, cheap model)  ──►  (~100, deep model) ──► (final 20–50)
  - followees' posts         - logistic reg / GBDT     - neural net with       - diversity (no 5 posts
  - celebrity pulls          - simple features           rich features            from same author)
  - (optional) recommended                              - predicts P(like),     - freshness boosts
    / "suggested" posts                                   P(comment), P(share),  - integrity demotion
                                                          P(hide), dwell time    - ads insertion
```

**Score** is a weighted sum of predicted engagement probabilities, for example:
```
score = w1·P(like) + w2·P(comment) + w3·P(share) + w4·E[dwell] − w5·P(hide/report)
```
Common features:
- **Affinity** user ↔ author (how often you interact with them)
- **Post features**: age (time decay), media type, early engagement velocity
- **User features**: what content types you engage with
- **Context**: device, time of day, network quality

Architectural implications:
- Ranking happens **at read time** (needs fresh signals), so it's in the latency budget. That's why we cap candidates and use cheap models first.
- **Feature store** (online, low-latency KV) serves features; offline pipeline (Spark/Flink) computes them.
- Can **pre-rank** in the background (when a user is likely to open the app) and cache the result.
- Ranked feeds break pure-timestamp cursors → use a **session-based cursor**: rank once, cache the ranked list for the session (`feed_session:{uid}:{session_id}`), paginate over that snapshot.
- Log impressions + interactions → training data → model retraining loop. Track **seen posts** so we don't show the same post repeatedly.

The classic historical baseline is **EdgeRank** (Facebook ~2010): `Σ affinity × edge_weight × time_decay`.

---

## 10. Scaling & Partitioning

### 10.1 Sharding keys
| Store | Shard key | Why |
|---|---|---|
| Feed cache | `user_id` | A feed read touches exactly one shard. |
| Posts | `post_id` | Even distribution; hydration is multi-get by ID. (Sharding by `author_id` makes profile timelines efficient but creates hot shards for celebrities.) |
| Follow graph | `follower_id` for one index, `followee_id` for the other | Each query hits one shard. Celebrity followee list is huge → paginate and possibly split across sub-shards. |

Use **consistent hashing** (or a directory of virtual shards) so you can add nodes without reshuffling everything.

### 10.2 Hot spots & how to handle them
| Hotspot | Cause | Mitigation |
|---|---|---|
| Celebrity fan-out | 100 M followers | Hybrid pull model |
| Celebrity post read | Everyone hydrating the same post_id | Replicate hot keys across many cache nodes; local in-process cache (L1) in Feed Service with short TTL |
| Viral post counters | Likes on one row | Sharded counters / in-memory aggregation, flush every few seconds |
| Celebrity follower list | Fan-out & graph reads | Not needed thanks to pull; if needed, paginate |
| Thundering herd after cache node failure | Many feeds rebuilt at once | Request coalescing (single-flight), rate-limit rebuilds, serve stale/partial feed |
| Big events (World Cup, New Year) | Everyone posts at once | Queue absorbs spikes; fan-out lag increases gracefully; autoscale workers |

### 10.3 Multi-region
- Users are homed to a region; feed caches are regional.
- Posts replicate cross-region asynchronously (Kafka MirrorMaker / DB replication).
- Fan-out happens in each region for followers homed there, or in the author's region with cross-region writes. Trade-off: consistency vs. cross-region bandwidth.
- Reads served locally; that's why AP / eventual consistency matters.

---

## 11. Reliability & Failure Modes

| Failure | Impact | Handling |
|---|---|---|
| Fan-out worker crash | Some feeds missing a post | Kafka at-least-once + idempotent ZADD → replay is safe |
| Kafka lag | Posts appear late | Monitor consumer lag, autoscale; freshness SLO alerts |
| Feed cache node down | Users on that shard miss feed | Replica failover; else rebuild via pull; degrade gracefully |
| Ranking service slow/down | High latency | **Timeout + fallback to chronological** order. Never fail the feed because ranking failed |
| Post DB partition down | Hydration fails for some posts | Serve from post cache; drop un-hydratable posts rather than erroring |
| Graph service down | Can't fan out / can't find celebrities | Queue retries; read path uses cached followee list |

**Graceful degradation** is the theme: feed should *always* return something.

Other concerns:
- **Rate limiting** posting & feed refresh (token bucket at gateway).
- **Spam/abuse**: async classifiers; remove from feeds via read-time filter.
- **Privacy**: posts with restricted visibility (friends-only, close friends) must be filtered at hydration; never trust that the pushed feed is correct for permissions.
- **Blocks**: read-time filter on blocked/muted authors.

---

## 12. Monitoring & Metrics
- **Feed read latency** p50/p95/p99, error rate.
- **Fan-out lag**: time from post creation to appearing in followers' feeds (freshness SLO).
- Kafka consumer lag, worker throughput.
- Cache hit ratio (feed, post, user caches); feed rebuild rate.
- Business metrics: feed impressions, engagement rate, session length, "empty feed" rate.

---

## 13. Trade-off Summary

| Decision | Choice | Alternative | Why |
|---|---|---|---|
| Feed generation | Hybrid push/pull | Pure push / pure pull | Fast reads for everyone, bounded writes for celebrities |
| Consistency | Eventual | Strong | Freshness of seconds is acceptable; availability matters more |
| Feed contents | Post IDs only | Full post objects | Memory efficiency; edits/deletes are free |
| Feed store | Redis sorted set, capped | DB table | Latency; derived & rebuildable |
| Pagination | Cursor | Offset | Stable under inserts, efficient |
| IDs | Snowflake (time-sortable) | UUID / auto-increment | Sortable, no coordination, compact |
| Post publish | Sync DB write + async fan-out | Sync fan-out | Low write latency; absorb spikes via queue |
| Unfollow/delete | Read-time filter | Eager purge of all feeds | Cheap, correct; cleanup can be lazy |
| Ranking | Multi-stage, with chronological fallback | Single heavy model | Latency budget |

---

## 14. Interview Walkthrough (45 minutes)

1. **(5 min) Requirements**: follow, post, feed, pagination; eventual consistency; latency target; out-of-scope list.
2. **(5 min) Estimates**: 500 M DAU, 100 M posts/day, 5 B reads/day, **20 B fan-out writes/day**. Conclude: read-heavy, precompute feeds.
3. **(5 min) APIs + data model**: cursor pagination, Snowflake IDs, posts vs feed vs graph stores.
4. **(10 min) High-level diagram**: write path via Kafka + fan-out workers; read path via feed cache + hydration.
5. **(15 min) Deep dives**: push vs pull vs hybrid (celebrity problem); feed cache design (IDs only, capped sorted set); ranking funnel.
6. **(5 min) Bottlenecks**: hot keys, inactive users, failures, multi-region, monitoring.

---

## 15. Practice Questions (with short answers)

1. **Why not compute the feed with a SQL join on every request?**
   200 followees across many shards, sorted and merged, at 175 K QPS: too slow, tail latency explodes. Precompute.

2. **A user follows 5,000 accounts including 300 celebrities. What happens?**
   The read-time pull gets expensive (300 lookups). Mitigate: cap pulled celebrities by affinity, cache a merged "celebrity mini-feed" per user for a short TTL, or raise the threshold for that user's view.

3. **A celebrity's follower count crosses the threshold. What about their old posts already pushed?**
   Nothing breaks: old pushed entries remain; new posts go via pull. Read-time merge dedupes by post_id.

4. **How do you handle a user who hasn't logged in for 6 months?**
   Their feed isn't maintained (skipped by fan-out, evicted from cache). On login, rebuild via pull from followees' recent posts, then resume push.

5. **How do you ensure the author sees their post immediately?**
   Synchronous insert into the author's own feed / client-side optimistic insert (read-your-own-writes).

6. **How do you avoid duplicates when paginating?**
   Cursor-based on (score, post_id), and for ranked feeds a session snapshot. Dedupe by post_id on the client too.

7. **Post is deleted after being fanned out to 1 M feeds. Do you remove it from all of them?**
   No: soft-delete in Post DB, filter at hydration. Optional lazy cleanup.

8. **How do you scale fan-out to 700 K writes/s?**
   Partitioned Kafka, two-stage batched fan-out, Redis pipelining per shard, horizontal workers, skip inactive users.

9. **Where does ranking live, and what if it's down?**
   In the read path after candidate generation, with a strict timeout; fallback to chronological.

10. **Push model memory: 500 M users × 500 entries is too much RAM. Options?**
    Keep only active users; smaller cap (e.g. 200); compact encoding (8-byte IDs in a list); store cold feeds in a persistent KV (Cassandra) and only hot ones in Redis.

---

## 16. Real-World References
- **Twitter/X**: "Timelines at Scale" (Raffi Krikorian, QCon 2012): Redis-based fan-out on write, hybrid for celebrities. Later moved to ranked "For You" with a large candidate pipeline (open-sourced "the-algorithm", 2023).
- **Facebook**: TAO (social graph cache), Multifeed (aggregator + leaf servers: closer to pull with heavy caching), EdgeRank → ML ranking.
- **Instagram**: Cassandra for feeds, hybrid fan-out, ranked feed since 2016.
- **LinkedIn**: FollowFeed, feed mixer, multi-stage ranking.
- Book: *Designing Data-Intensive Applications* (Kleppmann), ch. 1, uses Twitter home timeline as the canonical fan-out example.
- Book: *System Design Interview Vol. 1* (Alex Xu), ch. 11 "Design a News Feed System".
