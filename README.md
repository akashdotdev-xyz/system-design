# System Design Study Notes

Each guide follows the same structure: requirements → estimates → API → data model → high-level design → deep dives → end-to-end flows → scaling & failures → trade-offs → interview walkthrough → practice questions → references.

## Roadmap

Ordered so each problem reuses building blocks from earlier ones.

| # | Problem | Key concepts it teaches | Status |
|---|---|---|---|
| 1 | [URL Shortener](url-shortener-system-design.md) | ID generation, base62, read-heavy caching, 301 vs 302, async analytics | ✅ |
| 2 | [Rate Limiter](rate-limiter-system-design.md) | Token bucket / sliding window, atomic distributed counters, fail-open | ✅ |
| 3 | [News Feed](news-feed-system-design.md) | Fan-out on write vs read, celebrity problem, ID-only feeds, ranking | ✅ |
| 4 | [Chat System](chat-system-design.md) | WebSockets, ordering with sequence numbers, offline sync, presence | ✅ |
| 5 | [Notification System](notification-system-design.md) | Multi-channel delivery, retries, dedupe, user preferences | ✅ |
| 6 | [Search Autocomplete](search-autocomplete-system-design.md) | Tries, top-K, offline aggregation, edge caching | ✅ |
| 7 | [Web Crawler](web-crawler-system-design.md) | URL frontier, politeness, dedupe (Bloom filters), distributed workers | ✅ |
| 8 | [Video Streaming (YouTube)](video-streaming-system-design.md) | Upload/transcoding pipeline, adaptive bitrate, CDN | ✅ |
| 9 | [File Sync (Dropbox / Google Drive)](file-sync-system-design.md) | Chunking, delta sync, conflict resolution, metadata DB | ✅ |
| 10 | [Proximity Service (Yelp)](proximity-service-system-design.md) | Geohash / quadtree, geospatial indexing | ✅ |
| 11 | [Ride Sharing (Uber)](ride-sharing-system-design.md) | Real-time location ingestion, matching, geo-sharding | ✅ |
| 12 | [Distributed Key-Value Store](distributed-kv-store-system-design.md) | Consistent hashing, replication, quorum, vector clocks, gossip | ✅ |
| 13 | [Distributed Message Queue (Kafka)](message-queue-system-design.md) | Partitioned logs, consumer groups, delivery semantics | ✅ |
| 14 | [Ticket Booking (Ticketmaster)](ticket-booking-system-design.md) | Contention, seat holds, distributed locks, virtual queue | ✅ |
| 15 | [Payment System](payment-system-design.md) | Idempotency, double-entry ledger, reconciliation, exactly-once | ✅ |
| 16 | [Leaderboard / Top-K](leaderboard-top-k-system-design.md) | Sorted sets, stream aggregation, count-min sketch | ✅ |
| 17 | [Metrics & Monitoring](metrics-monitoring-system-design.md) | Time-series DB, downsampling, alerting | ✅ |
| 18 | [Distributed Cache](distributed-cache-system-design.md) | Eviction, consistency, hot keys, cache stampede | ✅ |

## Recurring patterns (cheat sheet)
- **Read-heavy?** Precompute + cache; store IDs, hydrate later (news feed, chat inbox).
- **Need unique IDs at scale?** Range allocation or Snowflake; avoid a single counter per request.
- **Write amplification vs read cost?** Push for the many, pull for the few (feed celebrities, huge chat channels).
- **Keep slow work off the hot path:** queue it (analytics, fan-out, notifications).
- **Retries everywhere → idempotency keys everywhere.**
- **Mixed priorities on one pipe?** Separate queues and worker pools per priority (bulkheads) so bulk work can't block critical work (OTP vs marketing).
- **Derived data can be rebuilt:** relax its durability; protect the source of truth.
- **Hot keys:** local L1 cache, replication, sharded counters, request coalescing.
- **Do heavy work offline, serve precomputed results:** top-K per prefix (autocomplete), immutable snapshots swapped atomically, trending overlay for freshness.
- **Bytes bypass app servers:** signed URLs to object storage for upload, CDN for download (video, file sync).
- **Content-addressed chunks** (key = hash of bytes) give dedupe, resumability, and delta sync for free.
- **2D/geo queries → 1D cells:** geohash / quadtree / S2 / H3; query your cell + neighbors, then filter by exact distance.
- **Ephemeral high-frequency state (locations) lives in memory with TTL**, not in the transactional DB.
- **Partition by the thing you need to coordinate on:** host (crawler politeness), city (ride matching), event (ticket inventory), item (top-K counting).
- **Scarce inventory under contention:** atomic conditional update (`WHERE status='AVAILABLE'`) + TTL holds + admission control (waiting room).
- **Exactly-once is built, not given:** at-least-once + idempotent consumers + state machine + reconciliation (payments, Kafka sinks).
- **Consistency is a dial:** quorums (R + W > N) for AP stores; Raft per partition when you need linearizability.
- **Approximate when exact is too expensive:** Bloom filters (seen URLs), Count-Min Sketch (heavy hitters), HyperLogLog (unique counts), approximate rank.
- **Cache failure modes matter more than hits:** delete-on-write + TTL, stampede protection, jittered TTLs, gutter pools, warm-up.
- **Cardinality, not volume, kills metrics systems:** bounded labels, per-tenant series limits, downsampling.
# system-design
