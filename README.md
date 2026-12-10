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
| 5 | Notification System | Multi-channel delivery, retries, dedupe, user preferences | ⏳ |
| 6 | Search Autocomplete | Tries, top-K, offline aggregation, edge caching | ⏳ |
| 7 | Web Crawler | URL frontier, politeness, dedupe (Bloom filters), distributed workers | ⏳ |
| 8 | Video Streaming (YouTube) | Upload/transcoding pipeline, adaptive bitrate, CDN | ⏳ |
| 9 | File Sync (Dropbox / Google Drive) | Chunking, delta sync, conflict resolution, metadata DB | ⏳ |
| 10 | Proximity Service (Yelp) | Geohash / quadtree, geospatial indexing | ⏳ |
| 11 | Ride Sharing (Uber) | Real-time location ingestion, matching, geo-sharding | ⏳ |
| 12 | Distributed Key-Value Store | Consistent hashing, replication, quorum, vector clocks, gossip | ⏳ |
| 13 | Distributed Message Queue (Kafka) | Partitioned logs, consumer groups, delivery semantics | ⏳ |
| 14 | Ticket Booking (Ticketmaster) | Contention, seat holds, distributed locks, virtual queue | ⏳ |
| 15 | Payment System | Idempotency, double-entry ledger, reconciliation, exactly-once | ⏳ |
| 16 | Leaderboard / Top-K | Sorted sets, stream aggregation, count-min sketch | ⏳ |
| 17 | Metrics & Monitoring | Time-series DB, downsampling, alerting | ⏳ |
| 18 | Distributed Cache | Eviction, consistency, hot keys, cache stampede | ⏳ |

## Recurring patterns (cheat sheet)
- **Read-heavy?** Precompute + cache; store IDs, hydrate later (news feed, chat inbox).
- **Need unique IDs at scale?** Range allocation or Snowflake; avoid a single counter per request.
- **Write amplification vs read cost?** Push for the many, pull for the few (feed celebrities, huge chat channels).
- **Keep slow work off the hot path:** queue it (analytics, fan-out, notifications).
- **Retries everywhere → idempotency keys everywhere.**
- **Derived data can be rebuilt:** relax its durability; protect the source of truth.
- **Hot keys:** local L1 cache, replication, sharded counters, request coalescing.
# system-design
