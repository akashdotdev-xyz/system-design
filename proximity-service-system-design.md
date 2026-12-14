# Proximity Service (Yelp / Nearby Search) System Design (End-to-End)

> Goal: design a service that answers "find restaurants (or gas stations, hotels, ATMs) within 2 km of me", returning the nearest or best-ranked businesses quickly. Think Yelp, Google Maps "nearby", or the place-search part of Uber Eats.

---

## 0. Why this problem matters

This is the first problem in the roadmap that needs a **spatial index**. A normal database index answers "x = 5" or "x between 3 and 7" on one dimension. "Within 2 km of (lat, lng)" is a 2D range query, and B-trees can't do it efficiently on their own.

It teaches:
- **Geohash, quadtrees, S2/H3 cells**: ways to turn 2D proximity into 1D keys or tree lookups.
- **Read-heavy, slowly changing data**: business locations change rarely, so the index can be built in memory and replicated.
- **Separating the geo index from business details**: return IDs from the index, hydrate details from a cache (the "IDs first, hydrate later" pattern from the news feed guide).

The single most important insight:

> **Turn a 2D search into a small number of 1D lookups.** Divide the map into cells (geohash strings, quadtree leaves, or S2 cells) so that nearby points share a cell prefix or a tree node. A query becomes "find the cell containing me plus its neighbors, fetch the businesses in those cells, compute exact distances, filter and rank". Because business locations change rarely, keep the whole index **in memory, replicated**, and scale reads by adding replicas.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | Given a location (lat, lng) and radius (500 m, 1 km, 2 km, 5 km, 20 km), return businesses within the radius, optionally filtered by category and sorted by distance or rating. |
| F2 | Business owners can add/update/delete businesses; changes may appear **the next day** (or within minutes, if asked). |
| F3 | View business details (name, address, hours, photos, rating). |
| F4 | Pagination of results. |

### 1.2 Out of scope (mention)
Reviews and photo upload (standard CRUD + blob storage), routing/ETAs, map tile rendering, ads, moving objects (that's the ride-sharing guide).

### 1.3 Non-functional
| Property | Target |
|---|---|
| **Latency** | p99 < 100–200 ms for nearby search |
| **Availability** | High; search is the core feature |
| **Consistency** | Eventual; a new business can take minutes to hours to appear |
| **Scale** | 100 M DAU, 200 M businesses worldwide |
| **Privacy** | Don't store precise user location history without consent |

---

## 2. Back-of-the-envelope estimation
Assumptions: **100 M DAU**, 5 searches/user/day, **200 M businesses**.

| Metric | Value |
|---|---|
| Search QPS | 100 M × 5 / 86,400 ≈ **5,800/s**; peak ~**20 K/s** |
| Business writes | Few thousand updates/day → **tiny** |
| Geo index size | 200 M × (8 B id + 16 B lat/lng + ~8 B geohash) ≈ **~6 GB** → fits in RAM |
| Business details | 200 M × ~2 KB ≈ **400 GB** → sharded DB + cache |

What the numbers tell you:
- **The geo index fits on one machine.** Don't shard it; replicate it. Read scaling = more replicas.
- **Writes are negligible**, so the index can be rebuilt or updated in batches; strong write consistency isn't needed.
- **Business details are bigger**, so store them in a normal (sharded) DB with a cache in front; the geo index only holds IDs and coordinates.

---

## 3. API Design

```
GET /v1/search/nearby?lat=37.7764&lng=-122.4172&radius=2000&category=restaurant&sort=distance&limit=20&cursor=...
→ 200 {
  "businesses": [
    {"id": "b_123", "name": "Tartine", "distance_m": 340, "rating": 4.6, "lat": ..., "lng": ...},
    ...
  ],
  "next_cursor": "..."
}

GET    /v1/businesses/{id}
POST   /v1/businesses            (owner/admin)
PUT    /v1/businesses/{id}
DELETE /v1/businesses/{id}
```

Notes:
- Radius is usually limited to a few preset values; this makes caching by `(cell, radius, category)` effective.
- Pagination over a geo query is tricky: results are computed on the fly. A cursor can encode `(last_distance, last_id)` for distance-sorted results, or the server can compute top N (e.g. 200) once and page through a cached list.

---

## 4. The Core Problem: Spatial Indexing

### 4.1 Naive approach
```sql
SELECT id FROM business
WHERE lat BETWEEN :lat - d AND :lat + d
  AND lng BETWEEN :lng - d AND :lng + d;
```
With separate indexes on `lat` and `lng`, the DB uses one index (a whole horizontal strip of the planet, millions of rows) and filters the other. Intersecting two huge ranges is slow. A composite index `(lat, lng)` only helps the first column's range. **We need an index where nearby points are close together.**

### 4.2 Options overview
| Approach | Idea | Used by |
|---|---|---|
| **Even grid** | Fixed-size cells | Simple, but density varies wildly (Manhattan vs ocean) |
| **Geohash** | Recursive split of lat/lng into a base32 string; shared prefix ≈ nearby | Redis GEO, Elasticsearch, many DBs |
| **Quadtree** | Recursive split of 2D space into 4 quadrants until each leaf holds ≤ N points | Yelp-style in-memory indexes |
| **Google S2** | Projects sphere onto a cube, Hilbert curve per face → 64-bit cell IDs | Google Maps, Foursquare, MongoDB |
| **Uber H3** | Hexagonal hierarchical grid | Uber (equal-distance neighbors, good for aggregation) |
| **R-tree** | Tree of bounding rectangles | PostGIS (GiST index), spatial DBs |

In interviews, **geohash** and **quadtree** are the expected deep dives; mention S2/H3 and PostGIS as production options.

---

## 5. Deep Dive #1: Geohash

### 5.1 How it works
Repeatedly halve the longitude range and the latitude range, interleaving bits: `1` = upper half, `0` = lower half. Every 5 bits become one base32 character.
```
(37.7764, -122.4172) → "9q8yy"  (precision 5)
                     → "9q8yyk8" (precision 7)
```
| Length | Cell size (approx.) |
|---|---|
| 4 | 39 km × 19.5 km |
| 5 | 4.9 km × 4.9 km |
| 6 | 1.2 km × 0.6 km |
| 7 | 153 m × 153 m |

Pick precision by radius: e.g. radius 2 km → precision 5 or 6 (cell roughly the size of the radius).

### 5.2 Querying
1. Compute the user's geohash at the chosen precision.
2. Get the **8 neighbors** (always: a point near a cell edge has close businesses in the next cell).
3. Fetch businesses in those 9 cells: `WHERE geohash LIKE '9q8yy%'` or exact match on a precomputed column per precision.
4. Compute exact distance (Haversine) for each candidate, drop those outside the radius, sort, return top N.
5. If too few results, **expand**: drop one character (bigger cells) and repeat.

### 5.3 Edge cases
- **Boundary problem 1**: two points very close together can have **no common prefix** if they're on opposite sides of a major boundary (e.g. the equator or prime meridian). Solved by always including neighbors.
- **Boundary problem 2**: same prefix length doesn't mean same distance; cells near the poles are distorted. Use the exact distance filter at the end.
- **Density**: a geohash-6 cell in Manhattan may hold thousands of businesses; in rural areas, zero. Adaptive expansion handles sparse areas; result limits handle dense ones.

### 5.4 Storage
Geohash is just a string column → works with **any** DB index:
```
geo_index (geohash_6, business_id, lat, lng)   PK (geohash_6, business_id)
```
Redis GEO (`GEOADD`/`GEOSEARCH`) uses a 52-bit geohash as the score in a sorted set; good for moderate scale.

---

## 6. Deep Dive #2: Quadtree

### 6.1 How it works
Start with the whole world as one node. If a node holds more than N businesses (e.g. 100), split it into 4 quadrants. Repeat. Dense cities get deep, small leaves; oceans stay as large leaves.
```
            [world]
       /    |     |    \
     NW     NE    SW    SE
          / | | \
        ...  ...  (split until ≤ 100 per leaf)
```

### 6.2 Size and build time
- 200 M businesses / 100 per leaf ≈ **2 M leaves**, ~0.67 M internal nodes.
- Leaf: 100 × (8 B id + 16 B coords) ≈ 2.4 KB → ~5 GB total. Internal nodes are tiny. **Fits in memory.**
- Build time: O(n log n) → a few minutes for 200 M points at server startup.

### 6.3 Querying
Walk from the root to the leaf containing the user. Then collect businesses from that leaf and neighboring leaves (traverse up and over, or keep leaves linked) until you have enough candidates within the radius. Filter by exact distance, rank.

### 6.4 Updates
- Updating an in-memory tree while serving requires locking/rebalancing; simpler to **rebuild nightly** and update incrementally only for small changes.
- During startup a server is building its tree for a few minutes, so **roll out new versions gradually** (blue/green) and don't route traffic to it until it's ready.

### 6.5 Geohash vs quadtree
| | Geohash | Quadtree |
|---|---|---|
| Density adaptation | No (fixed cell sizes; expand on demand) | Yes (leaves sized by density) |
| Implementation | A string column + index; any DB | Custom in-memory structure |
| Updates | Easy: update one row | Harder: tree changes, rebalancing |
| k-nearest ("the 10 closest") | Expand rings of cells | Natural: grow from the leaf |
| Build | None | Minutes at startup |

**For an interview**: geohash in a replicated DB/cache is simpler to operate; quadtree is a great answer when density varies a lot and you want "k nearest". Either works; justify your choice.

---

## 7. High-Level Architecture

```
 Client ──► LB ──► API gateway
                     │
          ┌──────────┴──────────────┐
          ▼                         ▼
 ┌─────────────────┐      ┌───────────────────┐
 │ Location-based  │      │ Business service   │  (CRUD, owner tools)
 │ service (LBS)   │      └─────────┬─────────┘
 │ stateless, read │                │ writes
 │ -only           │                ▼
 └──┬─────────┬────┘      ┌───────────────────┐
    │ geo     │ hydrate   │ Business DB        │ primary + read replicas
    ▼         ▼           │ (sharded by id)    │
 ┌─────────┐ ┌──────────┐ └─────────┬─────────┘
 │ Geo idx │ │ Business │           │ CDC / nightly job
 │ (Redis/ │ │ cache    │           ▼
 │ in-mem, │ │ (Redis)  │  ┌───────────────────┐
 │ replica-│ └──────────┘  │ Geo index builder  │──► updates geo index replicas
 │ ted)    │               └───────────────────┘
 └─────────┘
```

### Components
- **LBS (location-based service)**: stateless; receives `(lat, lng, radius, filters)`, queries the geo index for candidate IDs, computes distance, filters, ranks, hydrates top N from the business cache.
- **Geo index**: geohash table (in Redis or a read-replicated DB) or an in-memory quadtree inside each LBS server. **Replicated, not sharded** (it fits in memory).
- **Business service + DB**: source of truth; writes are rare; sharded by `business_id` because details are large.
- **Business cache**: `business_id → details`, very high hit rate.
- **Index builder**: applies business changes to the geo index (CDC stream for near-real-time, or a nightly rebuild).

### Why separate the geo index from business details?
The geo index is small and hot, queried for every search. Details are big and only needed for the top N results. Keeping the index lean means it fits in RAM on every replica.

---

## 8. Deep Dive #3: Ranking, Filtering, and Pagination

- **Category filter**: either separate geo indexes per top category (restaurants, gas, hotels), or store category bits with each index entry and filter candidates in memory.
- **Ranking**: sort by distance, or a blend: `score = w1 × rating + w2 × log(review_count) − w3 × distance + w4 × open_now + personalization`. Compute on the candidate set (hundreds to a few thousand); cheap.
- **Getting enough candidates**: in dense areas, 9 geohash-6 cells may hold 10 K businesses. Cap per-cell candidates by pre-sorting each cell's list by popularity, or use finer precision when the density is high.
- **Pagination**: compute the top ~200 once, cache `(query_hash → ranked IDs)` for a few minutes, page through it. Avoids recomputing and gives stable pages.

---

## 9. Deep Dive #4: Scaling Reads and Caching

- **Replicate the index** across many LBS/Redis replicas per region; ~20 K QPS is easy with a dozen replicas.
- **Region-local deployment**: users in Europe hit EU replicas; each region could hold only its own part of the world, though the whole world fits anyway.
- **Cache by cell, not by exact location**: two users 50 m apart have different `(lat, lng)` but the same geohash; cache key `(geohash_6, radius, category)` → candidate list. Then compute exact distances per user.
- **Sharding** only becomes necessary if the index stops fitting in memory or you add many more attributes. Then shard by **region** (geohash prefix / S2 cell range), not by business ID, so a query hits one or two shards. But beware hot shards (a whole city on one shard): shard by density, not by fixed regions.

---

## 10. End-to-End Flows

### 10.1 "Restaurants within 1 km"
1. Client sends `(37.7764, -122.4172, 1000, restaurant)`.
2. LBS picks precision 6 (cells ~1.2 × 0.6 km), computes `9q8yyk` + 8 neighbors.
3. Fetches IDs + coords from the geo index for those 9 cells (restaurant index) → 1,400 candidates.
4. Haversine distance → 620 within 1 km → rank by blended score → top 20.
5. Hydrate 20 IDs via business cache (multi-get) → respond in ~30 ms.

### 10.2 Owner adds a new business
1. `POST /businesses` → Business DB (primary).
2. CDC event → index builder computes geohash(es) and inserts into the geo index (or the nightly rebuild picks it up).
3. Cache warms on first read. New business visible within seconds-to-hours, per requirement.

---

## 11. Scaling and Failure Modes

| Failure / pressure | Mitigation |
|---|---|
| LBS replica down | Stateless; LB routes around it |
| Geo index replica lag | Acceptable (eventual consistency) |
| Quadtree rebuild at startup | Gradual rollout; health check only passes after build; or load a prebuilt snapshot |
| Dense area returns too many candidates | Finer precision, pre-sorted per-cell lists, candidate caps |
| Sparse area returns too few | Expand radius / coarser precision until N results |
| Business DB down | Reads served from cache and index; writes queued/retried |
| Hot region (New Year's Eve in Times Square) | Cell-level caching, more replicas in that region |

---

## 12. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Spatial index | Geohash (or quadtree) | Lat/lng B-tree indexes | 2D range query needs locality in one key/tree |
| Index distribution | Replicate full index | Shard | ~6 GB fits in RAM; replicas scale reads |
| Index freshness | CDC/nightly rebuild | Synchronous update on write | Writes are rare and next-day freshness is OK |
| Index content | IDs + coords only | Full business objects | Small and hot; hydrate top N from cache |
| Edge handling | Query cell + 8 neighbors | Single cell | Nearby points across cell boundaries |
| Pagination | Cached ranked list per query | Recompute per page | Stable, cheap pages |
| Production option | S2/H3, PostGIS, Elasticsearch geo | Custom | Mature libraries handle edge cases (poles, antimeridian) |

---

## 13. Interview Walkthrough (45 min)
1. **(5)** Requirements: search by radius, filters, sort; business updates next-day OK; scale.
2. **(5)** Estimates: ~6 K QPS avg; 200 M businesses → index ~6 GB fits in memory; writes negligible.
3. **(5)** API: `GET /search/nearby`, business CRUD.
4. **(15)** Spatial index: why naive lat/lng fails → geohash (precision, neighbors, edge cases) → quadtree (density-adaptive, memory, build) → compare; mention S2/H3.
5. **(10)** Architecture: LBS + geo index replicas + business DB/cache; index update path.
6. **(5)** Ranking, pagination, caching by cell, failures.

---

## 14. Practice Questions (with short answers)
1. **Why can't you just index lat and lng separately?** Each index alone matches a huge strip of the planet; the DB can't efficiently intersect them. You need a key where nearby points are close.
2. **What is a geohash?** A base32 string from interleaving binary subdivisions of longitude and latitude; longer prefix = smaller cell; shared prefix usually means nearby.
3. **Why include the 8 neighboring cells?** A user near a cell's edge has close businesses in adjacent cells, which may not share the prefix.
4. **When would you choose a quadtree over geohash?** When density varies a lot and you want leaves sized by density, or k-nearest queries; at the cost of a custom in-memory structure that's harder to update.
5. **Do you need to shard the geo index?** Not at 200 M businesses (~6 GB). Replicate. Shard by region only if it stops fitting in memory.
6. **How do you handle a dense area with 10 K candidates?** Finer cells, pre-sorted per-cell lists, candidate caps, and ranking on a bounded set.
7. **How do new businesses show up?** CDC from the business DB to the index builder (minutes) or a nightly rebuild, since freshness requirements are relaxed.
8. **How do you cache when every user's exact location differs?** Cache by `(cell, radius, category)`, then compute exact distances per user.
9. **What are S2 and H3?** Hierarchical cell systems: S2 maps the sphere to cube faces with a Hilbert curve (64-bit cell IDs); H3 uses hexagons with uniform neighbor distances.
10. **How is this different from Uber?** Businesses barely move (read-heavy, static index). Drivers move every few seconds (write-heavy, in-memory index updated constantly). See the ride-sharing guide.

---

## 15. References
- *System Design Interview Vol. 2* (Alex Xu & Sahn Lam), ch. 1 "Proximity Service".
- Geohash (Gustavo Niemeyer, 2008); Redis GEO commands (`GEOSEARCH`).
- Google S2 Geometry library documentation (s2geometry.io).
- Uber Engineering: "H3: Uber's Hexagonal Hierarchical Spatial Index".
- Finkel & Bentley, "Quad Trees: A Data Structure for Retrieval on Composite Keys" (1974).
- PostGIS documentation: GiST spatial indexes, `ST_DWithin`.
