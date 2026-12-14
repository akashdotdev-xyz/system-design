# Ride Sharing (Uber / Lyft) System Design (End-to-End)

> Goal: design the core of a ride-hailing app: riders request a ride, the system finds a nearby available driver, the driver accepts, both see each other live on a map, the trip happens, and the rider pays. Think Uber, Lyft, Grab, Ola.

---

## 0. Why this problem matters

The proximity service had static points (businesses). Here **millions of points move every few seconds**, and the system must:
- **Ingest a firehose of location updates** (hundreds of thousands per second) without a database melting.
- **Match** riders to drivers in real time, making sure a driver is never given two rides at once.
- **Track** a trip live on both phones.
- Handle a **state machine** (requested → matched → arriving → in progress → completed → paid) reliably across flaky mobile connections.
- Do it all **per city**, which is the natural shard key.

The single most important insight:

> **Driver locations are ephemeral, high-frequency, and only useful for seconds, so keep them in memory, not in a database.** Index them by geo cell (geohash/H3/S2) in an in-memory store sharded by city/region, overwriting the last position on each update. Matching queries nearby cells for available drivers, then **reserves one atomically** (a short-lived lock/lease) before offering the trip, so two riders can never get the same driver. Durable state (trips, payments) goes to a strongly consistent store; the location firehose goes to Kafka for analytics, never to the transactional DB.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | Rider sees nearby available drivers on the map and an **ETA + fare estimate**. |
| F2 | Rider **requests** a ride; system **matches** a nearby driver, who accepts or declines. |
| F3 | Drivers send their **location every ~4 s** while online. |
| F4 | During the trip, rider and driver see each other's **live location**. |
| F5 | Trip lifecycle: request, match, pickup, drop-off, cancel; **fare** computed at the end; payment charged. |
| F6 | **Surge pricing** when demand exceeds supply in an area. |
| F7 | Ratings, trip history. |

### 1.2 Out of scope (mention)
Routing/map engine internals (assume a routing service gives ETAs and routes), pooled rides (mention), fraud detection, driver onboarding, food delivery.

### 1.3 Non-functional
| Property | Target | Why |
|---|---|---|
| **Matching latency** | Offer a driver within a few seconds | Riders abandon slow apps. |
| **Consistency of assignment** | A driver is never assigned two trips; a trip never gets two drivers | Core correctness. |
| **Location freshness** | Positions ≤ ~5 s old | Stale positions → bad matches and ETAs. |
| **Availability** | Very high; degrade gracefully (e.g. no surge, simpler matching) rather than stop | Lost rides = lost revenue, stranded people. |
| **Durability** | Trips and payments are never lost | Money. |
| **Scale** | ~100 M rides/day peak globally, ~5 M concurrent online drivers | |

---

## 2. Back-of-the-envelope estimation
Assumptions: **5 M drivers online at peak**, location update every **4 s**; **20 M rides/day**.

| Metric | Value |
|---|---|
| Location updates | 5 M / 4 s = **1.25 M writes/s** |
| Update size | ~100 B (driver_id, lat, lng, heading, speed, ts, status) → **125 MB/s** ingest |
| Current-location state | 5 M × 100 B = **500 MB** → trivially fits in memory (sharded for throughput, not size) |
| Ride requests | 20 M / 86,400 ≈ **230/s** avg, ~1–2 K/s peak (New Year's Eve: much more in hot cities) |
| Location history | 1.25 M/s × 100 B × 86,400 ≈ **~10 TB/day** → data lake, not OLTP |
| Rider "nearby cars" polls | Riders with app open, refresh every ~5 s → tens of thousands of reads/s |

What the numbers tell you:
- **Writes dominate** (1.25 M/s), opposite of the proximity service. A disk-based DB that indexes every update is the wrong tool; an **in-memory geo index** where each update overwrites the previous one is the right one.
- **Ride requests are low volume** but need strong correctness (state machine, locking). Different stores for different needs.
- **The state is small**; the challenge is update throughput and fan-out to watching riders.

---

## 3. API Design

Driver app (persistent connection, WebSocket or gRPC stream):
```
→ location_update { driver_id, lat, lng, heading, speed, ts, status: available|on_trip|offline }
← trip_offer      { trip_id, pickup, dropoff, rider_rating, expires_in: 15s }
→ offer_response  { trip_id, accept: true|false }
→ trip_event      { trip_id, type: arrived|started|completed, ts, location }
```

Rider app:
```
POST /v1/estimates        { pickup, dropoff, product: "uberX" }   → { fare, surge, eta_pickup }
POST /v1/trips            { pickup, dropoff, product, estimate_id, payment_method_id }
                           Idempotency-Key: <uuid>
                           → 202 { trip_id, status: "matching" }
GET  /v1/trips/{id}       → status, driver, vehicle, eta
POST /v1/trips/{id}/cancel
WS   /v1/trips/{id}/live  ← driver_location, status changes
GET  /v1/drivers/nearby?lat=..&lng=..  → anonymized nearby cars for the map
```

The `estimate_id` locks the **quoted fare/surge** for a few minutes, so the rider pays what they saw.

---

## 4. Data Model

```
In-memory (Redis cluster / custom service, sharded by city/region)
  driver_loc:{driver_id}       → {lat, lng, heading, ts, status, cell}       TTL 30 s
  cell:{h3_res9_id}            → set of available driver_ids                (geo index)
  driver_lock:{driver_id}      → trip_id                                     TTL 20 s (offer lease)

Trips (strongly consistent, sharded by city or trip_id; Postgres/Spanner/Cassandra LWT)
  trip_id, rider_id, driver_id, status, product, pickup, dropoff,
  quoted_fare, surge_multiplier, requested_at, matched_at, started_at, completed_at,
  final_fare, route_polyline, version

Drivers / riders / vehicles     (SQL)
Payments                        (see payment system guide: ledger + idempotency)
Location history                (Kafka → data lake; per-trip GPS trace saved with the trip)
Surge                           surge:{cell}:{product} → multiplier, TTL 2–5 min
```

---

## 5. High-Level Architecture

```
 Driver app ── WS/gRPC ──►┌───────────────────┐
  (every 4 s)             │ Edge gateway      │ (connection mgmt, auth, region routing)
 Rider app ── HTTPS/WS ──►└───┬────────┬──────┘
                              │        │
             location updates │        │ trip requests / events
                              ▼        ▼
                ┌──────────────────┐  ┌──────────────────────┐
                │ Location service │  │ Trip service          │──► Trips DB
                │  update in-mem   │  │  state machine        │    (strong consistency)
                │  geo index       │  └──────┬───────────────┘
                └───┬──────────┬───┘         │ "find driver"
                    │          │             ▼
                    │          │      ┌──────────────────────┐
                    │          │      │ Matching / dispatch   │──► ETA / routing service
                    │          │      │  query nearby cells   │
                    │          └─────►│  rank, lock, offer    │
                    │  (geo index)    └──────┬───────────────┘
                    │                        │ offer via gateway → driver
                    ▼                        ▼
                 Kafka: driver-locations    Kafka: trip-events
                    │                        │
          ┌─────────┼──────────┐             ├──► Payment service (on complete)
          ▼         ▼          ▼             ├──► Notifications (SMS/push)
   Surge pricing  Live trip   Data lake      └──► Analytics, fraud, ETA models
   (supply/demand fan-out to
    per cell)     the rider
```

### Components
- **Edge gateway**: holds millions of long-lived driver connections (like the chat guide's WebSocket gateway). Routes each driver to the region that owns their city.
- **Location service**: validates updates (drop impossible jumps, old timestamps), updates the in-memory geo index, publishes to Kafka.
- **Trip service**: owns the trip state machine and durable trip records.
- **Matching (dispatch) service**: given a request, finds candidates, ranks by ETA, reserves one, offers, handles accept/decline/timeout.
- **ETA/routing service**: road-network travel times (much better than straight-line distance).
- **Surge service**: computes supply/demand per cell every minute or so.
- **Payment service**: charges after completion (idempotent; see the payment guide).

---

## 6. Deep Dive #1: Location Ingestion and the Geo Index

### 6.1 Update path
```
driver ─► gateway ─► location service (shard by city)
                     1. validate: ts newer than stored? speed plausible?
                     2. new_cell = h3(lat, lng, res=9)        (~0.1 km² hexagons)
                     3. if new_cell != old_cell and status == available:
                          SREM cell:{old} driver ; SADD cell:{new} driver
                     4. SET driver_loc:{id} {...} EX 30
                     5. if on_trip: publish to trip channel (rider live map)
                     6. async publish to Kafka (batched)
```
- **Overwrite, don't append**: only the latest position matters for matching.
- **TTL** on `driver_loc`: if a driver's app dies, they silently disappear from matching after 30 s.
- **Shard by city/region**: matching for San Francisco only needs SF drivers. Big cities get multiple shards (by cell ranges); see §9.
- **Why H3 hexagons (Uber's choice)?** All 6 neighbors are the same distance from the center (squares have 2 distances), which makes "ring k" searches and surge aggregation cleaner. Geohash or S2 work too.

### 6.2 Why not a database?
1.25 M writes/s, each changing an index entry, with data that's useless after 10 s. Durable writes and B-tree index maintenance are wasted work. If the in-memory store loses data, drivers re-send within 4 s, so **the state rebuilds itself**. This is the "derived data can be relaxed" pattern from the README.

### 6.3 Mobile reality
- GPS is noisy: snap to roads (map matching) using a Kalman filter / HMM before using positions for billing or display.
- Batch updates on bad networks; send the latest one first.
- Reduce frequency when the driver is stationary, increase when on a trip.

---

## 7. Deep Dive #2: Matching (Dispatch)

### 7.1 Basic algorithm
```
on ride_request(trip):
  cells = h3.k_ring(pickup_cell, k=1..3)           # expand rings until enough candidates
  candidates = union(SMEMBERS cell:{c} for c in cells), filter status=available, product matches
  ranked = sort by ETA(candidate → pickup) via routing service (batch call), then rating, acceptance rate
  for driver in ranked[:N]:
      if lock(driver, trip_id, ttl=20s):           # SET driver_lock:{id} trip_id NX EX 20
          send offer; wait up to 15 s
          if accepted: commit assignment; return
          else: unlock(driver); continue
  no driver → widen radius / notify rider "no cars available"
```

### 7.2 Never double-assign a driver
Two concurrent requests could pick the same nearest driver. Solutions:
- **Atomic lock/lease** on the driver (`SET NX EX`) before offering. Only one trip can hold it. TTL ensures a crashed matcher doesn't hold the driver forever.
- **Single writer per region**: run matching for a city on one leader (or one partition per cell range), so decisions are serialized. Uber's dispatch (DISCO) uses consistent hashing (Ringpop) to route each geo area's work to an owner node.
- **Commit in the trip DB** with a conditional update: `UPDATE trips SET driver_id=?, status='MATCHED' WHERE trip_id=? AND status='MATCHING'` and mark the driver `on_trip`. If either fails, release and retry.

### 7.3 Greedy vs batched matching
- **Greedy**: match each request immediately to its best driver. Simple, low latency, but globally suboptimal (gives a driver to rider A when rider B was a much better fit).
- **Batched**: collect requests for ~1–2 s per area and solve an **assignment problem** (bipartite matching minimizing total ETA). Better global efficiency; adds small latency. Uber and Lyft both moved toward batched matching.
- Also consider drivers **about to finish a trip** nearby ("forward dispatch"), who may be closer in time than idle drivers further away.

### 7.4 Offer timeouts and declines
- Driver has ~15 s; timeout = decline. Lock TTL slightly longer than the offer window.
- Track acceptance rates; repeated declines → lower ranking.
- The rider sees "finding your driver" throughout; the trip state stays `MATCHING`.

---

## 8. Deep Dive #3: Trip State Machine and Reliability

```
REQUESTED → MATCHING → DRIVER_ASSIGNED → DRIVER_ARRIVED → IN_PROGRESS → COMPLETED → PAID
     │          │             │                 │
     └──────────┴─────────────┴─────────────────┴──► CANCELLED (by rider/driver/system)
```
- Every transition is a **conditional write** (`WHERE status = expected AND version = v`), so duplicate or out-of-order events (mobile retries!) are harmless.
- Every client action carries an **idempotency key** (request ride, cancel, complete).
- Each transition emits a `trip-event` to Kafka (outbox pattern) → payment, notifications, analytics.
- **Mobile disconnects** are normal: the driver app queues events locally (e.g. "completed at 10:42 at location X") and replays when back online; the server accepts the event with the client timestamp if the transition is valid.
- **Fare** = base + per-km × distance + per-min × time, × surge (from the locked estimate). Distance comes from the map-matched GPS trace, not straight line.
- **Payment** happens after `COMPLETED`, asynchronously; failures retry; the trip is still completed for the driver.

---

## 9. Deep Dive #4: Geo-Sharding and Hotspots

- **Partition by geography**: each city/region is served by its own shard (or cell) of location + matching services. Requests are routed by the pickup location. This also helps data residency and limits blast radius (an outage in one region doesn't affect others).
- **Big cities**: split into multiple shards by H3 cell ranges (consistent hashing on cell IDs). Matching near a boundary queries neighboring shards too (scatter-gather to 2–3 shards).
- **Hotspots**: an airport or stadium after a concert concentrates thousands of drivers and riders in a few cells. Mitigations: dedicated queues for airports (FIFO driver queues are the real-world solution), finer sharding of hot cells, batched matching.
- **Region failover**: Uber runs active-active across data centers. Trip state replicated; if a region dies, phones reconnect to another region, which restores trip state from the replicated DB and **from the phones themselves** (the driver app keeps a copy of the active trip state and can re-upload it).

---

## 10. Deep Dive #5: Surge Pricing and ETA

### 10.1 Surge
- Every ~1–2 min per cell (or cluster of cells): `demand = open requests + app opens`, `supply = available drivers` (from Kafka streams).
- `multiplier = f(demand / supply)`, smoothed over time and across neighboring cells to avoid flicker.
- Stored in Redis with a short TTL; read by the estimate API. The **quoted** price is locked in the estimate so the rider isn't surprised.
- Degrade gracefully: if the surge service is down, use 1.0× or the last known value.

### 10.2 ETA
- Straight-line distance is misleading (rivers, one-way streets). A **routing engine** on a road graph (contraction hierarchies) plus **live traffic** from aggregated driver speeds per road segment, plus ML correction.
- Matching needs ETAs for many candidates at once → batched "many-to-one" ETA queries.

---

## 11. Deep Dive #6: Live Tracking During a Trip

- Once matched, the rider app subscribes to `trip:{id}` (WebSocket).
- The location service, on each update of an `on_trip` driver, publishes to that trip's channel (Redis pub/sub or the gateway's routing layer). This is 1-to-1 fan-out, tiny.
- Client-side **interpolation/animation** between updates makes the car move smoothly despite 4 s gaps.
- "Nearby cars" on the rider's map before requesting: served from the geo index (sampled, slightly delayed, positions jittered for driver privacy), refreshed every few seconds, cached per cell.

---

## 12. End-to-End Flow: requesting a ride

1. Rider opens app → `GET /drivers/nearby` (cell-cached) shows cars; `POST /estimates` → fare $18, surge 1.2×, pickup ETA 4 min, `estimate_id`.
2. Rider taps Request → `POST /trips` (idempotency key) → trip `REQUESTED` → `MATCHING`; 202.
3. Matching (SF shard): k-ring around pickup → 37 available drivers → batch ETA → top 5 ranked.
4. `SET driver_lock:d42 trip_1 NX EX 20` succeeds → offer sent over d42's WebSocket.
5. Driver accepts within 8 s → conditional update trip `MATCHING → DRIVER_ASSIGNED`, driver status `on_trip`, removed from available cells → event to Kafka → rider push "Your driver is on the way".
6. Rider's live channel shows d42 approaching every 4 s; driver taps "arrived", then "start trip".
7. At drop-off: "complete" → fare computed from GPS trace and locked surge → `COMPLETED` → payment service charges idempotently → `PAID` → receipt email (notification system).
8. Driver status back to `available`; next location update puts them back in the cell index.

---

## 13. Scaling and Failure Modes

| Failure / pressure | Mitigation |
|---|---|
| Location store node dies | Replicas; or simply rebuild from the next round of updates (4 s) |
| Matcher crashes after locking a driver | Lock TTL expires; trip goes back to MATCHING (idempotent retry) |
| Driver accepts but the ack is lost | Driver app retries with the same trip_id; conditional update makes it idempotent |
| Two requests race for one driver | `SET NX` lock + conditional DB update |
| Phone offline mid-trip | Local event queue, replay with timestamps; server validates transitions |
| Region outage | Active-active; phones reconnect elsewhere; trip state from DB replication + phone backup |
| Hot cells (airport, concert) | FIFO queues, finer shards, batched matching |
| Kafka lag | Matching doesn't depend on it; only analytics/surge become slightly stale |
| Surge/ETA service down | Fallbacks: 1.0× surge, straight-line ETA × factor |

---

## 14. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Driver location store | In-memory geo index with TTL, overwrite | Database with spatial index | 1.25 M writes/s of ephemeral data |
| Geo cells | H3 hexagons (or S2/geohash) | Lat/lng ranges | Uniform neighbors, cell-level aggregation |
| Partitioning | By city/region, then cell ranges | By driver ID | Matching is local; isolation per region |
| Preventing double assignment | Lease lock on driver + conditional trip update | Hope / last-writer-wins | Core correctness |
| Matching | Batched assignment every ~1–2 s | Greedy nearest | Better global ETA, small latency cost |
| Trip state | Strongly consistent DB, conditional transitions | Eventually consistent store | Money and assignment correctness |
| Location history | Kafka → data lake | OLTP DB | Huge volume, analytics only |
| Surge | Periodic per-cell computation, smoothed, quote locked | Real-time per request | Stable prices, cheap reads |

---

## 15. Interview Walkthrough (45 min)
1. **(5)** Requirements: request/match/track/pay, surge; scale; correctness of assignment.
2. **(5)** Estimates: 1.25 M location writes/s vs ~1 K ride requests/s → two very different paths.
3. **(5)** APIs: driver stream (location, offers), rider REST + live channel; estimates with locked price.
4. **(10)** Architecture: gateway, location service + in-memory geo index, matching, trip service, Kafka consumers (surge, payments, analytics).
5. **(15)** Deep dives: location ingestion and cells; matching with locks and batched assignment; trip state machine and idempotency; geo-sharding and hotspots.
6. **(5)** Failures: region outage, lost acks, crashed matcher; surge and ETA fallbacks.

---

## 16. Practice Questions (with short answers)
1. **Why not store driver locations in Postgres with PostGIS?** 1.25 M updates/s of data that's stale in seconds; index maintenance and durable writes are wasted. Use an in-memory geo index with overwrite and TTL.
2. **How do you find nearby drivers?** Compute the pickup's H3/geohash cell, look up available drivers in it and its rings, then rank by road ETA.
3. **How do you prevent two riders from getting the same driver?** Atomic lease (`SET NX EX`) on the driver before offering, single owner per area, and a conditional trip-state update on accept.
4. **What happens if the matcher crashes after locking a driver?** The lock's TTL expires, the driver becomes available, and the trip's matching step is retried.
5. **Greedy vs batched matching?** Greedy is simplest and fastest; batching requests for 1–2 s and solving an assignment problem lowers total pickup time across all riders.
6. **How do you shard?** By geography: city/region, then cell ranges within big cities; queries near boundaries touch neighbor shards.
7. **How does surge work?** Periodically compute demand/supply per cell from event streams, smooth it, store with TTL; the estimate locks the multiplier for the rider.
8. **The driver's phone loses signal during the trip. What happens?** The app queues events and GPS points locally and replays them; transitions are idempotent and validated; the fare uses the reconstructed trace.
9. **How does the rider see the car moving smoothly?** The rider subscribes to the trip channel; each driver update is forwarded; the client interpolates between updates.
10. **What's different from the proximity service?** Points move constantly (write-heavy, ephemeral, in memory) and matching needs exclusive reservation; businesses are static (read-heavy, replicated index).

---

## 17. References
- Uber Engineering: "H3: Uber's Hexagonal Hierarchical Spatial Index", "Ringpop" (consistent hashing for dispatch), "Uber's Real-Time Push Platform", "How Uber's Dynamic Pricing works".
- Uber talk: "Scaling Uber's Real-time Market Platform" (Matt Ranney, 2015) on DISCO dispatch.
- Lyft Engineering: "Matchmaking in Lyft Line" series.
- *System Design Interview Vol. 2*, ch. 2 "Nearby Friends" and ch. 3 "Google Maps" (location updates, ETA).
- Newson & Krumm, "Hidden Markov Map Matching Through Noise and Sparseness" (2009).
