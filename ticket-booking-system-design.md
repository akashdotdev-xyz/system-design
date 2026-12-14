# Ticket Booking (Ticketmaster) System Design (End-to-End)

> Goal: design a system where users browse events, pick seats, hold them for a few minutes, pay, and get tickets, including surviving a **Taylor Swift on-sale** where millions of people arrive in the same minute for 50,000 seats. Think Ticketmaster, BookMyShow, Eventbrite, airline/hotel booking.

---

## 0. Why this problem matters

Most earlier systems were about throughput. This one is about **contention and correctness**:
- **Many users compete for the same scarce items** (seats). Two people must never end up with the same seat.
- **Bookings are multi-step** (select → hold → pay → confirm) and users abandon midway, so held seats must be released automatically.
- **Traffic is extremely spiky**: 99% of the time it's quiet; during a hot on-sale, demand exceeds supply by 100×–1,000×.
- **Payments involve an external system**, so the booking must handle "payment succeeded but our server crashed".

The single most important insight:

> **Make seat reservation a short, atomic, conditional write on a strongly consistent store, and protect it with admission control.** A seat moves `AVAILABLE → HELD(user, expires_at) → BOOKED` only via compare-and-set (`UPDATE ... WHERE status = 'AVAILABLE'`, or a Redis `SET NX EX` hold), so double-booking is impossible no matter how many requests race. Holds have a TTL so abandoned carts free seats automatically. And because no database can absorb millions of simultaneous buyers, a **virtual waiting room** admits users at the rate the booking system can handle; everything else (event pages, seat maps) is served from caches.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | Browse/search events (by city, date, performer). |
| F2 | View an event's **seat map** with availability (reserved seating) or ticket tiers (general admission). |
| F3 | **Select seats and hold them** for a limited time (e.g. 10 min) while the user pays. |
| F4 | **Pay** and receive tickets (QR codes); confirmation email. |
| F5 | Holds expire automatically if not paid. |
| F6 | **Waiting room / queue** for high-demand on-sales. |
| F7 | Per-user ticket limits (e.g. max 4 per event); anti-bot measures. |

### 1.2 Out of scope (mention)
Resale/secondary market, dynamic pricing internals, venue management tools, refunds/cancellations flow (mention), fraud ML.

### 1.3 Non-functional
| Property | Target | Why |
|---|---|---|
| **Correctness** | **No double booking, ever** | The core business invariant. |
| **Consistency** | Strong for seat inventory; eventual OK for browse/search and seat-map display | Users tolerate "that seat was just taken"; they don't tolerate two tickets for one seat. |
| **Availability** | High for browse; booking can queue users but must not crash | |
| **Latency** | Hold/confirm in < 1 s after admission | |
| **Scale** | Normal: ~thousands of bookings/min. Hot on-sale: **millions of users in minutes** for ~50–100 K seats | |
| **Fairness** | First come, first served (roughly), bots held back | Reputation and regulation. |

---

## 2. Back-of-the-envelope estimation

Normal day:
| Metric | Value |
|---|---|
| Events listed | ~1 M/year; ~10 K active on-sales at a time |
| Bookings/day | ~**500 K** → ~6/s avg |
| Browse traffic | ~100× bookings → ~600 req/s avg |

Hot on-sale (stadium tour date):
| Metric | Value |
|---|---|
| Seats | **60 K** |
| Users trying | **2–10 M** within the first minutes (plus bots) |
| Naive request rate | 5 M users × (page + seat map + several hold attempts) in 5 min → **~100 K+ req/s** for one event |
| Max useful booking throughput | 60 K seats / ~30 min ≈ **~35 holds/s** average actually succeeding |

What the numbers tell you:
- **Demand massively exceeds supply.** Letting 5 M users hit the inventory DB is pointless: 99% will fail anyway, and they'll take the system down. **Admission control (waiting room) is the core of the design for hot events.**
- Normal booking volume is tiny; a single well-indexed relational DB per region handles it.
- **The seat map read path** (everyone looking at availability) is heavier than writes, but it can be eventually consistent and cached.

---

## 3. API Design

```
GET  /v1/events?city=..&date=..&q=..                       (search; cached / search index)
GET  /v1/events/{event_id}                                   (details; CDN-cached)
GET  /v1/events/{event_id}/seatmap                           (layout: static, CDN)
GET  /v1/events/{event_id}/availability                      (seat statuses; cached ~1-2 s)

POST /v1/events/{event_id}/holds                              Idempotency-Key: ...
     { "seat_ids": ["A-12-5","A-12-6"] }        or { "tier": "GA", "quantity": 2 }
     Authorization + queue access token (for protected on-sales)
→ 201 { "hold_id": "h_81", "expires_at": "...+10m", "total": 240.00 }
→ 409 { "unavailable": ["A-12-6"] }

DELETE /v1/holds/{hold_id}                                    (release early)

POST /v1/bookings                                              Idempotency-Key: ...
     { "hold_id": "h_81", "payment_method_id": "pm_..." }
→ 200 { "booking_id": "b_19", "status": "CONFIRMED", "tickets": [...] }
→ 410 hold expired

GET  /v1/bookings/{id}

# Waiting room
POST /v1/queue/{event_id}/join            → { "queue_token": "...", "position": 48211 }
GET  /v1/queue/{event_id}/status?token=   → { "position": 1022, "eta_s": 240 } | { "access_token": "..." }
```

---

## 4. Data Model

```
venues        (venue_id, name, city, layout_json)
events        (event_id, venue_id, performer, starts_at, on_sale_at, status, protected: bool)
seats         (event_id, seat_id, section, row, number, price_tier, status, hold_id, booking_id, version)
              PK (event_id, seat_id)
              status ∈ AVAILABLE | HELD | BOOKED
              hold_expires_at
ga_inventory  (event_id, tier, total, sold, held)                ← general admission counters
holds         (hold_id, event_id, user_id, seat_ids[], expires_at, status: ACTIVE|CONVERTED|EXPIRED|RELEASED)
bookings      (booking_id, hold_id UNIQUE, user_id, event_id, seat_ids[], amount, payment_id,
               status: PENDING_PAYMENT|CONFIRMED|FAILED|REFUNDED, created_at)
tickets       (ticket_id, booking_id, seat_id, qr_secret, status)
user_limits   (event_id, user_id, tickets_count)               ← per-user cap
```

Store: **relational DB (Postgres/MySQL)** for inventory, holds, and bookings: we need transactions, row-level locks/conditional updates, and unique constraints. Shard by `event_id` if needed (all seats of one event on one shard keeps transactions local). Event catalog → search index (Elasticsearch) + cache.

---

## 5. High-Level Architecture

```
 Users ──► CDN (event pages, static seat map, JS) 
   │
   ├──► Waiting room service (hot events only) ──► issues signed access tokens at a controlled rate
   │        (queue in Redis sorted set / DynamoDB; position by arrival time + randomization)
   ▼
 API gateway (auth, rate limits, bot detection, validates access token for protected events)
   │
   ├──► Event/search service ──► Search index, catalog DB (read replicas), cache
   │
   ├──► Availability service ──► seat status cache (Redis bitmap/hash per event), updated by events
   │
   └──► Booking service ──────► Inventory DB (strongly consistent, sharded by event_id)
              │                       ▲
              │ create payment intent │ confirm (conditional updates)
              ▼                       │
         Payment service ──► PSP (Stripe/Adyen) ──webhook──┘
              │
              └──► Kafka: booking-events ──► ticket issuance, email/notifications, analytics

 Hold expiry worker: releases holds where expires_at < now (or Redis TTL + DB sweeper)
```

### Components
- **Waiting room**: keeps the booking path below its capacity during on-sales (§7).
- **Availability service**: answers "which seats are free?" from a cache, refreshed from inventory changes; eventually consistent.
- **Booking service**: creates holds and converts them into bookings with atomic conditional writes.
- **Payment service**: wraps the payment provider with idempotency (see the payment system guide).
- **Expiry worker**: frees seats from expired holds.

---

## 6. Deep Dive #1: Preventing Double Booking

### 6.1 The race
```
User A: SELECT status FROM seats WHERE seat='A-12-5'  → AVAILABLE
User B: SELECT status FROM seats WHERE seat='A-12-5'  → AVAILABLE
User A: UPDATE seats SET status='HELD' ...             ✓
User B: UPDATE seats SET status='HELD' ...             ✓   ← double hold!
```
Read-then-write without protection is the classic bug.

### 6.2 Options
| Approach | How | Pros | Cons |
|---|---|---|---|
| **Conditional update (optimistic)** | `UPDATE seats SET status='HELD', hold_id=?, hold_expires_at=now()+10m WHERE event_id=? AND seat_id IN (...) AND (status='AVAILABLE' OR (status='HELD' AND hold_expires_at < now()))` → check affected rows = requested count, else rollback | Simple, no lock waits, atomic | Under heavy contention, many requests fail (that's fine: the seat is gone) |
| **Pessimistic lock** | `SELECT ... FOR UPDATE` on the seat rows in a transaction, then update | Clear semantics | Lock waits pile up under contention; must lock in consistent order (sorted seat_ids) to avoid deadlocks |
| **Version column (OCC)** | `UPDATE ... WHERE version = :v` | Generic | Same as conditional update |
| **Distributed lock in Redis** | `SET seat:{event}:{seat} hold_id NX EX 600` per seat | Very fast, TTL = auto-expiry | Redis isn't the source of truth; must still write DB; failover can lose locks (need DB constraint as backstop) |
| **Single-writer per event** | All holds for an event go through one partition (Kafka partition / actor) that applies them serially in memory | No contention inside; very high throughput | More complex; needs durable state + failover |

**Recommended answer**: the **conditional update in one DB transaction** as the source of truth (it's the simplest correct solution), optionally fronted by a **Redis hold** to quickly reject requests for seats that are obviously taken, and **admission control** so the DB never sees more contention than it can handle. Mention the single-writer design for extreme scale.

Multi-seat holds must be **all-or-nothing**: hold seats A-12-5 and A-12-6 together or neither (one transaction; rollback if fewer rows updated).

### 6.3 General admission (no specific seats)
Use a counter with a check: `UPDATE ga_inventory SET held = held + :q WHERE event_id=? AND tier=? AND sold + held + :q <= total`. For extreme contention, split inventory into **N sub-buckets** (like sharded counters) and pick a random bucket.

---

## 7. Deep Dive #2: Hot On-sales and the Virtual Waiting Room

### 7.1 Why
Without it: millions of requests hit the booking service, the DB melts, everyone gets errors, bots win because they retry fastest. With it: the system serves the people it admits at full speed, and everyone else waits with a visible position.

### 7.2 How
```
 Users arrive (before on-sale) ──► waiting room page (static, CDN, tiny)
   join → assigned a random position among those who arrived before T0 (fair "lottery" for early arrivals)
          then FIFO for later arrivals
   position stored in Redis sorted set (score = position)
 Admission controller: every second, admit K users, where K = what the booking path can handle
   (target active shoppers ≈ seats remaining × factor; e.g. keep 5,000 active sessions)
   → issues signed access token (JWT: event_id, user_id, expires in 15 min)
 Client polls status every ~10-30 s (cacheable, cheap) or receives push
 Booking API: requires a valid access token for protected events; one token = one active session
```
- **The waiting room must be cheaper than the thing it protects**: static pages via CDN, status checks served from Redis or even computed client-side from a signed "your number" vs a published "now serving" counter.
- **Dynamic admission rate**: watch booking latency/error rate and active sessions; admit more when shoppers finish or abandon.
- **Stop admitting when inventory runs out**; tell remaining users "sold out" rather than leaving them queued.
- Ticketmaster calls theirs **Smart Queue**; Cloudflare/Queue-it sell this as a product.

### 7.3 Bots and fairness
- **Verified fan / presale registration**: pre-register users, invite only verified accounts (with codes) to the on-sale.
- CAPTCHA at queue join, device fingerprinting, rate limits per account/IP/card, per-user ticket limits enforced in the DB (`user_limits` with a conditional increment).
- Randomize position among users who arrived before on-sale start, so refreshing at exactly T0 isn't an advantage.

---

## 8. Deep Dive #3: Holds and Expiry

- On hold: seat rows → `HELD` with `hold_expires_at`; a `holds` row with `expires_at`.
- **Expiry options**:
  - **Lazy**: treat `HELD` with `hold_expires_at < now()` as available in the conditional update (§6.2). Correct even if the sweeper is late.
  - **Sweeper**: a periodic job (`WHERE status='HELD' AND hold_expires_at < now()`) resets seats to AVAILABLE and marks holds EXPIRED, updating the availability cache. Or Redis keyspace notifications / a delay queue.
  - Use both: lazy for correctness, sweeper for clean state and accurate seat maps.
- The hold timer is shown to the user; extending it is usually not allowed (fairness).
- **Grace at payment time**: if payment started before expiry, let it finish (mark hold `PAYING` so the sweeper skips it), within a bound.

---

## 9. Deep Dive #4: Booking and Payment

Payment is external and can fail ambiguously, so the confirm step is a small saga:

```
1. POST /bookings (idempotency key, hold_id)
2. Verify hold ACTIVE, owned by user, not expired → mark hold PAYING
3. Insert booking (status=PENDING_PAYMENT, UNIQUE(hold_id))           ← duplicate submit → same booking
4. Create payment intent with PSP using idempotency key = booking_id
5a. Payment succeeded → one DB transaction:
       seats: HELD(hold_id) → BOOKED(booking_id)  (conditional on hold_id)
       booking → CONFIRMED; hold → CONVERTED; user_limits += n
    → emit BookingConfirmed (outbox) → issue tickets, send email
5b. Payment declined → booking FAILED; hold back to ACTIVE (user can retry) until expiry
5c. Unknown (timeout) → leave PENDING; reconcile via PSP webhook / polling (never re-charge
    blindly: same idempotency key makes a retry safe)
```

Edge case: **payment succeeds but the hold already expired and the seat was resold**. Prevent it with the `PAYING` state (sweeper skips it); if it still happens (bug, very long PSP delay), detect it during confirmation (conditional update fails) and **automatically refund**. Always have a compensating action.

Some systems **authorize** the card at hold time and **capture** at confirmation, so failure is cheap.

---

## 10. Deep Dive #5: Seat Map Availability at Scale

- The **layout** (sections, rows, coordinates) is static → CDN.
- **Statuses** change constantly during an on-sale. Serve them from a cache:
  - Redis per event: a **bitmap** (1 bit per seat: available or not) → 60 K seats = 7.5 KB, perfect to ship to clients.
  - Updated by inventory change events (CDC/outbox) or written by the booking service after each commit.
  - Clients poll every 1–3 s or get pushes over SSE/WebSocket (diffs).
- It's **eventually consistent by design**: the seat map may show a seat as free that was just taken; the hold request is the real check, and the UI handles the 409 gracefully ("someone just grabbed that seat") and suggests alternatives.
- **Best-available** selection: the server picks the best block of N adjacent free seats (reduces contention on popular seats compared to everyone clicking the same front-row seat).

---

## 11. End-to-End Flows

### 11.1 Normal booking
1. User opens the event page (CDN) and seat map (layout CDN + statuses from cache).
2. Selects 2 seats → `POST /holds` → conditional update succeeds for both → hold `h_81`, expires in 10 min.
3. Enters card → `POST /bookings` → payment intent succeeds → seats BOOKED, booking CONFIRMED in one transaction.
4. Outbox → Kafka → ticket service generates QR codes → email/push.

### 11.2 Hot on-sale
1. 2 M users open the on-sale page 30 min early → static waiting room via CDN; they join the queue at T0 and get randomized positions.
2. Admission controller admits ~500 users/s initially; monitors booking latency.
3. Admitted user gets an access token → seat map → hold → pay.
4. 30 % of holds expire unpaid → seats return to inventory → availability cache updates → admitted users grab them.
5. Inventory hits zero → queue shows "sold out" to remaining users; admission stops.

---

## 12. Scaling and Failure Modes

| Failure / pressure | Mitigation |
|---|---|
| Thundering herd at on-sale | Waiting room; CDN for everything static; pre-warm caches; scale out before T0 |
| DB hot rows (same popular seats) | Conditional updates fail fast (no lock waits); best-available assignment spreads demand |
| Booking service crash mid-payment | Idempotency keys; PENDING booking reconciled from PSP webhook |
| Payment provider slow/down | Holds paused/extended for PAYING; secondary PSP; clear messaging |
| Hold sweeper behind | Lazy expiry in conditional update keeps correctness |
| Redis (hold cache) failover loses keys | DB conditional update is the real guard; Redis only an optimization |
| Availability cache stale | Acceptable; hold request is authoritative |
| Bots | Verified fan, CAPTCHA, rate limits, per-user limits, queue randomization |
| Region failure | Inventory DB with synchronous replica / multi-AZ; on-sales pinned to one primary region per event |

---

## 13. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Inventory store | Relational DB with conditional updates | Eventually consistent NoSQL | Double booking must be impossible |
| Concurrency control | Optimistic conditional update (all-or-nothing) | Pessimistic `FOR UPDATE` | No lock waits; contention just fails fast |
| Fast rejection | Optional Redis `SET NX` per seat | DB only | Offload obvious conflicts; DB remains authoritative |
| Hold expiry | TTL + lazy check + sweeper | Sweeper only | Correct even if the sweeper lags |
| Hot on-sales | Virtual waiting room with controlled admission | Autoscale everything | Demand is 100× supply; DB can't scale to that, and there's no point |
| Seat map | Cached bitmap, eventually consistent | Read inventory DB | Read volume; staleness is harmless |
| Payment | Saga with idempotency, compensating refund | 2PC with PSP | External system; 2PC impossible |
| Seat choice | Offer best-available | Only manual picking | Spreads contention, faster checkout |

---

## 14. Interview Walkthrough (45 min)
1. **(5)** Requirements: reserved vs GA seating, hold duration, payment, hot on-sales, fairness. Emphasize "no double booking".
2. **(5)** Estimates: normal volume is small; on-sale demand ≫ supply → admission control.
3. **(5)** APIs: search/event/seat map; hold; book; queue.
4. **(10)** Data model + architecture: inventory DB (seats with status), holds, bookings; booking service, availability cache, waiting room, payment, expiry worker.
5. **(15)** Deep dives: race condition and conditional updates/locks; holds and expiry; payment saga and edge cases; waiting room design and bots.
6. **(5)** Failures and scaling.

---

## 15. Practice Questions (with short answers)
1. **How do you prevent two users from booking the same seat?** Atomic conditional update `WHERE status='AVAILABLE'` (all-or-nothing in one transaction), checking affected rows; the DB is the single source of truth.
2. **Optimistic or pessimistic locking?** Optimistic conditional updates: under contention most attempts should fail quickly anyway, and you avoid lock waits and deadlocks.
3. **How do holds expire?** Each hold has `expires_at`; the conditional update treats expired holds as available, and a sweeper cleans up and updates the seat-map cache.
4. **Why a waiting room instead of autoscaling?** Demand exceeds supply by orders of magnitude; inventory is a single hot dataset that can't scale linearly; admitting users at a controlled rate gives a better experience and fairness.
5. **Payment succeeded but the server crashed before confirming. What now?** The booking is PENDING with an idempotency key; the PSP webhook or reconciliation job finds the successful payment and completes the confirmation idempotently.
6. **Payment succeeded but the seat was given to someone else. What now?** Prevent it with a PAYING state; if it happens anyway, detect the failed conditional update and automatically refund.
7. **How do you show seat availability to 1 M viewers?** Static layout on CDN + per-event bitmap of statuses in a cache, pushed/polled every few seconds; holds are the authoritative check.
8. **How do you stop bots?** Verified pre-registration, CAPTCHA at queue entry, randomized queue positions, rate limits, per-user/card limits enforced in the DB.
9. **How do you handle general admission?** A counter per tier with a conditional increment; shard the counter into buckets for extreme contention.
10. **Would Redis locks alone be enough?** No: Redis failover can lose locks. Use them as a fast pre-check, but keep the DB conditional update as the real guarantee.

---

## 16. References
- Ticketmaster Engineering / talks on Smart Queue and Verified Fan.
- Queue-it and Cloudflare Waiting Room documentation (virtual waiting room design).
- Martin Kleppmann, *Designing Data-Intensive Applications*, ch. 7 (transactions, write skew, locking).
- Martin Kleppmann, "How to do distributed locking" (2016): why Redis locks need fencing.
- Stripe docs: idempotent requests, PaymentIntents, webhooks.
- Hello Interview: "Design Ticketmaster" write-up.
