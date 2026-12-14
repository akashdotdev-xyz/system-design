# Notification System Design (End-to-End)

> Goal: design a platform that lets any internal service notify users over **push (iOS/Android), SMS, email, and in-app**, with templates, user preferences, scheduling, bulk campaigns, retries, deduplication, and delivery tracking. Think the shared notification platform behind Uber, LinkedIn, Netflix, or Amazon.

---

## 0. Why this problem matters

Earlier problems built a lot of the parts: queues to take slow work off the hot path (news feed fan-out), rate limiting (rate limiter), push to offline devices (chat). The notification system puts them together and adds new problems:
- **Third-party providers you don't control** (APNs, FCM, Twilio, SES/SendGrid): they are slow, rate-limited, sometimes down, and only **at-least-once**.
- **Multi-channel routing**: one business event may become a push, an email, and an inbox entry, or nothing at all.
- **Deciding whether to send matters as much as sending**: preferences, opt-outs, quiet hours, frequency caps, dedupe, aggregation.
- **Very different priorities on the same pipe**: a login OTP must not wait behind a 100 M-user marketing blast.
- **Money and law**: SMS costs real money per message; email/SMS have legal rules (CAN-SPAM, TCPA, GDPR).

The single most important insight:

> **A notification platform is a pipeline of durable queues, and every stage is idempotent and keyed by `notification_id`.** Persist the intent before acknowledging the caller; decide (preferences, dedupe, caps) before rendering; then hand off to **channel- and priority-isolated** queues so a slow provider or a huge campaign can't delay critical messages. Because providers are at-least-once and can fail after accepting, **exactly-once is impossible**: aim for at-least-once delivery with layered dedupe so duplicates are rare and harmless.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | **Send API** for internal services: "notify user X about event E" (single or batch). |
| F2 | **Channels**: mobile push (APNs/FCM), SMS, email, in-app inbox (+ real-time badge). Webhooks optional. |
| F3 | **Templates** with variables, per-channel variants, and **localization**. |
| F4 | **User preferences**: opt in/out per category × channel, global unsubscribe, quiet hours. |
| F5 | **Priorities**: critical/transactional (OTP, security alert, payment) vs normal (social) vs bulk (marketing). |
| F6 | **Scheduling**: send at a time, or "9 AM in the user's local time". |
| F7 | **Bulk campaigns** to a segment (millions of users), with throttling and a kill switch. |
| F8 | **Delivery tracking**: sent / delivered / opened / clicked / bounced / failed, queryable per notification. |
| F9 | **Dedupe & frequency capping**: don't send the same thing twice; don't spam. |
| F10 | **Aggregation / digests**: "Alice and 12 others liked your post" instead of 13 pushes. |

### 1.2 Out of scope (mention)
Deciding *what* content is relevant (ML ranking of notifications: mention LinkedIn's ATC), the segment builder UI, A/B testing framework internals, the WebSocket gateway itself (covered in the chat guide).

### 1.3 Non-functional
| Property | Target | Why |
|---|---|---|
| **Reliability** | No accepted notification silently lost | A lost OTP or fraud alert is a support ticket or worse. |
| **Latency (critical)** | p99 < 2–5 s from API call to provider handoff | OTPs, 2FA, ride arrival. |
| **Latency (bulk)** | Minutes to hours is fine | Marketing can be throttled. |
| **Duplicates** | Rare; harmless when they happen | Duplicate pushes annoy; duplicate SMS cost money. |
| **Availability** | High for the send API; degrade per channel | One provider outage shouldn't stop all channels. |
| **Scale** | Billions/day; bursts of 10× during campaigns or incidents | |
| **Compliance** | Honor opt-outs immediately; audit trail | Legal requirements; fines are per message. |

> Contrast with chat: there the message *is* the product and must never be lost. Here, a critical notification must not be lost, but a marketing push that arrives late or never is acceptable. **Treat different priorities differently** instead of building one pipeline with the strictest rules for everything.

---

## 2. Back-of-the-envelope estimation
Assumptions: **500 M DAU**, ~10 notifications/user/day across channels.

| Metric | Value |
|---|---|
| Notifications/day | 500 M × 10 = **5 B** |
| Split by channel | Push ~4 B, in-app ~0.7 B, email ~0.25 B, SMS ~50 M |
| Avg QPS | 5 B / 86,400 ≈ **58 K/s** |
| Peak QPS | Campaign bursts ~5–10× → **300–600 K/s** (throttled) |
| Request log storage | 5 B × ~1 KB (request + per-channel status) = **~5 TB/day**; 90-day retention → **~450 TB** |
| In-app inbox | 0.7 B × ~500 B ≈ **350 GB/day** |
| SMS cost | 50 M × ~$0.0075 ≈ **$375 K/day** (varies a lot by country) |

What the numbers tell you:
- **Throughput is not the hard part.** 58 K/s through Kafka is routine. The hard parts are provider limits, correctness (dedupe/opt-out), and isolation.
- **SMS is expensive**, so prefer push and use SMS only for critical messages or as a fallback. A dedupe bug that double-sends SMS costs real money.
- **Provider throughput limits shape the design**: an SMS long code sends ~1 msg/s, a short code ~100 msg/s; email providers cap sends/s per account and per IP; FCM/APNs throttle aggressive senders. You need **per-provider rate limiting** in the workers.

---

## 3. Channel primer: what you're actually talking to

| Channel | Provider | How it works | Gotchas |
|---|---|---|---|
| **iOS push** | APNs | HTTP/2 to Apple with JWT/cert auth; per-device **token** | Token becomes invalid on uninstall (APNs returns 410 → delete it). Only "accepted", no delivery receipt. `apns-collapse-id` replaces older pushes. Payload ≤ 4 KB. |
| **Android push** | FCM | HTTP v1 API, per-device token or **topic** | Same token lifecycle. Topics allow broadcast without per-user fan-out. Payload ≤ 4 KB. |
| **SMS** | Twilio, Vonage, aggregators | REST API → carriers | Cost per message, per-number throughput, country rules, **STOP** keyword must be honored, sender registration (10DLC in the US). Delivery receipts via webhook, often unreliable. |
| **Email** | SES, SendGrid, Mailgun (or own MTAs) | API/SMTP → recipient mail servers | **Sender reputation** is everything: SPF/DKIM/DMARC, IP warm-up, bounce and complaint rates. Hard bounces and spam complaints must go on a **suppression list**. |
| **In-app** | Your own | Write to inbox store; push real-time via WebSocket if online | You own durability and the unread count. |
| **Webhook** | Customer endpoint | HTTP POST | Customer endpoints are slow and flaky; sign payloads; retry with backoff. |

The common shape: **every channel is "call an unreliable external API, get a provider message ID, later maybe get a status callback."** The platform's job is to wrap that uniformly.

---

## 4. API Design

### 4.1 Send (used by internal services)
```http
POST /v1/notifications
Idempotency-Key: order-svc:order_8812:shipped        ← caller-supplied, required
{
  "recipient": { "user_id": "u_42" },                 // or raw email/phone for non-users
  "category": "order_updates",                        // maps to preferences + default channels
  "template_id": "order_shipped",
  "params": { "order_id": "8812", "eta": "Tue" },
  "priority": "high",                                 // critical | high | normal | bulk
  "channels": ["push", "email"],                      // optional override; default from category
  "dedupe_key": "order_8812:shipped",                 // optional business-level dedupe
  "send_at": null,                                    // or ISO time, or {"local_time":"09:00"}
  "expires_at": "2026-12-10T12:05:00Z"                // drop if not sent by then (OTPs!)
}
→ 202 Accepted  { "notification_id": "n_01J...", "status": "accepted" }
```
Notes:
- **202, not 200**: the API only promises "durably accepted". Delivery is async.
- **`Idempotency-Key`**: a caller retrying after a timeout gets the same `notification_id` back, not a second notification.
- **`expires_at`**: a 2FA code that arrives 10 minutes late is useless and confusing. Workers drop expired work.
- **Category, not channel, is the main input**: callers say *what kind* of thing happened; the platform decides *how* to reach the user based on preferences. This keeps preference logic in one place.

### 4.2 Batch and campaigns
```http
POST /v1/notifications:batch          { "items": [ ...up to 1,000... ] }      → per-item results
POST /v1/campaigns                    { "segment_id": "seg_inactive_30d", "template_id": "...",
                                        "channels": ["push"], "schedule": {...}, "max_rate_per_s": 20000 }
POST /v1/campaigns/{id}:cancel        ← kill switch
```

### 4.3 Status, preferences, devices, inbox
```http
GET  /v1/notifications/{id}                → per-channel status timeline
GET  /v1/users/{id}/preferences            PUT /v1/users/{id}/preferences
POST /v1/devices        { user_id, platform: "ios", token, app_version, locale, timezone }
DELETE /v1/devices/{token}
GET  /v1/inbox?cursor=...&limit=20         POST /v1/inbox/{notification_id}:read
GET  /v1/inbox/unread_count
POST /webhooks/{provider}                  ← provider delivery callbacks (signature-verified)
GET  /u/{signed_token}                     ← one-click unsubscribe (RFC 8058)
```

---

## 5. Data Model

```
notifications            -- one row per accepted request (source of truth)
  notification_id PK, idempotency_key UNIQUE, caller, user_id, category, template_id,
  template_version, params(json), priority, send_at, expires_at, status, created_at

deliveries               -- one row per (notification, channel[, device]) attempt chain
  (notification_id, channel, target) PK, state, provider, provider_msg_id,
  attempts, last_error, next_retry_at, updated_at
  state: PENDING → SUPPRESSED | SCHEDULED | QUEUED → SENT → DELIVERED | OPENED | CLICKED
                                                   ↘ FAILED_RETRYABLE → (retry) ↘ FAILED_PERMANENT | EXPIRED

templates                (template_id, version, channel, locale) → subject, body, push title/body, ...
categories               category → default channels, can_opt_out (false for security/legal), priority
user_preferences         (user_id, category, channel) → enabled;  user → quiet_hours, timezone, global_opt_out
contacts                 user_id → email (verified), phone (verified), locale
devices                  (user_id, token) → platform, app_version, last_seen, active
suppression_list         (channel, address) → reason: hard_bounce | complaint | sms_stop | invalid_token
inbox                    PK (user_id), clustering (created_at DESC, notification_id) → title, body, link, read
```

### 5.1 Store choices
| Data | Store | Why |
|---|---|---|
| `notifications`, `deliveries` | **Cassandra / DynamoDB** (keyed by `notification_id`), TTL 90 days | Write-heavy (several writes per notification), point lookups, natural expiry. |
| Templates, categories | SQL + heavy in-process caching | Small, rarely changed, needs versioning and review. |
| Preferences, contacts, devices | Sharded SQL / DynamoDB by `user_id`, **Redis cache** in front | Read on every notification (~58 K/s), written rarely. |
| Suppression list | KV store + Redis / Bloom filter in front | Checked on every email/SMS send; must be fast. |
| Inbox | Wide-column, PK `user_id`, clustered by time | Same time-series-per-key shape as chat messages. |
| Dedupe keys, frequency counters | **Redis** with TTL | Short-lived, atomic ops (`SET NX`, `INCR`). |
| Events/analytics | Kafka → ClickHouse / data warehouse | Aggregations: delivery rate per provider, open rate per campaign. |

---

## 6. High-Level Architecture

```
 Internal services (orders, social, auth, marketing)
        │  POST /v1/notifications (Idempotency-Key)
        ▼
┌──────────────────────┐  validate, authn, per-caller quota,
│ Notification API     │  idempotency check, persist request ──► notifications DB
└─────────┬────────────┘  (outbox) then 202
          │ NotificationAccepted
          ▼
┌───────────────────────────────┐     ┌────────────────────────────┐
│ Kafka: requests.{critical,    │     │ Scheduler                  │ (send_at / local-time /
│        high, normal, bulk}    │◄────│ time-bucketed due queue    │  quiet-hours deferrals)
└─────────┬─────────────────────┘     └────────────────────────────┘
          ▼                                     ▲ defer
┌──────────────────────────────────────────────┴───────────┐
│ Router / Orchestrator workers                             │
│  1. expired?  2. dedupe (Redis SET NX)                    │──► Prefs / Contacts / Devices (Redis-cached)
│  3. preferences + category rules + suppression list       │──► Template service (render, localize)
│  4. quiet hours / frequency cap / aggregation window      │
│  5. pick channels + targets (devices, email, phone)       │
│  6. render per channel; write deliveries rows             │
└───┬──────────────┬──────────────┬──────────────┬──────────┘
    ▼              ▼              ▼              ▼
 push.high      sms.high       email.high     inapp            ← per channel × priority topics
 push.bulk      sms.bulk       email.bulk                         (bulkheads)
    ▼              ▼              ▼              ▼
┌─────────┐   ┌─────────┐    ┌──────────┐   ┌────────────────┐
│ Push    │   │ SMS     │    │ Email    │   │ In-app worker  │──► Inbox store
│ workers │   │ workers │    │ workers  │   │                │──► WS gateway (if online)
└──┬──────┘   └──┬──────┘    └──┬───────┘   └────────────────┘
   │ token bucket per provider, circuit breakers, failover
   ▼              ▼              ▼
 APNs/FCM    Twilio/Vonage   SES/SendGrid
   │              │              │
   └─── sync responses + async webhooks ───► Status Tracker ──► deliveries DB
                                                  │            ──► suppression list (bounces, STOP, 410)
                                                  └──► Kafka events ──► Analytics (ClickHouse)
 Retry topics (1m, 10m, 1h) ──► back into channel queues          DLQ ──► alerts + manual replay
```

### Components
- **Notification API**: thin and stateless. Authenticates the caller, enforces **per-caller quotas** (a buggy service shouldn't flood users), checks idempotency, persists, publishes. Doesn't look up preferences, so it stays fast and available.
- **Router / Orchestrator**: the brain. Turns "user X, category C, template T" into concrete deliveries: which channels, which devices, which rendered content, or decides not to send at all.
- **Channel workers**: the hands. One pool per channel, each with provider adapters, rate limiters, retries, and circuit breakers. They know nothing about users or preferences.
- **Scheduler**: holds work that isn't due yet and re-injects it on time.
- **Status tracker**: ingests sync responses and async webhooks, advances the delivery state machine, updates suppression lists.
- **Campaign service**: expands segments into individual requests at a controlled rate (§11).

Why split router and channel workers? **Different scaling and failure profiles.** Routing is CPU + cache lookups; sending is I/O-bound and limited by provider quotas. If SES is slow, email workers back up while push keeps flowing.

---

## 7. Deep Dive #1: Reliability and Delivery Semantics

### 7.1 Accept durably, then ack
The API writes the `notifications` row and publishes to Kafka. If it does both as two separate steps, a crash between them loses or orphans a request. Options:
- **Transactional outbox**: write the row and an outbox row in one DB transaction; a relay (or CDC like Debezium) publishes to Kafka. Strongest guarantee.
- **Kafka-first**: publish to Kafka with `acks=all` and treat Kafka as the source of truth; a consumer writes the DB. Simpler, and fine in practice at this scale.

Either way: **202 only after the intent is durable.**

### 7.2 At-least-once everywhere, idempotent everywhere
Kafka consumers commit offsets *after* processing, so a crash means re-processing. Every stage must therefore be idempotent:

| Stage | Idempotency mechanism |
|---|---|
| API | `Idempotency-Key` → `notification_id` lookup (unique index or Redis `SET NX` with 24 h TTL) |
| Router | Deterministic delivery IDs: `(notification_id, channel, target)`; upsert, don't insert |
| Channel worker | Before calling the provider, conditional update `state: QUEUED → SENDING`; if already `SENT`, skip |
| Provider | Some support idempotency keys (e.g. pass `notification_id` as a custom arg/header); most don't |
| Client | Push payload carries `notification_id`; app ignores repeats; `apns-collapse-id` / FCM `collapse_key` replace instead of stacking |

### 7.3 Why exactly-once is impossible here
```
worker ──send──► Twilio  (Twilio sends SMS)
worker ◄──── timeout ─── (response lost)
```
Did it send? You can't know. Retry → possible duplicate. Don't retry → possible loss. For **critical** messages, retry (a duplicate OTP is better than none). For **bulk**, you might choose not to retry ambiguous failures (losing a promo push is cheaper than annoying users). **Make this a per-priority policy**, and say so in an interview.

### 7.4 Retries
- **Classify errors** first:
  - *Retryable*: timeouts, 5xx, 429 (respect `Retry-After`), connection resets.
  - *Permanent*: invalid token (APNs 410 / FCM `UNREGISTERED`) → deactivate the device; hard bounce → suppression list; invalid number; payload too large → fix the bug, don't retry.
- **Exponential backoff with jitter**, capped attempts (e.g. 5 for push, 3 for SMS).
- **Don't block the main queue on retries.** Use **retry topics** with increasing delays (`retry-1m`, `retry-10m`, `retry-1h`). After the last one → **DLQ** with alerting and a replay tool.
- **Check `expires_at` on every attempt.** A retry of an expired OTP is noise.

### 7.5 Provider failure: circuit breakers and failover
- Per-provider **circuit breaker**: if the error rate spikes, stop hammering it (which also protects your sender reputation) and fail fast into retry.
- **Multi-provider failover** for critical channels: SES → SendGrid, Twilio → Vonage. Requires templates/sender identities set up on both, and careful dedupe (the first provider may have actually sent).
- **Channel fallback** for critical messages: push not delivered/opened within N seconds → SMS. (Uber and banks do this for important alerts.)

---

## 8. Deep Dive #2: Deduplication

Duplicates come from different places, so dedupe happens in layers:

| Source of duplicate | Example | Fix |
|---|---|---|
| Caller retries the API | Order service times out and retries | `Idempotency-Key` at the API |
| Same business event emitted twice | Upstream Kafka redelivery publishes "order shipped" twice with different keys | `dedupe_key` checked in the router: `SET dedupe:{user}:{key} 1 NX EX 86400` |
| Platform re-processing after crash | Router crashes after enqueuing push but before committing offset | Deterministic delivery IDs + state check in workers |
| Provider ambiguity | Timeout after the provider actually sent | Accept the risk; collapse IDs on device |
| Semantic duplicates | 13 "X liked your post" in a minute | Aggregation (§9.4), not dedupe |

Notes:
- **Dedupe window**: dedupe keys live in Redis with a TTL (hours to a day). Long enough to catch retries, short enough to bound memory: 5 B keys/day × ~60 B ≈ 300 GB, so use a sharded Redis cluster or only dedupe categories that need it.
- **If Redis is down**: for critical notifications, **fail open** (send; a duplicate is better than a missing OTP). For bulk, fail closed or pause. Same reasoning as fail-open in the rate limiter.

---

## 9. Deep Dive #3: Deciding Whether to Send

This is where most of the product logic lives, and it all runs in the router before anything is rendered or sent.

### 9.1 Preferences
Evaluation order (first match wins):
1. **Category is non-optional** (security alert, password reset, legal notice)? → send, ignore opt-outs (still respect suppression for undeliverable addresses).
2. **Global opt-out** for the channel (e.g. unsubscribed from all marketing email) → suppress.
3. **Suppression list** (hard bounce, spam complaint, SMS STOP, invalid token) → suppress.
4. **Per category × channel** preference → send or suppress.
5. Default from the category config.

Preferences are read at ~58 K/s and written rarely → **cache in Redis**, invalidate on write. An opt-out must take effect fast (legal requirement), so invalidate actively instead of waiting for a TTL, and re-check in the channel worker for bulk sends that sat in a queue for hours.

Record **suppressed** deliveries too (with the reason): "why didn't I get the email?" is a top support question.

### 9.2 Quiet hours and time zones
If the user is in quiet hours (e.g. 22:00–08:00 local) and the category isn't critical → **defer to the scheduler** with `send_at = end of quiet hours`, or drop if it would be stale by then (a "your friend is live now" push is worthless in the morning). Requires a reliable timezone per user (device-reported).

### 9.3 Frequency capping
"No more than 3 marketing pushes per user per day; no more than 1 per hour." This is the **rate limiter problem again**, keyed by `(user, category_group)`: a sliding-window counter in Redis. Over the cap → drop (bulk) or defer (normal). Critical is never capped.

### 9.4 Aggregation and digests
Instead of sending each social event immediately:
- On the first event for `(user, type, object)`, open an **aggregation window** (e.g. 5 min): store the event in Redis, schedule a flush.
- Later events in the window are appended, not sent.
- On flush: render "Alice and 12 others liked your post" → one notification.
- For in-app, **update the existing inbox item** instead of adding new ones.

Trade-off: added latency vs fewer, better notifications. Daily/weekly **email digests** are the same idea with a longer window, run as a batch job.

> LinkedIn's "Air Traffic Controller" took this further: a central service that decides, per member, *whether*, *when* and on *which channel* to notify, to reduce notification fatigue. Mention it if the interviewer asks about relevance.

---

## 10. Deep Dive #4: Priority Isolation and Provider Rate Limits

### 10.1 Bulkheads
If OTPs and a 100 M-user marketing campaign share one Kafka topic, the OTP waits behind millions of promos (head-of-line blocking). So:
- **Separate topics per priority** (`critical`, `high`, `normal`, `bulk`) at the request stage, and **per channel × priority** at the send stage.
- **Separate consumer pools**, sized independently. Critical pools are over-provisioned and never shared.
- **Separate provider accounts / sender identities** where possible: transactional email from a different IP pool than marketing, so a marketing campaign's spam complaints don't hurt password-reset deliverability.

### 10.2 Respecting provider limits
Each channel worker pool has a **distributed token bucket per provider account** (e.g. SES 2,000/s, Twilio short code 100/s). Workers take a token before each call. When tokens run out, workers slow down and Kafka absorbs the backlog. That's **backpressure**, and it's why there's a queue in front of every provider.

Reserve capacity for critical traffic: e.g. bulk workers can only use 70% of the bucket, so critical sends never starve.

### 10.3 Scaling knobs
| Knob | Effect |
|---|---|
| Kafka partitions per topic | Max consumer parallelism |
| Worker pool size per channel × priority | Throughput up to provider limits |
| HTTP/2 connection pools to APNs/FCM | One connection carries many concurrent streams; push workers are I/O-bound |
| Batch APIs (FCM multicast, SES bulk) | Fewer round trips for campaigns |

---

## 11. Deep Dive #5: Bulk Campaigns

"Send a push to 100 M inactive users."

Naive: one API call creating 100 M requests at once → floods every queue and provider, and can't be stopped.

Better:
1. Campaign service stores the campaign (template, segment, schedule, `max_rate_per_s`).
2. At start time, a **segment expander** pages through the segment (from the data warehouse or a precomputed user-ID list in S3) in chunks of ~1,000 users, using a **cursor saved in the campaign row** so it can resume after a crash.
3. Each chunk → batch of requests on the **`bulk`** topic at the configured rate.
4. The normal router path applies preferences, caps, quiet hours, and dedupe (`dedupe_key = campaign_id:user_id`).
5. **Kill switch**: `cancel` flips the campaign status; the expander stops, and routers/workers check campaign status (cached, few-second TTL) and drop queued items.
6. **Local-time sends** ("9 AM local"): bucket users by timezone and launch ~24+ waves.

Broadcast shortcut: for "everyone gets the same push" with no personalization, **FCM topics** (and similar) let the provider fan out: one API call, millions of devices. You lose per-user preferences and tracking, so it's only for truly global announcements.

---

## 12. Deep Dive #6: Scheduling

Requirements: millions of future sends, each must fire within ~seconds of its time, survive crashes, and be cancellable.

| Approach | How | Verdict |
|---|---|---|
| Kafka with delay | Kafka has no native delay | ❌ by itself |
| DB poll `WHERE send_at <= now()` | Index on `send_at`, workers poll | ✅ for moderate scale; lock rows with `SKIP LOCKED` |
| **Time-bucketed table** | PK `(minute_bucket, shard)`, rows = notification IDs; a poller per shard reads the current minute's bucket | ✅ scales horizontally, used widely with Cassandra |
| Redis sorted set | `ZADD due <ts> <id>`; poller `ZRANGEBYSCORE 0 now` + atomic claim | ✅ fast, but keep the DB as the source of truth |
| Delay queues (SQS ≤ 15 min, RabbitMQ delayed exchange) | Native delays | ✅ for short retries, not days-ahead schedules |

Design: persist scheduled items in the time-bucketed table → **poller** claims due buckets (lease per shard) → publishes to the right request topic → router processes them as usual. Cancellation = mark the notification `CANCELLED`; the router checks status before sending. The same mechanism handles quiet-hours deferrals, aggregation flushes, and long retries.

---

## 13. Templates and Localization
- Templates are **versioned** and stored per `(template_id, channel, locale)`. Each `notification` records the `template_version` used, so you can audit "what exactly did we send?".
- **Render in the router**, not the caller: callers send params, and copy changes don't need a deploy of every service.
- Per-channel variants: push (title ≤ ~50 chars, body ≤ ~150), SMS (160 GSM-7 chars per segment; Unicode drops it to 70 and cost goes up), email (subject, HTML + plain text).
- Locale fallback chain: `pt-BR → pt → en`.
- **Escape params** (HTML email injection) and validate required params at the API so bad calls fail fast with a 400 instead of in a worker hours later.
- Cache compiled templates in worker memory; invalidate on publish.

---

## 14. Delivery Tracking and the In-App Inbox

### 14.1 Status sources
| Status | Where it comes from |
|---|---|
| SENT | Provider accepted the request (sync response with `provider_msg_id`) |
| DELIVERED | SMS: carrier delivery receipt webhook. Email: SES/SendGrid "delivery" event. Push: APNs has none; FCM has delivery data in exports; best source is the **app reporting receipt** |
| OPENED | Push: app reports tap. Email: tracking pixel (unreliable: Apple Mail Privacy Protection pre-fetches images) |
| CLICKED | Links rewritten through a redirect service `/c/{signed_token}` → log → 302 |
| BOUNCED / COMPLAINED / STOP | Provider webhooks → **suppression list** immediately |

Webhooks arrive out of order and more than once: store events keyed by `(provider_msg_id, event_type)`, and only move the state machine forward (DELIVERED never goes back to SENT). Verify webhook signatures.

All status events also go to Kafka → ClickHouse for dashboards: delivery rate per provider/country, bounce rates (to protect sender reputation), campaign open/click rates.

### 14.2 In-app inbox
- In-app worker writes to the **inbox** store (PK `user_id`, newest first) and increments an **unread counter** in Redis (with the DB as fallback for rebuilding it).
- If the user is online (session registry, as in the chat guide), push a small event over the WebSocket: `{type:"notification", id, unread_count}`.
- The client fetches the inbox via `GET /v1/inbox?cursor=` when opened; `mark read` decrements the counter.
- Keep the inbox bounded (e.g. last 200 items or 90 days with TTL).

---

## 15. End-to-End Flows

### 15.1 Login OTP by SMS (critical)
1. Auth service → `POST /v1/notifications {category: "security_otp", priority: "critical", expires_at: +5m, Idempotency-Key: login_attempt_id}`.
2. API persists and publishes to `requests.critical` → 202.
3. Router: not expired; category is non-optional (skip prefs); checks suppression (number not STOP'd); renders the SMS; writes the delivery row; publishes to `sms.high`.
4. SMS worker takes a token from the reserved critical share → Twilio → `SENT` with `sid`.
5. Twilio timeout? Retry quickly (critical policy accepts duplicate risk), checking `expires_at`. Twilio failing repeatedly → circuit opens → fail over to Vonage.
6. Delivery receipt webhook → `DELIVERED`. Total: ~1–3 s.

### 15.2 "Bob commented on your post" (normal, aggregated)
1. Social service publishes with `dedupe_key: comment_991`, `category: social_comments`.
2. Router: dedupe passes; prefs allow push + in-app, email off; not in quiet hours; under the frequency cap; aggregation window open for `(user, comments, post_77)` → append, flush scheduled in 2 min.
3. Flush: "Bob and 2 others commented on your post" → deliveries for 2 iOS devices + in-app.
4. Push worker → APNs with `apns-collapse-id: post_77_comments`. One token returns 410 → device deactivated, delivery `FAILED_PERMANENT`.
5. In-app worker → inbox row + unread count → WebSocket event if online.

### 15.3 Re-engagement email to 20 M users (bulk)
1. Marketing creates a campaign with `max_rate_per_s: 5,000` and local-time 10:00.
2. Expander launches timezone waves, chunking users onto `requests.bulk`.
3. Router drops unsubscribed / capped / suppressed users (often 30%+), renders, enqueues to `email.bulk`.
4. Email workers send via the **marketing IP pool** within the bulk share of the SES token bucket.
5. Bounce rate spikes in the first wave → alert → marketing hits **cancel**; remaining waves stop, queued items are dropped.

---

## 16. Scaling and Failure Modes

| Failure | Impact | Mitigation |
|---|---|---|
| Provider outage (e.g. SES down) | Email backs up | Circuit breaker, Kafka buffers, failover provider; other channels unaffected (bulkheads) |
| Provider throttling (429) | Slower sends | Token bucket below the limit, honor `Retry-After`, back off |
| Router crash mid-batch | Re-processing | Offsets committed after processing; idempotent delivery IDs |
| Redis (dedupe/prefs cache) down | Dupes or slow prefs | Critical: fail open, read prefs from DB; bulk: pause |
| Huge campaign floods the system | Delays for everyone | Separate bulk topics/pools, rate-limited expander, reserved critical capacity |
| Bug in a caller spams users | Angry users, SMS bill | Per-caller quotas at the API, per-user frequency caps, anomaly alerts, global kill switch per category |
| Stale device tokens | Wasted calls, lower provider reputation | Delete on 410/UNREGISTERED; expire tokens not refreshed in N days |
| Poison message (bad template params) | Blocks partition with retries | Validate at the API; permanent errors → DLQ immediately |
| Scheduler poller dies | Scheduled sends late | Leased shards, another poller takes over; buckets are durable |
| Region outage | Sends stop | Active-active API + Kafka per region; providers are global; dedupe keys per notification ID survive cross-region replay |

---

## 17. Security and Compliance (mention)
- **Auth for callers** (mTLS/service tokens) and per-caller allow-lists of categories: the marketing service shouldn't send "security alert" category messages.
- **PII**: emails/phones encrypted at rest; minimize PII in logs; never put secrets or sensitive content in push payloads (they show on lock screens). Use "You have a new message" + fetch on open.
- **Email**: one-click unsubscribe header (RFC 8058, required by Gmail/Yahoo for bulk senders), physical address, SPF/DKIM/DMARC.
- **SMS**: honor STOP/HELP keywords, consent records (TCPA), country-specific sender rules, quiet hours by law in some regions.
- **GDPR**: consent per channel for marketing, right to erasure (delete contacts, devices, inbox, logs keyed by user).
- **Webhooks**: verify provider signatures; sign outgoing customer webhooks.

---

## 18. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Delivery semantics | At-least-once + layered dedupe | Exactly-once | Impossible with external providers |
| Retry on ambiguous failure | Per priority: retry critical, maybe skip bulk | One global policy | Duplicate OTP < missing OTP; duplicate promo > missing promo |
| Pipeline shape | API → router → per-channel workers via Kafka | Synchronous send in the API | Isolates provider latency/failures from callers |
| Isolation | Topics + pools per channel × priority | One shared queue | Prevents head-of-line blocking of OTPs |
| Preference logic | Centralized in the router, callers send a category | Each caller picks channels | One place for opt-outs, compliance, fatigue control |
| Templates | Rendered by the platform, versioned | Callers send final text | Consistent localization, audit, no deploys for copy changes |
| Scheduling | Time-bucketed durable table + pollers | Redis-only / DB `ORDER BY` | Durable, horizontally scalable, cancellable |
| Social notifications | Aggregation windows | Send every event | Less fatigue, at the cost of minutes of latency |
| Request log store | Wide-column with TTL | SQL | Write-heavy, key lookups, natural expiry |
| Dedupe store outage | Fail open for critical | Fail closed | Same reasoning as the rate limiter |

---

## 19. Interview Walkthrough (45 min)
1. **(5)** Requirements: channels, who calls the API, priorities, preferences, scheduling, bulk, tracking. Ask about scale and whether critical messages (OTP) are in scope.
2. **(5)** Estimates: 5 B/day → ~58 K/s avg, campaign bursts; SMS cost; provider throughput limits. Point out that providers, not your servers, are the bottleneck.
3. **(5)** API: `POST /notifications` with idempotency key, category, template + params, priority, `expires_at`; 202 Accepted.
4. **(10)** Architecture: API → Kafka → router (prefs, dedupe, render) → per-channel × priority queues → workers → providers; status tracker via webhooks; scheduler; retry topics + DLQ.
5. **(15)** Deep dives (pick by interviewer interest): reliability and idempotency, why not exactly-once; dedupe layers; prefs / quiet hours / frequency cap / aggregation; priority isolation and provider rate limits; bulk campaigns with kill switch.
6. **(5)** Failures (provider outage, spam bug, Redis down), compliance, metrics to monitor.

---

## 20. Practice Questions (with short answers)
1. **Why return 202 instead of sending synchronously?** Providers are slow and flaky; callers shouldn't block on or fail because of them. Durably accept, deliver async.
2. **How do you guarantee an OTP isn't stuck behind a marketing campaign?** Separate topics and worker pools per priority, and a reserved share of each provider's rate limit for critical traffic.
3. **Can you guarantee exactly-once delivery?** No. A provider can send and then time out before replying. Use at-least-once with idempotency keys at each stage, collapse IDs on devices, and a per-priority policy for ambiguous retries.
4. **A user unsubscribes while a campaign is queued. What happens?** Preference cache is invalidated on write, and bulk workers re-check preferences/suppression right before sending, so queued items for that user are dropped.
5. **APNs returns 410 for a token. Now what?** Mark the device inactive/delete the token, mark the delivery permanently failed, don't retry. Keeps provider reputation healthy.
6. **How do you send "9 AM local time" to 50 M users?** Group users by timezone, schedule ~24+ waves in the scheduler, each wave rate-limited through the bulk pipeline.
7. **How do you avoid 50 "X liked your photo" pushes?** Aggregation window per `(user, type, object)`; flush once with "X and 49 others"; update the in-app item instead of adding new ones.
8. **SES is down. What do you do?** Circuit breaker opens, email backlog buffers in Kafka, critical email fails over to a second provider; push/SMS keep flowing; drain the backlog under rate limits when SES recovers.
9. **A buggy service starts sending 1 M notifications a minute. How do you contain it?** Per-caller quotas at the API, per-user frequency caps in the router, anomaly alerts, and a per-category/caller kill switch.
10. **How do you know whether a push was actually delivered?** APNs only confirms acceptance. Have the app report receipt/open with the `notification_id`; use FCM delivery data where available.
11. **Where do you check preferences: API or router?** Router. The API stays fast and simple, and preferences may change between accept and send (especially for scheduled/bulk), so check late, and re-check in workers for bulk.
12. **How do you protect email deliverability?** Separate IP pools for transactional vs marketing, SPF/DKIM/DMARC, suppression of bounces/complaints, IP warm-up, monitoring bounce/complaint rates, one-click unsubscribe.

---

## 21. References
- *System Design Interview Vol. 1* (Alex Xu), ch. 10 "Design a Notification System".
- LinkedIn Engineering: "Air Traffic Controller: Member-First Notifications at LinkedIn".
- Netflix Tech Blog: "Rapid Event Notification System at Netflix" (RENO).
- Uber Engineering: "Uber's Real-Time Push Platform" (RAMEN).
- Apple: "Sending notification requests to APNs" (status codes, `apns-collapse-id`).
- Firebase: FCM HTTP v1 API, topic messaging, and error codes.
- AWS SES docs: bounces, complaints, and suppression lists; sending quotas.
- RFC 8058: one-click unsubscribe for email.
- Twilio docs: message throughput limits and status callbacks.
