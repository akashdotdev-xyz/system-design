# Chat System Design (End-to-End)

> Goal: design a real-time messaging app like WhatsApp / Messenger / Slack DMs: 1:1 chats, group chats, online presence, delivery/read receipts, offline delivery, and multiple devices per user.

---

## 0. Why this problem matters

Chat introduces things the request/response problems (URL shortener, news feed) don't:
- **Persistent, stateful connections** (WebSockets) at hundreds of millions of concurrent users
- **Routing** a message to *wherever* the recipient is connected right now
- **Ordering and delivery guarantees**: no lost messages, no duplicates, correct order
- **Offline sync** and **multi-device** consistency
- **Presence**: a high-churn, high-fan-out signal

The single most important insight:

> **A message must be durably stored *before* it is acknowledged, and delivery is a separate best-effort step. Every device keeps a cursor ("I have everything up to sequence N"), so whatever goes wrong in real-time delivery (crashes, disconnects, offline) is repaired by "give me everything after N" on reconnect.** Real-time push is an optimisation; the durable log + cursor is the correctness mechanism.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | **1:1 messaging** with low latency. |
| F2 | **Group chat** (up to ~500 members). |
| F3 | **Delivery status**: sent ✓ / delivered ✓✓ / read (blue ✓✓). |
| F4 | **Offline delivery**: messages to offline users are delivered when they come online, plus a push notification. |
| F5 | **Online presence / last seen**. |
| F6 | **Multi-device**: phone + web + desktop all stay in sync. |
| F7 | **Media** (images, video, voice notes). |
| F8 | **Message history** on new device login. |

### 1.2 Out of scope (mention)
Voice/video calls (WebRTC, separate problem), end-to-end encryption internals (mention impact), message search, huge broadcast channels (100 K+ members: different design).

### 1.3 Non-functional
| Property | Target | Why |
|---|---|---|
| **Latency** | < 200–500 ms end-to-end when both online | Feels "instant". |
| **Durability** | **Zero message loss** once the sender sees ✓ | The core promise of a messenger. |
| **Ordering** | Messages within a conversation appear in the same order for all participants | Conversations become nonsense otherwise. |
| **No duplicates** (from the user's view) | Effectively-once | Retries are inevitable; dedupe them. |
| **Availability** | High; brief delivery delays OK, losing messages not OK | |
| **Scale** | Hundreds of millions concurrently connected | |

> Note the different priority from the news feed: there, *feeds* were a disposable cache. Here, **messages are the product**. Durability and ordering beat raw availability.

---

## 2. Back-of-the-envelope estimation
Assumptions: **500 M DAU**, **40 messages sent/user/day**, avg message ~100 B (text + metadata), peak concurrent online = **50% of DAU**.

| Metric | Value |
|---|---|
| Messages/day | 500 M × 40 = **20 B** |
| Avg msg QPS | 20 B / 86,400 ≈ **230 K/s** |
| Peak msg QPS | ~**700 K/s** |
| Concurrent connections | ~**250 M** WebSockets |
| Connections per gateway server | ~500 K (tuned Linux/epoll; WhatsApp famously ran ~2 M per Erlang box) |
| Gateway servers | 250 M / 500 K ≈ **500** (+ headroom → ~700) |
| Storage (text) | 20 B × 100 B = **~2 TB/day** → ~730 TB/year before replication |
| Media | Say 5% of messages × 200 KB → 1 B × 200 KB = **~200 TB/day** in object storage |

Two distinct storage policies exist in the real world:
- **WhatsApp-style**: server stores messages only until delivered to all devices (history lives on devices / user backups). Much smaller server storage.
- **Messenger/Slack-style**: server stores history forever (enables new-device history and search).

We'll design for **server-side history** (the harder case) and note the difference.

---

## 3. Connection protocol: why WebSockets?
| Option | How | Verdict |
|---|---|---|
| **Short polling** | Client asks "anything new?" every few seconds | Wasteful (most responses empty), adds latency |
| **Long polling** | Server holds request open until a message arrives or timeout | Better, but reconnect per message, awkward for sending, hard to know which server holds the connection |
| **WebSocket** | Persistent, full-duplex TCP connection | ✅ Low latency both directions, low overhead per message |
| Server-Sent Events | Server→client only | Sending still needs HTTP |

Use **WebSocket** for real-time send/receive. Use plain **HTTPS** for everything else (login, history fetch, media upload URLs, profile) since those are stateless and cacheable. Mobile apps also use **push notifications** (APNs/FCM) when the app is backgrounded and the socket is closed.

---

## 4. API / Protocol Design

### 4.1 WebSocket frames (JSON for clarity; production uses a compact binary format like Protobuf)
```jsonc
// client → server: send
{ "type": "send", "client_msg_id": "c-uuid-7f3a", "conv_id": "conv_123",
  "content": { "kind": "text", "text": "hey!" } }

// server → sender: ack (message is durably stored)  →  shows ✓
{ "type": "ack", "client_msg_id": "c-uuid-7f3a", "msg_id": "m_9001", "seq": 4521, "ts": 1793577600123 }

// server → recipient devices: new message
{ "type": "msg", "conv_id": "conv_123", "msg_id": "m_9001", "seq": 4521,
  "sender_id": "u_A", "content": {...}, "ts": ... }

// recipient → server: delivered / read receipts
{ "type": "receipt", "conv_id": "conv_123", "status": "delivered", "up_to_seq": 4521 }
{ "type": "receipt", "conv_id": "conv_123", "status": "read",      "up_to_seq": 4521 }

// heartbeat (both ways, every ~30 s) to keep NAT/LB mappings alive and detect dead connections
{ "type": "ping" }
```

### 4.2 HTTPS
```http
GET  /v1/sync?cursor=<per-user cursor>        → changes since cursor (new msgs, receipts, conv updates)
GET  /v1/conversations/{conv_id}/messages?before_seq=4500&limit=50   → history (scroll up)
POST /v1/conversations                         → create group {name, member_ids}
POST /v1/conversations/{id}/members            → add member
POST /v1/media/upload-url                      → pre-signed URL for media
```

Notes:
- **`client_msg_id`** (generated on the device) is the **idempotency key**: if the client resends after a timeout, the server recognizes the duplicate and returns the original ack.
- Receipts use **`up_to_seq`**: "I've read everything up to 4521" is one message instead of one per message.

---

## 5. Data Model

```
users           (user_id PK, name, avatar, ...)
devices         (user_id, device_id, push_token, last_sync_cursor, ...)

conversations   (conv_id PK, type: direct|group, name, created_at, last_seq)
conv_members    (conv_id, user_id, role, joined_at, last_read_seq, last_delivered_seq)
user_convs      (user_id, conv_id, last_activity_ts)      -- "my chat list", sorted by activity

messages        PK ((conv_id, bucket), seq)               -- partition key, clustering key
                msg_id, sender_id, client_msg_id, kind, content | media_ref, created_at, deleted
```

### 5.1 Store choice: why a wide-column store (Cassandra / HBase / ScyllaDB)?
Access patterns:
1. Append a message to a conversation (very high write rate: 700 K/s).
2. Read the latest N messages of a conversation / messages after `seq`.
3. Rarely touch old messages.

This is a **time-series per conversation**: a perfect fit for a wide-column store with partition key = `conv_id` and clustering key = `seq` (sorted on disk). Writes are sequential appends (LSM trees love this), and range reads within a partition are fast.
Facebook Messenger used HBase; Discord moved from Cassandra to ScyllaDB with exactly this model.

**Partition size problem**: a 10-year-old group chat could have millions of messages in one partition → hot, huge partition. Fix: add a **bucket** to the partition key (e.g. `bucket = seq / 10,000` or month), so partitions stay bounded.

Users, conversations, and membership are smaller, relational, and need consistency → a sharded **relational DB** (MySQL/Postgres), sharded by `user_id` / `conv_id`, with caching.

### 5.2 Message ordering: where does `seq` come from?
We need a **per-conversation monotonically increasing sequence number**.
- Wall-clock timestamps don't work: clocks skew across servers, and two messages in the same ms tie.
- Snowflake IDs are *roughly* time-ordered globally, not strictly per conversation.
- **Solution**: the **owner of the conversation assigns seq**. Route all writes for a conversation to one place (Message Service partitioned by `conv_id`, or Kafka partition by `conv_id`) and use an atomic counter (`INCR conv:{id}:seq` in Redis, or `last_seq` in the conversation row). Single writer per conversation = total order.

Order is defined **by the server**, at the moment the message is sequenced. Two people typing simultaneously get a definitive order that every participant sees identically.

---

## 6. High-Level Architecture

```
  Devices (phone / web / desktop)
     │  WebSocket (persistent)                       HTTPS (sync, history, media)
     ▼                                                   │
┌───────────────┐                                        ▼
│ L4 Load       │                               ┌──────────────────┐
│ Balancer      │                               │ API Service      │──► Users/Conv DB (sharded SQL)
└──────┬────────┘                               └──────────────────┘
       ▼
┌──────────────────────┐   register/lookup   ┌──────────────────────────────┐
│ Gateway (WS) Servers │◄───────────────────►│ Session Registry (Redis)      │
│ stateful, ~500K conns│                     │ user_id → [(device, gw_id)]   │
│ each                 │                     └──────────────────────────────┘
└───┬──────────▲───────┘
    │ send     │ deliver
    ▼          │
┌────────────────────┐  persist  ┌───────────────────────────┐
│ Message Service    │──────────►│ Message Store (Cassandra/ │
│ (partitioned by    │           │ Scylla) PK (conv,bucket),seq│
│  conv_id; assigns  │           └───────────────────────────┘
│  seq, dedupes)     │
└───┬────────────────┘
    │ MessageStored event
    ▼
┌────────────┐       ┌─────────────────────┐       ┌──────────────────────┐
│ Kafka      │──────►│ Delivery / Fan-out  │──────►│ target gateway(s)    │ (online devices)
│ (by conv)  │       │ workers             │       └──────────────────────┘
└────────────┘       │ - look up members   │──────►┌──────────────────────┐
                     │ - look up sessions  │       │ Push Notification    │──► APNs / FCM
                     └─────────────────────┘       │ Service (offline)    │
                                                   └──────────────────────┘
  Presence Service (Redis, heartbeats w/ TTL)      Media Service → S3 + CDN
```

### Components
- **Gateway servers**: terminate WebSockets, authenticate the connection, keep it alive with heartbeats. They hold **no business logic**: thin, stateful pipes. Keeping them dumb means you can deploy business logic without dropping 250 M connections.
- **Session registry**: where is each device connected? `user_id → {device_id: gateway_id}`. Updated on connect/disconnect; entries carry a TTL refreshed by heartbeat so crashed gateways don't leave ghosts.
- **Message Service**: validates membership, dedupes `client_msg_id`, assigns `seq`, persists, acks.
- **Delivery workers**: fan out to recipients' devices via their gateways; trigger push notifications for offline devices.
- **Presence Service**: online/last-seen.
- **Push Notification Service**: talks to APNs/FCM.

---

## 7. Deep Dive #1: Sending and Delivering a Message (1:1)

```
A (phone)                 Gateway-A          Message Svc         Store      Kafka/Delivery      Gateway-B        B (phone)
   │ send{client_msg_id}      │                   │                │              │                 │               │
   │─────────────────────────►│──────────────────►│ dedupe check   │              │                 │               │
   │                          │                   │ seq = INCR     │              │                 │               │
   │                          │                   │───────────────►│ write (quorum)                 │               │
   │                          │                   │◄───────────────│              │                 │               │
   │   ack{msg_id, seq}  ✓    │◄──────────────────│ publish event ─┼─────────────►│                 │               │
   │◄─────────────────────────│                   │                │              │ lookup B's      │               │
   │                          │                   │                │              │ sessions        │               │
   │                          │                   │                │              │────────────────►│──────────────►│
   │                          │                   │                │              │                 │  receipt      │
   │                          │                   │◄───────────────┼──────────────┼─────────────────│◄──delivered───│
   │  receipt delivered ✓✓    │◄──────────────────│ update last_delivered_seq     │                 │               │
   │◄─────────────────────────│                   │                │              │                 │               │
```

Step by step:
1. A's device creates `client_msg_id`, shows the message as "sending" (clock icon), sends via WebSocket.
2. Message Service checks A is a member, checks dedupe (`client_msg_id` seen recently? → return the existing ack).
3. Assigns `seq` (per-conversation counter), writes to the Message Store with **quorum** (e.g. `LOCAL_QUORUM` with RF=3).
4. **Only after the durable write**, acks A → ✓. *This ordering is the zero-loss guarantee.*
5. Publishes `MessageStored` to Kafka (partitioned by `conv_id` → preserves order per conversation).
6. Delivery worker looks up B's devices in the session registry:
   - **Online** → send to B's gateway(s) via RPC / pub-sub; gateway pushes down the socket.
   - **Offline** → send push notification via APNs/FCM (a "wake-up" with preview, or encrypted payload).
7. B's device stores the message locally, sends `delivered up_to_seq` → server updates `last_delivered_seq` and forwards to A → ✓✓.
8. When B opens the chat → `read up_to_seq` → blue ✓✓.

### 7.1 Delivery guarantees
- Network can drop anything; so everything is **at-least-once with idempotency**:
  - Sender retries `send` until ack → server dedupes by `client_msg_id`.
  - Server may push the same message twice (worker retry) → client dedupes by `msg_id`/`seq`.
- **Ordering on the client**: the client inserts messages by `seq`. If it receives seq 4523 but its last is 4521, it knows 4522 is missing and **fetches the gap** via sync. Gaps are detectable *because* seq is dense per conversation.

### 7.2 Routing to the right gateway
Options to get the message from the delivery worker to Gateway-B:
- **Direct RPC**: registry says B is on `gw-317`; call it. Simple and efficient.
- **Pub/Sub per gateway**: each gateway subscribes to a channel `gw-317` (Redis Pub/Sub / NATS); workers publish there. Decouples workers from gateway addresses.
- Avoid "broadcast to all gateways": doesn't scale.

---

## 8. Deep Dive #2: Offline Sync & Multi-Device

### 8.1 The cursor model
Every device maintains, per conversation, `last_seq_received`. On (re)connect:
```
GET /v1/sync?cursor=<device's per-user cursor>
→ { conversations_changed: [ {conv_id, last_seq, ...} ], next_cursor }
for each changed conv: GET messages where seq > local_last_seq
```
To make "what changed since my cursor?" cheap without scanning every conversation, keep a **per-user change log / inbox stream**: on every message, append a tiny event `(user_seq, conv_id, seq)` for each member (fan-out on write of *pointers*, like the news feed's ID-only feed). The device cursor is a position in that per-user stream.

This is the same pattern as the news feed: **the message body is stored once (per conversation); per-user structures hold only pointers.**

### 8.2 Multi-device
- Session registry holds **all** of a user's devices; delivery fans out to each.
- Each device has its **own cursor**, so a laptop that was closed for a week syncs independently.
- The sender's *other* devices also receive the message (so your sent message appears on your laptop).
- Read state syncs across devices: reading on phone sends `read up_to_seq`, which is pushed to your other devices to clear their unread badges.
- With E2E encryption, each message is encrypted per recipient **device** (WhatsApp multi-device design), so fan-out is per device, not per user.

---

## 9. Deep Dive #3: Group Chat

Message stored **once** in the conversation's partition; delivery fans out to members.

```
members = GroupService.members(conv_id)          # cached; ≤ 500
for m in members (excluding sender's sending device):
    for d in sessions(m): deliver(d)  or  push_notify(m) if no online devices
```
- Fan-out cost = members × devices per message. With a 500 cap: bounded and fine.
- **Receipts in groups**: "delivered to all / read by all" requires per-member `last_read_seq`; computed on demand ("Message info" screen) rather than pushing every member's receipt to every member (that would be O(members²)).
- **Very large groups/channels (10 K–1 M members)**: switch to a **pull** model: members fetch recent messages when they open the channel; only send lightweight "channel has new messages" notifications, often batched/throttled. Same push/pull hybrid reasoning as the news feed celebrity problem.
- **Membership changes** must be ordered with messages (a removed member must not receive messages sent after removal) → record membership changes as events in the same conversation sequence.

---

## 10. Deep Dive #4: Presence (online / last seen)

Naive approach: on every status change, notify all friends → 250 M users × churn × friends = enormous traffic, mostly to people who aren't looking.

Design:
- Gateway sends heartbeats → Presence Service sets `presence:{user} = online` with **TTL ~60 s**. Missing heartbeats → key expires → offline, `last_seen = last heartbeat`.
- Avoid flapping: mobile networks drop constantly; wait a grace period (e.g. 30–60 s) before broadcasting "offline".
- **Subscribe-on-view**: clients subscribe to presence only for contacts they're currently looking at (the open chat, the visible portion of the chat list). Updates fan out only to active subscribers.
- Large groups: don't show live presence for every member; show "N online" computed lazily.
- Presence is **ephemeral** and approximate → Redis only, no durable storage needed. Eventual consistency is fine.

---

## 11. Media
1. Sender requests an upload URL → uploads directly to object storage (S3) → gets `media_id`.
2. Sends a normal message with `media_ref` + thumbnail (tiny blurred preview inline so the bubble renders instantly).
3. Recipients download from **CDN**; lazy-load full resolution.
4. With E2E: the client encrypts media with a random key, uploads ciphertext; the key travels inside the (encrypted) message. Server stores opaque blobs.
5. Dedupe identical media by content hash (forwarded memes!) when not E2E-encrypted.

---

## 12. Scaling the Connection Layer
| Challenge | Solution |
|---|---|
| 250 M persistent connections | ~500–700 gateway servers; tune file descriptors, kernel buffers, epoll; event-driven runtimes (Erlang/Elixir, Go, Netty) |
| Load balancing long-lived connections | L4 LB; balance on *connect* (least-connections). Connections don't rebalance themselves; new servers only fill up as clients reconnect |
| **Deploying gateways** | Drain gradually: stop accepting new conns, tell clients to reconnect elsewhere over minutes, not all at once |
| **Reconnect storm** (gateway or datacenter dies → millions reconnect at once) | Clients use **exponential backoff + jitter**; servers rate limit connection setup; auth tokens validated locally (no DB hit per reconnect) |
| Mobile battery & NAT timeouts | Heartbeat interval ~30–60 s tuned to carrier NAT timeouts; push notifications when app backgrounded |
| Message Service hot conversation | Partitioned by conv_id; a hot group is bounded by member cap; very hot channels use the pull model |

### Multi-region
- Users connect to the nearest region.
- A conversation has a **home region** that sequences its messages (single writer for ordering). Messages from users in other regions are forwarded there → small extra latency for cross-region chats, but correct ordering.
- Messages/events replicate asynchronously to other regions for local reads/sync.

---

## 13. Reliability & Failure Modes
| Failure | Impact | Why nothing is lost |
|---|---|---|
| Gateway crash | Its ~500 K clients disconnect | Clients reconnect (backoff) to another gateway, re-register sessions, **sync from cursor**. Any message not acked is retried by the sender with the same `client_msg_id`. |
| Message Service crash after DB write, before ack | Sender times out, retries | Dedupe by `client_msg_id` returns the original ack; no duplicate. |
| Delivery worker crash | Some pushes missed | Kafka redelivers; and even if not, recipient's next sync fetches by cursor. |
| Session registry stale entry | Push goes to a dead gateway | Delivery fails → treat as offline → push notification; TTLs clean entries. |
| Push notification provider delay | Late notification | Messages are still waiting on the server; app syncs on open. |
| Store node failure | — | RF=3, quorum writes/reads. |

---

## 14. Security & Privacy (mention)
- **E2E encryption** (Signal protocol: X3DH key agreement + Double Ratchet; groups use sender keys). Server routes **ciphertext only**: consequences: no server-side search, no server-side spam scanning of content, media stored as opaque blobs, multi-device needs per-device encryption.
- TLS for all connections; auth tokens on WebSocket connect.
- Abuse: rate limit sends per user (see Rate Limiter), report/block, spam detection on metadata.

---

## 15. Trade-off Summary
| Decision | Choice | Alternative | Why |
|---|---|---|---|
| Transport | WebSocket + HTTPS for sync/history + push notifications | Long polling | Bidirectional, low latency |
| Ack timing | After durable quorum write | Ack on receipt in memory | Zero message loss |
| Ordering | Per-conversation server-assigned `seq` (single writer) | Client timestamps / global IDs | Total order, gap detection |
| Delivery | At-least-once + idempotent IDs | Exactly-once infra | Simple and robust |
| Offline | Durable log + per-device cursor sync | Queue per device only | Repairs every failure the same way |
| Message store | Wide-column, PK (conv_id, bucket), seq | SQL | Append-heavy time-series |
| Group fan-out | Push (≤ 500 members); pull for huge channels | Always push | Bounded cost |
| Presence | Heartbeat + TTL in Redis, subscribe-on-view | Broadcast to all friends | Avoids fan-out explosion |
| Gateways | Thin & stateful; logic in stateless services | Fat gateways | Deploy logic without dropping connections |

---

## 16. Interview Walkthrough (45 min)
1. **(5)** Requirements: 1:1, group size, receipts, offline, multi-device, history policy, E2E?
2. **(5)** Estimates: 230 K msg/s avg, 250 M concurrent connections → ~500 gateways, ~2 TB/day.
3. **(5)** Protocol: WebSocket vs polling; frame types; `client_msg_id`.
4. **(10)** Architecture: gateways, session registry, message service, store, Kafka, delivery, push.
5. **(15)** Deep dives: send→ack→deliver→receipt flow; ordering with seq; offline sync + multi-device cursors; group fan-out; presence.
6. **(5)** Failures, reconnect storms, multi-region, E2E implications.

---

## 17. Practice Questions (with short answers)
1. **When exactly do you show the single tick?** After the server durably stores the message, never earlier.
2. **How do you guarantee order in a group where 3 people send at the same moment?** A single writer per conversation assigns `seq`; everyone renders by `seq`.
3. **Client receives seq 10 then 12. What now?** Hold 12, fetch 11 via sync (gap detection), or render with a placeholder.
4. **How do you avoid duplicate messages when the sender retries?** `client_msg_id` dedupe on the server; `msg_id` dedupe on clients.
5. **A gateway with 500 K users dies. What happens?** Clients reconnect with jittered backoff to other gateways, re-register, sync from their cursor. Nothing is lost because everything acked is in the store.
6. **How do you know which server a user is connected to?** Session registry in Redis (`user → devices → gateway`), TTL refreshed by heartbeats.
7. **Why not show presence updates to all friends in real time?** O(friends) fan-out per status flip × constant mobile churn. Subscribe only to what's on screen.
8. **How does WhatsApp keep server storage low?** It deletes messages once delivered to all recipient devices; history lives on devices/backups.
9. **How would you design a 1 M-member channel?** Pull-based: store once, members fetch on open; notify lazily/batched; no per-member receipts.
10. **What changes with E2E encryption?** Server can't read content: no server search/moderation of content, per-device encryption fan-out, encrypted media keys in messages.

---

## 18. References
- WhatsApp: "1 million is so 2011" / Erlang at scale talks (Rick Reed); WhatsApp multi-device engineering blog (2021).
- Facebook Messenger: "Building Mobile-First Infrastructure for Messenger" (Iris sync, sequence IDs, 2014).
- Discord: "How Discord Stores Billions of Messages" (Cassandra, 2017) and "...Trillions of Messages" (ScyllaDB, 2023).
- Slack: "Real-time Messaging" architecture (channel servers, gateway servers).
- Signal protocol specs (X3DH, Double Ratchet).
- *System Design Interview Vol. 1* (Alex Xu), ch. 12 "Design a Chat System".
