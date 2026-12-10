# Distributed Rate Limiter System Design (End-to-End)

> Goal: design a rate limiter that protects APIs by capping how many requests a client (user, API key, IP) can make in a time window, e.g. "100 requests/minute per user", across a fleet of many servers.

---

## 0. Why this problem matters

Rate limiting is a building block inside almost every other design (URL shortener, chat, payments, public APIs). It teaches:
- **Algorithms with different accuracy/memory/burst trade-offs**
- **Distributed counting**: atomicity and race conditions across many servers
- **Hot-path latency budgets**: the limiter runs on *every* request
- **Fail-open vs fail-closed** thinking

The single most important insight:

> **A rate limiter is a shared counter that every request must check and update atomically, within ~1 ms, across many machines. The design is about picking an algorithm that's cheap enough and a storage/coordination model that's consistent *enough*, without becoming the system's bottleneck or single point of failure.**

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | Limit requests per **key**: user_id, API key, IP, or combinations (user + endpoint). |
| F2 | Support **multiple rules**: e.g. 10 req/s burst *and* 1000 req/hour sustained; different limits per endpoint and per plan tier (free vs paid). |
| F3 | Rejected requests get **HTTP 429 Too Many Requests** with headers telling clients when to retry. |
| F4 | Rules are **configurable without redeploys**. |

### 1.2 Out of scope
Network-layer DDoS mitigation (handled by edge providers: Cloudflare, AWS Shield), billing/quota accounting (related but needs exactness and durability).

### 1.3 Non-functional
| Property | Target | Why |
|---|---|---|
| **Latency overhead** | < 1–2 ms p99 | Runs on every request; can't double API latency. |
| **Availability** | Limiter failure must not take down the API | **Fail open** (allow traffic) for most APIs. |
| **Accuracy** | Approximately correct (a few % over is OK) | Rate limiting is protection, not billing. Exactness costs latency. |
| **Scale** | ~1 M req/s, ~100 M distinct keys | Large public API. |
| **Distributed** | Limits hold globally across all API servers | A user hitting 50 servers must not get 50× the limit. |

---

## 2. Where does the limiter live?

| Placement | Pros | Cons |
|---|---|---|
| **Client-side** | Saves network | Untrusted: clients can bypass. Only a courtesy. |
| **In-app middleware** (library in each service) | Full context (user, plan, endpoint) | Every service team re-implements; language-specific |
| **API Gateway** (Kong, Envoy, AWS API GW) | Centralized, consistent, rejects before hitting services | Gateway must know identity (after auth) |
| **Sidecar** (Envoy + rate-limit service) | Language-agnostic per service | Ops complexity |

**Typical answer**: at the **API gateway**, after authentication, calling a shared **rate limit service / Redis**. Plus coarse IP limits at the CDN/edge.

---

## 3. Back-of-the-envelope estimation
- **1 M req/s** at peak through gateways → 1 M limiter checks/s (×number of rules matched, say 2) → **~2 M counter ops/s**.
- **Keys**: 100 M active keys. Per key state (token bucket: tokens + timestamp) ≈ 16 B data; with Redis overhead ~100 B → **~10 GB**. Small; memory isn't the issue, **ops/sec** is.
- A Redis node does ~100–200 K ops/s with Lua scripts → **~10–20 shards** (plus replicas).
- Network: each check = 1 round trip (~0.3–1 ms in-datacenter).

---

## 4. Algorithms (the core deep dive)

### 4.1 Fixed Window Counter
Counter per key per window: `key:{user}:{floor(now/60s)}`; `INCR`; reject if > limit; expire after window.

| Pros | Cons |
|---|---|
| Dead simple, 1 counter/key, O(1) | **Boundary burst**: limit 100/min → 100 requests at 00:59 + 100 at 01:00 = **200 in 2 seconds** |

### 4.2 Sliding Window Log
Store timestamp of every request (Redis sorted set). On each request: remove entries older than `now − window`, count the rest, reject if ≥ limit, else add.

| Pros | Cons |
|---|---|
| **Exact** | **Memory O(limit)** per key: 1000 req/hour limit = 1000 timestamps per user. Expensive at 100 M keys |
| | Rejected requests may still be logged (depending on impl) |

### 4.3 Sliding Window Counter (approximation)
Keep counts for the current and previous fixed windows; weight the previous by how much of it still overlaps the sliding window:

```
estimated = count_current + count_previous × (1 − elapsed_in_current / window_size)
```
Example: limit 100/min, 15 s into the current minute, previous minute had 80, current has 30:
`30 + 80 × (1 − 15/60) = 30 + 60 = 90` → allow.

| Pros | Cons |
|---|---|
| O(1) memory (2 counters), smooths boundary bursts | Approximate (assumes previous window's requests were evenly spread). Cloudflare measured ~0.003% wrongly allowed/blocked: excellent in practice |

### 4.4 Token Bucket
Bucket holds up to `capacity` tokens; refills at `rate` tokens/s. Each request takes a token; empty → reject.
Implementation is lazy: store `(tokens, last_refill_ts)`; on request compute `tokens = min(capacity, tokens + elapsed × rate)`.

| Pros | Cons |
|---|---|
| **Allows controlled bursts** (up to capacity) while enforcing an average rate | Two parameters to tune |
| O(1) memory, simple | |
| Used by AWS, Stripe, most API gateways | |

### 4.5 Leaky Bucket
Requests enter a FIFO queue processed at a constant rate; overflow is dropped.

| Pros | Cons |
|---|---|
| Perfectly **smooth output** rate (good for protecting a fragile downstream) | Bursts are queued → added latency; old requests can starve new ones |

### 4.6 Which to pick?
| Need | Algorithm |
|---|---|
| Public API, allow short bursts | **Token bucket** (default answer) |
| Smooth "N per window", low memory | **Sliding window counter** |
| Exactness for low limits (e.g. 5 login attempts/15 min) | Sliding window log |
| Shape traffic to a downstream (e.g. send ≤ 50 SMS/s to provider) | Leaky bucket / queue |
| Quick & simple, boundary burst acceptable | Fixed window |

---

## 5. High-Level Architecture

```
 Client ──► CDN/Edge (coarse per-IP limits, DDoS) ──► API Gateway ─────────────► Backend services
                                                       │   ▲
                                         1. check(key) │   │ allow / deny (+ remaining, reset)
                                                       ▼   │
                                           ┌──────────────────────────┐
                                           │ Rate Limiter (library in │
                                           │ gateway, or a sidecar /  │
                                           │ standalone service)      │
                                           └───┬───────────────┬──────┘
                              atomic Lua script│               │ rules (cached locally,
                                               ▼               │ hot-reloaded)
                                  ┌───────────────────────┐    ▼
                                  │ Redis Cluster         │  ┌───────────────────┐
                                  │ (sharded by limit key)│  │ Rules config store│
                                  └───────────────────────┘  │ (etcd / DB / YAML)│
                                                             └───────────────────┘
          Denials & metrics ──► Kafka ──► monitoring / abuse detection
```

### 5.1 Rules configuration
```yaml
- domain: public_api
  descriptors:
    - key: plan
      value: free
      rate_limit: { unit: minute, requests_per_unit: 100, burst: 20 }
    - key: plan
      value: pro
      rate_limit: { unit: minute, requests_per_unit: 5000, burst: 500 }
- domain: auth
  descriptors:
    - key: endpoint
      value: /login
      rate_limit: { unit: 15m, requests_per_unit: 5 }     # per IP + username
```
Rules are pulled by every limiter instance and cached in memory; changes propagate via watch (etcd) or polling: no redeploys.

### 5.2 Response contract
```http
HTTP/1.1 429 Too Many Requests
Retry-After: 12
X-RateLimit-Limit: 100
X-RateLimit-Remaining: 0
X-RateLimit-Reset: 1793577600
```
Successful responses also carry `X-RateLimit-Remaining` so well-behaved clients self-throttle.

---

## 6. Deep Dive #2: Making It Correct in a Distributed System

### 6.1 The race condition
Two gateway servers handle the same user simultaneously:
```
Server A: GET count → 99          Server B: GET count → 99
Server A: 99 < 100 → allow, SET 100
                                  Server B: 99 < 100 → allow, SET 100   ← two requests counted as one
```
**Fix: make check-and-update atomic** on the counter's owner:
- For counters: `INCR` is atomic; compare the *returned* value against the limit.
- For token bucket / sliding window: run the whole read-modify-write as a **Redis Lua script** (executes atomically on the shard).

### 6.2 Token bucket in Redis (Lua)
```lua
-- KEYS[1] = bucket key
-- ARGV[1] = capacity, ARGV[2] = refill rate (tokens/sec), ARGV[3] = tokens requested
local capacity  = tonumber(ARGV[1])
local rate      = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

local t   = redis.call('TIME')                       -- use Redis clock, not app servers' (avoids clock skew)
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local state  = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1]) or capacity
local ts     = tonumber(state[2]) or now

tokens = math.min(capacity, tokens + (math.max(0, now - ts) / 1000) * rate)

local allowed = 0
if tokens >= requested then
  tokens  = tokens - requested
  allowed = 1
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / rate * 1000) + 1000)  -- idle buckets disappear
return { allowed, math.floor(tokens) }
```
Points to call out:
- **Single round trip**, atomic, O(1).
- **Server-side clock** (`TIME`) avoids skew between app servers.
- **TTL** = time to refill fully; an expired bucket is equivalent to a full bucket, so we don't store idle users.

### 6.3 Centralized vs local vs hybrid
| Model | How | Accuracy | Latency | Failure mode |
|---|---|---|---|---|
| **Centralized** (Redis) | Every check hits Redis | High | +1 RTT (~0.5–1 ms) | Redis outage → must fail open |
| **Local only** | Each server limits `limit / N` in memory | Poor (uneven LB, N changes) | ~0 | None |
| **Hybrid / async sync** | Local counters; periodically (e.g. every 100 ms) push deltas to Redis and pull global totals | Slightly over-admits in the sync window | ~0 | Degrades gracefully |
| **Sticky routing** | Consistent-hash each key to one limiter node, which keeps state in memory | High | Low | Node loss resets those keys' counters (acceptable) |

**Default answer**: centralized Redis + Lua. Mention **hybrid** for very high QPS or when the extra RTT matters, and **local "deny cache"**: once a key is over the limit, cache the denial locally until reset, so abusive clients don't even reach Redis.

### 6.4 Multiple rules per request
A request may match "10/s burst" *and* "1000/hour". Evaluate all in **one Lua script** (keys on the same shard via hash tags `{user:42}:sec`, `{user:42}:hour`), so you never consume from one bucket while being rejected by another.

---

## 7. End-to-End Request Flow
```
1. Request arrives at gateway; auth resolves identity (user_id, plan, api_key)
2. Limiter builds descriptors: [(plan=free,user=42), (endpoint=/search,user=42), (ip=1.2.3.4)]
3. Local deny-cache check → if denied & not yet reset → 429 immediately (no network)
4. Look up matching rules (in-memory)
5. One Redis call per shard: EVALSHA token_bucket {user:42}... → allowed?, remaining
   - Redis timeout (e.g. > 5 ms) or error → FAIL OPEN (allow) + emit metric
6. allowed → forward to backend, attach X-RateLimit-* headers
   denied  → 429 + Retry-After; log denial event to Kafka (async)
```

---

## 8. Scaling, Failures & Edge Cases
| Issue | Handling |
|---|---|
| **Redis shard down** | Replica failover (Sentinel/Cluster). During failover: fail open, or fall back to conservative local limits. Losing counters just gives some users a fresh bucket: harmless. |
| **Fail open vs closed** | **Open** for general APIs (availability first). **Closed** for security-critical limits (login attempts, OTP sends, payments), where abuse cost > outage cost. |
| **Hot key** (one client blasting 100 K req/s) | Local deny cache absorbs it after the first rejection; Redis sees ~1 check per server per reset period. |
| **Multi-region** | Option A: independent per-region limits (simple; a client spread across regions gets more). Option B: local enforcement + async cross-region sync of counts (approximate global). Strong global consistency costs a cross-region RTT per request: too slow. |
| **Clock skew** | Use Redis `TIME` inside scripts, not app server clocks. |
| **Clients behind NAT / shared IP** | IP limits hurt many innocent users (offices, mobile carriers). Prefer user/API-key limits; keep IP limits loose and for unauthenticated traffic only. |
| **Retry storms** | Return `Retry-After`; recommend clients use exponential backoff + jitter. |
| **Distributed cost of rejected requests** | Reject as early as possible (edge → gateway) so rejected traffic consumes minimal resources. |

---

## 9. Monitoring
- Allowed vs throttled rate per rule / per key tier
- Limiter latency p99, Redis CPU/ops, fail-open count (should be ~0)
- Top throttled keys (abuse detection), sudden spikes in 429s after a rule change (misconfiguration alarm)

---

## 10. Trade-off Summary
| Decision | Choice | Alternative | Why |
|---|---|---|---|
| Algorithm | Token bucket (+ sliding window counter for windowed quotas) | Fixed window / log | Bursts allowed, O(1), accurate enough |
| State | Centralized Redis Cluster + Lua | Local memory | Global correctness with ~1 ms cost |
| Atomicity | Lua script | GET + SET | Avoids races |
| Placement | API gateway (after auth) + edge IP limits | In each service | Consistency, early rejection |
| Failure | Fail open (closed for security endpoints) | Always closed | API availability matters more |
| Multi-region | Per-region limits or async sync | Global synchronous | Latency |

---

## 11. Interview Walkthrough (45 min)
1. **(5)** Clarify: client-side vs server-side, keys (user/IP/API key), rule types, accuracy needs, scale.
2. **(5)** Placement: gateway + edge.
3. **(15)** Algorithms: walk through all five with pros/cons; pick token bucket; show the fixed-window boundary problem.
4. **(10)** Distributed design: Redis, race condition, Lua script, sharding by key, rules config.
5. **(10)** Failures (fail open/closed), hot keys, multi-region, headers, monitoring.

---

## 12. Practice Questions (with short answers)
1. **Why is fixed window insufficient?** Up to 2× the limit at window boundaries.
2. **How does token bucket handle a burst of 50 when capacity is 20 and rate 10/s?** First 20 allowed instantly, then ~10/s.
3. **Two servers check the same user at once: how do you prevent double-spend?** Atomic `INCR` or a Lua script on the owning Redis shard.
4. **Redis is down. What happens?** Fail open with metrics/alerts, or fall back to per-instance local limits; security limits fail closed.
5. **How would you rate limit to 1 B keys with low memory?** TTLs so idle keys vanish; sliding window counter (2 ints); approximate structures like count-min sketch for heavy-hitter detection.
6. **How do you rate limit across 3 regions?** Usually per-region budgets (e.g. split global limit by traffic share) with async reconciliation; true global sync is too slow.
7. **Rate limiter vs. throttling a downstream?** Limiter rejects at ingress per client; downstream protection uses queues/leaky bucket/concurrency limits (bulkheads) and circuit breakers.

---

## 13. References
- Stripe Engineering, "Scaling your API with rate limiters" (2017): four limiter types used in production.
- Cloudflare, "How we built rate limiting capable of scaling to millions of domains": sliding window counter accuracy.
- Envoy proxy global rate limiting service (`envoyproxy/ratelimit`).
- *System Design Interview Vol. 1* (Alex Xu), ch. 4 "Design a Rate Limiter".
