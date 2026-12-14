# Video Streaming (YouTube) System Design (End-to-End)

> Goal: design a platform where creators upload videos and billions of viewers watch them on any device and network, starting fast and rarely buffering. Think YouTube, Netflix, TikTok, or Vimeo.

---

## 0. Why this problem matters

Video is where **bytes** dominate everything. Metadata is ordinary CRUD; the hard parts are:
- **Uploads**: multi-GB files over flaky connections → resumable, chunked uploads straight to object storage.
- **Processing**: every upload becomes dozens of files (resolutions × codecs × segments) through a **DAG of parallel transcoding jobs**.
- **Delivery**: petabytes per day of egress → a **CDN** does almost all the work, and the player adapts quality to the network (**adaptive bitrate streaming**, ABR).
- **Cost**: storage and bandwidth bills dominate, so popularity-aware decisions (which formats to make, where to cache) matter.

The single most important insight:

> **Split the system into a control plane and a data plane.** Metadata, auth, and search are a normal web service. The heavy bytes never pass through your app servers: clients upload **directly to object storage** via signed URLs, a **transcoding DAG** cuts each video into short segments at several bitrates, and viewers fetch those segments **from the CDN** using a manifest (HLS/DASH). The player picks the bitrate for each next segment based on measured bandwidth. Your servers hand out URLs; storage and CDN move the bytes.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | **Upload** videos (up to several GB), with title, description, tags, thumbnail. |
| F2 | **Process**: transcode to multiple resolutions/codecs, generate thumbnails, extract captions (optional). |
| F3 | **Watch**: stream on web, mobile, TV, with adaptive quality and seeking. |
| F4 | **Metadata**: view counts, likes, comments, channel pages. |
| F5 | **Search and recommendations** (mention; out of deep scope). |

### 1.2 Out of scope (mention)
Live streaming (sketch at the end), recommendations ML, ads, monetization, content ID/copyright matching, DRM details.

### 1.3 Non-functional
| Property | Target | Why |
|---|---|---|
| **Playback start** | < 1–2 s time-to-first-frame | Users abandon slow starts. |
| **Rebuffering** | < 1% of watch time | The #1 quality metric. |
| **Availability** | Very high for playback; upload processing can be minutes late | Watching is the core experience. |
| **Durability** | Never lose an original upload | Creators can't always re-upload. |
| **Scale** | Billions of views/day, PB/day egress | |
| **Consistency** | Eventual for view counts, likes | Exact counts in real time aren't needed. |

---

## 2. Back-of-the-envelope estimation
Assumptions: **1 B DAU**, each watches **5 videos/day**, ~5 min each; **500 hours** of video uploaded per minute (YouTube's public figure).

| Metric | Value |
|---|---|
| Views/day | 5 B → **~58 K views/s** avg |
| Watch bandwidth | Avg bitrate ~3 Mbps (mix of 480p–1080p); 5 B × 5 min × 60 s × 3 Mbps / 8 ≈ **560 PB/day** |
| Peak egress | ~**100+ Tbps** → only possible with a massive CDN with ISP-embedded caches |
| Upload volume | 500 h/min × 60 × 24 = **720 K hours/day**; original ~1 GB/hour (compressed) ≈ **720 TB/day** originals |
| Transcoded storage | ~6 renditions × 2 codecs ≈ 2–3× the original size → **~2 PB/day** of new storage |
| Read:write ratio | Very read-heavy, roughly 100:1+ by views |

What the numbers tell you:
- **Egress is the whole game.** You cannot serve 100 Tbps from a few data centers; you need a CDN, ideally boxes inside ISPs (Netflix Open Connect, Google Global Cache).
- **Storage grows by PBs/day** → tiered storage (hot/warm/cold) and selective encoding (don't make 4K AV1 for a video with 10 views).
- **Transcoding is massively parallel CPU/GPU work**: 720 K hours/day of video × many renditions.

---

## 3. API Design

### 3.1 Upload (resumable)
```
POST /v1/videos                         → create a draft
{ "title": "...", "description": "...", "size_bytes": 4294967296, "content_type": "video/mp4" }
→ 201 { "video_id": "v_9x2", "upload_session": "us_123",
        "upload_url": "https://upload.example.com/us_123", "chunk_size": 8388608 }

PUT  {upload_url}  Content-Range: bytes 0-8388607/4294967296   (repeat per chunk)
GET  {upload_url}/status  → { "received_up_to": 251658240 }    (resume after failure)
POST /v1/videos/v_9x2/complete          → triggers processing, 202
```
Alternative: the server returns **pre-signed S3 multipart URLs** per chunk, and the client uploads straight to object storage. Same idea: bytes bypass the app servers.

### 3.2 Watch
```
GET /v1/videos/v_9x2                     → metadata + status (processing/ready) + manifest URL
GET https://cdn.example.com/v_9x2/master.m3u8?token=...  → HLS master playlist
GET https://cdn.example.com/v_9x2/720p/seg_00042.m4s?token=...
```

### 3.3 Other
```
POST /v1/videos/{id}/views   (batched beacons: watch time, quality, rebuffer events)
POST /v1/videos/{id}/like
GET  /v1/videos/{id}/comments?cursor=
GET  /v1/search?q=
```

---

## 4. Data Model

```
videos (sharded SQL / Vitess, key = video_id)
  video_id, channel_id, title, description, tags, duration_s, status
  (uploading/processing/ready/failed/blocked), visibility, created_at,
  original_object_key, manifest_url, thumbnail_url

renditions
  video_id, codec (h264/vp9/av1), resolution, bitrate, segment_count, storage_tier, object_prefix

channels, users, subscriptions        (SQL)
comments                              (wide-column, key = video_id, cluster by time)
view_counts / likes                   (counters: aggregated asynchronously)
upload_sessions                       (KV with TTL: session_id → received ranges)

Object storage
  originals/{video_id}                (cold tier after processing, kept forever)
  renditions/{video_id}/{codec}_{res}/seg_{n}.m4s
  renditions/{video_id}/master.m3u8, {res}.m3u8
  thumbnails/{video_id}/...
```

YouTube famously runs metadata on **MySQL + Vitess** (sharding layer). Metadata is small (KBs per video) and relational; the blobs live in object storage.

---

## 5. High-Level Architecture

```
                         ┌──────────────────── CONTROL PLANE ────────────────────┐
 Creator ── API ──►  API gateway ──► Video service (metadata DB) ──► Kafka: video.uploaded
   │                                     │ signed upload URLs                │
   │ chunks (resumable)                  ▼                                   ▼
   └──────────────────────────► Object storage (originals)      ┌───────────────────────┐
                                         │                      │ Processing orchestrator│
                                         └─────── read ────────►│  builds DAG per video  │
                                                                └──────────┬────────────┘
                                                                           ▼
                                             Task queue ──► Transcode workers (CPU/GPU fleet)
                                                            split → encode segments in parallel
                                                            → package HLS/DASH → thumbnails
                                                                           │
                                                                           ▼
                                                          Object storage (renditions)  ──origin──┐
                                                                           │                     │
                                                        video.ready event → metadata status      │
                                                                                                 ▼
 Viewer ── GET metadata ──► API ──► Video service (cache)                       CDN (edge + ISP caches)
   │                                                                                      ▲
   └──────── manifest + segments (signed URLs) ──────────────────────────────────────────┘
   │
   └── playback beacons ──► Kafka ──► stream aggregation ──► view counts, QoE dashboards, recs
```

### Components
- **Video service**: metadata CRUD, upload session creation, signing URLs, status.
- **Object storage**: originals + renditions. Durable (11 nines), cheap, tiered.
- **Processing orchestrator**: turns "video uploaded" into a DAG of tasks and tracks completion.
- **Transcode workers**: stateless, autoscaled, spot/preemptible instances (tasks are retryable).
- **CDN**: serves manifests and segments. The origin is object storage (often through an origin shield layer).
- **Analytics pipeline**: view counts, watch time, QoE (quality of experience) metrics.

---

## 6. Deep Dive #1: Uploads

- **Chunked + resumable**: split into 5–16 MB chunks; the server records which ranges arrived; on network failure the client asks "where did we stop?" and continues. Mobile uploads fail all the time; restarting a 4 GB upload from zero is unacceptable.
- **Direct to storage** via pre-signed URLs (S3 multipart upload). App servers only handle small JSON.
- **Parallel chunk upload** for speed on good connections.
- **Integrity**: per-chunk checksum (MD5/CRC32C) verified by storage; final checksum of the assembled file.
- **Upload sessions expire** (e.g. 7 days); abandoned multipart uploads are cleaned up by lifecycle rules.
- On complete: validate container/codec with a quick probe (ffprobe), then emit `video.uploaded`.
- **Optimization**: start processing before the upload finishes (transcode chunks as they arrive), which cuts time-to-publish for long videos.

---

## 7. Deep Dive #2: Transcoding Pipeline

### 7.1 Why transcode at all?
- Originals come in any codec/container/bitrate; devices support a limited set.
- Viewers have 1 Mbps to 1 Gbps; one bitrate can't serve everyone.
- Streaming needs **short segments** (2–6 s) with keyframes at segment boundaries so players can switch quality and seek.

### 7.2 The output: a bitrate ladder
| Rendition | Resolution | Bitrate (H.264 approx.) |
|---|---|---|
| 144p | 256×144 | 0.1 Mbps |
| 360p | 640×360 | 0.7 Mbps |
| 480p | 854×480 | 1.2 Mbps |
| 720p | 1280×720 | 2.5–4 Mbps |
| 1080p | 1920×1080 | 4.5–6 Mbps |
| 4K | 3840×2160 | 15–25 Mbps |

Plus multiple codecs: **H.264** (works everywhere), **VP9/AV1** (30–50% smaller for the same quality, but expensive to encode and not supported everywhere). Netflix uses **per-title / per-shot encoding**: a cartoon needs far fewer bits than a sports match, so the ladder is tuned per video.

### 7.3 The DAG
```
                 ┌──► audio extract ──► audio encode (AAC/Opus) ─────────────┐
 original ──► probe/validate ──► split into GOP-aligned chunks (~10 s)        │
                 │                     │                                       │
                 │          ┌──────────┼──────────┬───────────┐                │
                 │          ▼          ▼          ▼           ▼                │
                 │      encode     encode     encode      encode   (chunk × rendition,
                 │      c1@360p    c1@720p    c2@360p     ...       thousands of tasks in parallel)
                 │          └──────────┴────┬─────┴───────────┘                │
                 │                          ▼                                  │
                 │                 merge/package segments (fMP4/CMAF) ◄────────┘
                 │                          ▼
                 │                 write HLS/DASH manifests
                 ├──► thumbnails (sprite sheet for scrubbing preview)
                 ├──► captions (speech-to-text), content moderation, content ID
                 ▼
            mark video READY (when minimum renditions are done)
```

Key ideas:
- **Split by time** into chunks and encode chunks **in parallel** on many workers: a 2-hour movie finishes in minutes instead of hours.
- **Tasks are idempotent and retryable**: output keys are deterministic (`{video}/{codec}_{res}/chunk_{n}`), so a re-run overwrites with identical output. That makes cheap spot instances safe to use.
- **Orchestrator** stores DAG state (task status) in a DB; workers pull from a task queue; a task that doesn't heartbeat is re-queued. (Tools: Temporal, AWS Step Functions, or in-house; Netflix calls theirs Cosmos.)
- **Publish early**: mark ready once 360p/720p H.264 are done; higher resolutions and AV1 finish later and are added to the manifest.
- **Popularity-aware encoding**: encode expensive codecs (AV1) and 4K only for videos that get views. Most uploads get few views, and encoding cost is significant.

### 7.4 Packaging
- **HLS** (Apple, `.m3u8`) and **DASH** (`.mpd`) are both manifests listing segments. **CMAF** (fragmented MP4) lets one set of segments serve both, halving storage.
- The **master manifest** lists renditions; each **media playlist** lists segment URLs.

---

## 8. Deep Dive #3: Playback and Adaptive Bitrate

```
master.m3u8
  #EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=640x360
  360p/index.m3u8
  #EXT-X-STREAM-INF:BANDWIDTH=2800000,RESOLUTION=1280x720
  720p/index.m3u8
  ...
720p/index.m3u8
  #EXTINF:4.0, seg_00001.m4s
  #EXTINF:4.0, seg_00002.m4s
```

Player loop:
1. Fetch master manifest; start with a **low-ish rendition** for fast startup (or one based on the last known bandwidth).
2. Download segments ahead to fill a **buffer** (e.g. 10–30 s).
3. After each segment, estimate throughput (bytes / download time) and look at buffer level.
4. Choose the next segment's rendition: **throughput-based** (pick the highest bitrate below ~80% of measured bandwidth), **buffer-based** (BOLA: buffer full → go up, buffer low → go down), or hybrid.
5. Switching is seamless because all renditions share segment boundaries.

Why this works so well: the decision is made **per segment on the client**, so it adapts to changing networks (walking from Wi-Fi to 4G) without any server logic.

**Seeking**: map time → segment index (from the playlist), fetch from there. **Scrubbing previews** use the thumbnail sprite sheet.

**Startup optimizations**: preconnect to CDN, prefetch the manifest and first segment for videos likely to be clicked (top of the feed), small first segments.

---

## 9. Deep Dive #4: CDN and Storage Tiers

### 9.1 CDN
- Segments are **immutable** (content-addressed by video + rendition + index) → cache forever (`Cache-Control: max-age=31536000, immutable`). Manifests for VOD are immutable too once published.
- **Long-tail problem**: popular videos are always cached at the edge; the long tail (most videos) is rarely cached anywhere. Layers help:
  ```
  player → edge PoP (or ISP-embedded box) → regional mid-tier / origin shield → object storage
  ```
  The **origin shield** collapses misses from many edges into one origin request.
- **Proactive placement**: Netflix pre-positions tomorrow's likely-popular content to ISP boxes during off-peak hours (they know the catalog and can predict demand). YouTube relies more on reactive caching because of the huge, unpredictable catalog.
- **Access control**: signed URLs or signed cookies with expiry (and optionally IP binding) so links can't be hotlinked forever. DRM (Widevine/FairPlay) for premium content.
- **Multi-CDN**: route by cost and performance per region.

### 9.2 Storage tiers
| Data | Tier |
|---|---|
| Renditions of popular/recent videos | Standard (hot) object storage + CDN |
| Renditions of old, rarely watched videos | Infrequent-access tier; or **delete high renditions and re-transcode on demand** from the original |
| Originals | Archive/cold tier (kept forever, rarely read) |

Popularity follows a power law: a small % of videos get most views. Spending storage and encoding on the tail is waste.

---

## 10. Deep Dive #5: View Counts and Engagement

- Player sends **beacons** (start, every N seconds of playback, quality switches, rebuffers, end) to a collector → Kafka.
- **Stream processing** (Flink) aggregates views per video per minute and updates counters in a KV store/cache. Same pattern as the counters in the news feed guide: don't `UPDATE videos SET views = views + 1` per view on a hot row.
- **Fraud filtering**: only count views that pass validity rules (watched ≥ N seconds, not bot traffic). That's why YouTube counts sometimes freeze or lag.
- Watch time and QoE metrics (startup time, rebuffer ratio, average bitrate) feed dashboards, ABR tuning, and recommendations.

---

## 11. End-to-End Flows

### 11.1 Upload to watchable
1. Creator → `POST /videos` → `video_id` + upload session.
2. Client uploads 8 MB chunks to the upload endpoint / S3 multipart; resumes after a network drop.
3. `POST /complete` → status `processing` → `video.uploaded` event.
4. Orchestrator: probe, split into ~10 s chunks, schedule chunk × rendition encode tasks + audio + thumbnails + moderation.
5. When 360p/720p H.264 are packaged and manifests written → status `ready` → creator notified (notification system!).
6. Higher renditions/AV1 complete over the next minutes/hours; manifests updated.

### 11.2 Viewer presses play
1. App → `GET /videos/v_9x2` (metadata from cache) → returns signed manifest URL on the nearest CDN.
2. Player fetches `master.m3u8` (edge hit), picks 480p for quick start, downloads 2 segments → first frame in < 1 s.
3. Throughput is measured at 20 Mbps → next segments from 1080p.
4. User enters an elevator: throughput drops, buffer drains → player steps down to 360p; no stall.
5. Beacons every 10 s → Kafka → view counter after 30 s of watching.

---

## 12. Live Streaming (brief)
- Broadcaster pushes via **RTMP/SRT/WebRTC** to an ingest server → real-time transcoding into a ladder → segments written every 1–2 s → manifest updated continuously → CDN.
- Latency trade-off: classic HLS ~10–30 s; **LL-HLS / LL-DASH** with partial segments ~2–5 s; **WebRTC** < 1 s but much harder to scale to millions.
- Manifests are short-TTL (they change every segment); segments are still immutable.

---

## 13. Scaling and Failure Modes

| Failure / pressure | Mitigation |
|---|---|
| Upload interrupted | Resumable sessions; chunk-level retry |
| Transcode worker dies (spot reclaim) | Idempotent tasks with deterministic output keys; heartbeat timeout → re-queue |
| Poison video (crashes encoder) | Retry cap → mark failed, alert, notify creator |
| Processing backlog (viral upload event) | Autoscale fleet; priority queue (popular creators / short videos first); publish at low renditions first |
| CDN edge miss storm for a viral video | Origin shield coalescing; pre-warm when a video starts trending |
| CDN provider outage | Multi-CDN with DNS/steering failover |
| Metadata DB hotspot (viral video row) | Cache metadata; counters aggregated asynchronously |
| Storage cost growth | Tiering, deleting unused renditions, popularity-aware encoding |

---

## 14. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Upload path | Direct to object storage, resumable chunks | Through app servers | Frees app tier; reliable on bad networks |
| Transcoding | Split into chunks, parallel DAG | Encode whole file on one machine | Minutes instead of hours; spot-friendly |
| Delivery protocol | HLS/DASH segments over HTTP (CMAF) | Progressive download / custom protocol | Cacheable by any CDN; ABR; seeking |
| Quality adaptation | Client-side ABR per segment | Server decides | Client sees the real network |
| Codecs | H.264 for all + VP9/AV1 for popular videos | AV1 for everything | Encoding cost vs bandwidth saved |
| Caching | CDN with origin shield; ISP boxes | Serve from origin | Egress volume |
| Storage | Hot/warm/cold tiers by popularity | One tier | Power-law popularity |
| View counts | Stream aggregation, eventually consistent | Synchronous DB increment | Hot rows, fraud filtering |

---

## 15. Interview Walkthrough (45 min)
1. **(5)** Requirements: upload + watch; devices; scale; start time and rebuffering goals. Live in scope?
2. **(5)** Estimates: egress ~PB/day → CDN is mandatory; storage growth; transcode volume.
3. **(5)** APIs: resumable upload with signed URLs; metadata; manifest + segments via CDN.
4. **(10)** Architecture: control plane vs data plane; upload → storage → event → DAG → renditions → CDN.
5. **(15)** Deep dives: transcoding DAG and parallelism; ABR (HLS/DASH, bitrate ladder, player logic); CDN layers and long tail; storage tiers and cost.
6. **(5)** Failures, view counts, live streaming differences.

---

## 16. Practice Questions (with short answers)
1. **Why not stream video through your API servers?** Egress is PB/day; app servers would be the bottleneck and cost. Use signed URLs to the CDN/object storage.
2. **How do you make a 4 GB upload reliable on mobile?** Chunked, resumable uploads with a session that records received ranges; checksums per chunk; direct to storage.
3. **How do you transcode a 2-hour movie quickly?** Split at keyframes into short chunks, encode chunks × renditions in parallel across many workers, then package.
4. **What is adaptive bitrate streaming?** Video is encoded at several bitrates and cut into aligned segments; the player picks the bitrate for each segment based on throughput and buffer level.
5. **Why are segments 2–6 seconds?** Shorter = faster adaptation and startup but more requests/overhead and worse compression; 2–6 s is the usual balance.
6. **How do you serve the long tail cheaply?** Multi-tier caching with origin shield; keep fewer renditions for unpopular videos; re-transcode on demand from originals.
7. **How do you prevent hotlinking/unauthorized access?** Short-lived signed URLs/cookies on the CDN; DRM for premium content.
8. **A transcode worker dies halfway. What happens?** Task heartbeat times out, it's re-queued; output keys are deterministic so the retry just overwrites.
9. **How do you count views at YouTube scale?** Beacons → Kafka → stream aggregation with validity/fraud filters → counters in KV; eventually consistent.
10. **How does live differ from VOD?** Real-time ingest and transcode, continuously updated short-TTL manifests, latency vs scale trade-off (HLS vs LL-HLS vs WebRTC).

---

## 17. References
- Netflix Tech Blog: "Per-Title Encode Optimization", "Dynamic Optimizer" (per-shot encoding), "The Netflix Cosmos Platform".
- Netflix Open Connect overview (ISP-embedded CDN appliances).
- YouTube Engineering: Vitess (MySQL sharding), "Reimagining video infrastructure" (Argos VCU).
- Apple HLS spec (RFC 8216) and Low-Latency HLS; MPEG-DASH; CMAF.
- Spiteri et al., "BOLA: Near-Optimal Bitrate Adaptation for Online Videos" (2016).
- *System Design Interview Vol. 1* (Alex Xu), ch. 14 "Design YouTube".
