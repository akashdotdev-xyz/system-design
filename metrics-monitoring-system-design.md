# Metrics & Monitoring System Design (End-to-End)

> Goal: design a system that collects numeric metrics (CPU, latency, error rates, business KPIs) from hundreds of thousands of services and hosts, stores them as time series, serves dashboards and ad-hoc queries, and fires alerts when something breaks. Think Prometheus + Grafana, Datadog, Uber M3, Netflix Atlas, Google Monarch.

---

## 0. Why this problem matters

Every earlier guide ended with "monitor lag / error rate / latency". This one builds that monitoring. It's a very different data problem:
- **Write-heavy, append-only**: millions of data points per second, almost never updated.
- **Reads are aggregates over time ranges**: "p99 latency by region over the last 6 hours", not single-row lookups.
- **Recent data is hot, old data is cold**: so downsample and tier it.
- **Cardinality** (number of distinct series) is the silent killer, more than data volume.
- **The monitoring system must be more reliable than what it monitors**, and must still work when everything else is on fire.

The single most important insight:

> **Model metrics as time series identified by a name + label set, store them in a time-series database built for append-only writes and compressed by time (delta-of-delta timestamps, XOR-encoded values), and control cost with downsampling, retention tiers, and cardinality limits.** Ingest through a buffered pipeline (agents → Kafka → TSDB), keep recent data in memory for fast queries and alerting, roll older data up into coarser resolutions, and run the alerting evaluator as a separate, highly available path that notifies through deduplicated, grouped, routed alerts.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | Collect metrics from services/hosts: counters, gauges, histograms, with labels (service, host, region, endpoint, status). |
| F2 | Store time series; query with aggregation (sum/avg/max/rate/percentiles), grouping by labels, over time ranges. |
| F3 | Dashboards (graphs that refresh) and ad-hoc exploration. |
| F4 | **Alerting**: rules like "error rate > 5% for 5 min", notifications via PagerDuty/Slack/email, silences, grouping, escalation. |
| F5 | Retention: raw data for ~2 weeks, downsampled data for 1–2 years. |

### 1.2 Out of scope (mention)
Logs and traces (the other two "pillars": different storage, e.g. Elasticsearch/ClickHouse for logs, Jaeger/Tempo for traces), anomaly detection ML, APM auto-instrumentation.

### 1.3 Non-functional
| Property | Target |
|---|---|
| **Ingest** | ~10 M data points/s |
| **Write availability** | Never block the app; drop/buffer rather than slow producers |
| **Query latency** | Dashboards p99 < 1–2 s for last-few-hours queries |
| **Alert latency** | Detect and notify within ~1 min |
| **Reliability** | Alerting keeps working during partial outages; monitor the monitor |
| **Cost** | Storage and memory dominated by cardinality and retention; must be controlled |

---

## 2. Back-of-the-envelope estimation
Assumptions: **100 K hosts/containers**, each emitting **1,000 series**, scraped every **10 s**.

| Metric | Value |
|---|---|
| Active series | 100 K × 1,000 = **100 M series** |
| Ingest rate | 100 M / 10 s = **10 M points/s** |
| Raw point size | 16 B (8 B timestamp + 8 B float) → with Gorilla compression **~1.4 B/point** |
| Raw storage/day | 10 M × 86,400 × 1.4 B ≈ **1.2 TB/day**; 15 days ≈ **18 TB** |
| Downsampled (1-min resolution, 5 aggregates) for 1 year | 100 M × 525,600 min × ~5 × 1.4 B ≈ **~370 TB** (and 1-h resolution after 30 days is ~60× smaller) |
| In-memory index | 100 M series × ~1 KB (labels + index postings) ≈ **100 GB** across the cluster |

What the numbers tell you:
- **10 M writes/s** rules out a general-purpose DB. You need a TSDB with in-memory buffering and batch writes.
- **Compression matters enormously** (16 B → 1.4 B is ~11×).
- **Series count (cardinality) drives memory**: one engineer adding `user_id` as a label could create 100 M new series overnight.

---

## 3. Data Model

A **time series** = metric name + set of labels (dimensions) → sequence of `(timestamp, value)`.
```
http_requests_total{service="checkout", region="us-east-1", method="POST", status="500"}
   (1734200000, 18231) (1734200010, 18240) (1734200020, 18262) ...
```

Metric types:
| Type | Meaning | Typical query |
|---|---|---|
| **Counter** | Monotonic total (resets on restart) | `rate(x[5m])` |
| **Gauge** | Current value (memory, queue depth) | `avg`, `max` |
| **Histogram** | Counts in buckets (latency ≤ 10 ms, ≤ 50 ms, ...) | `histogram_quantile(0.99, ...)` |
| **Summary** | Client-side quantiles | Not aggregatable across instances (prefer histograms) |

**Why histograms over averages and client-side percentiles**: you can't average p99s across 100 hosts; you *can* sum histogram buckets and compute a global p99. Modern variants: **native/exponential histograms** (Prometheus, OpenTelemetry), **t-digest**, **HDRHistogram**, DDSketch (Datadog).

**Cardinality** = number of unique label combinations. Rules: labels must have **bounded** values (region, status, endpoint template), never unbounded ones (user_id, request_id, full URL with IDs).

---

## 4. Collection: Push vs Pull

| | Pull (Prometheus scrapes `/metrics`) | Push (agents send to a collector: StatsD, Datadog agent, OTLP) |
|---|---|---|
| Discovery | Server must discover targets (Kubernetes SD, Consul) | Targets just need the collector address |
| Health signal | Failed scrape = target is down (free `up` metric) | Missing data is ambiguous |
| Short-lived jobs | Hard (need a push gateway) | Natural |
| Firewalls/NAT | Server must reach targets | Outbound only from targets |
| Rate control | Server controls the rate | Clients can flood the collector |

Both work at scale. A common production setup: **a local agent on each host** (or sidecar) that scrapes/receives local metrics, pre-aggregates, batches, compresses, and **pushes** to the ingestion tier. Use **OpenTelemetry** as the standard format.

**Pre-aggregation at the edge**: the agent can roll up per-request data into counters/histograms every 10 s, and drop high-cardinality labels per policy. This cuts volume a lot.

---

## 5. High-Level Architecture

```
 Hosts / containers / services
  ┌────────────────────────────┐
  │ app ──/metrics or OTLP──► agent (scrape, pre-aggregate, batch, compress, buffer to disk)
  └────────────────────────────┘
                 │ push (batched)
                 ▼
        ┌─────────────────────┐
        │ Ingestion gateway    │ auth, validate, rate/cardinality limits per tenant
        └──────────┬──────────┘
                   ▼
        Kafka: metrics (partitioned by series hash)  ← buffer, replay, fan-out
            │                     │                         │
            ▼                     ▼                         ▼
 ┌────────────────────┐  ┌──────────────────────┐   ┌─────────────────────┐
 │ TSDB ingesters      │  │ Streaming rule eval   │   │ Long-term archive   │
 │ (sharded by series, │  │ (optional: alerts on  │   │ (object storage)    │
 │ replicated ×3)      │  │ the stream)           │   └─────────────────────┘
 │ in-memory head +    │  └──────────────────────┘
 │ WAL → compressed    │
 │ blocks              │──flush 2h blocks──► Object storage (S3) ◄── Compactor / downsampler
 └─────────┬──────────┘                                               (5m, 1h rollups)
           ▼
 ┌────────────────────┐        ┌──────────────────────┐
 │ Query service       │◄──────│ Dashboards (Grafana) │
 │ fan-out to shards + │       └──────────────────────┘
 │ store gateway,      │◄──────┐
 │ merge, cache results│       │
 └────────────────────┘ ┌──────┴────────────────┐
                        │ Alert evaluator (HA)   │ every 15-60 s: run rules
                        └──────────┬────────────┘
                                   ▼
                        ┌──────────────────────┐
                        │ Alert manager        │ dedupe, group, inhibit, silence, route
                        └──────────┬───────────┘
                                   ▼
                        PagerDuty / Slack / email (via notification system)
```

This is essentially the architecture of **Prometheus + Thanos/Cortex/Mimir**, Uber **M3**, and many vendors.

---

## 6. Deep Dive #1: Time-Series Storage

### 6.1 Why not a regular DB?
- 10 M inserts/s with an index on `(series, time)` → B-tree write amplification kills it.
- Data is never updated, almost never deleted individually (only whole time ranges expire), and is read in time ranges per series. A specialized layout wins by 10–100×.

### 6.2 Layout (Prometheus TSDB / Gorilla style)
```
Head block (in memory, last ~2 h)
  series_id → chunk (compressed, ~120 samples)
  WAL on disk for crash recovery
Every 2 h → write an immutable block:
  block_2026-12-14T10/
    chunks/      (compressed chunks for all series)
    index        (label → postings list of series_ids; series → chunk refs)
    meta.json    (time range, stats)
Compaction: merge small blocks into larger ones (2h → 6h → 24h ...), apply deletions, downsample
Retention: delete whole blocks older than N days (cheap)
```

### 6.3 Compression (Facebook Gorilla, 2015)
- **Timestamps**: scrape intervals are regular, so store **delta-of-delta**: 10, 10, 10, 11 → deltas 0, 0, 1 → mostly 1 bit each.
- **Values**: consecutive floats are similar; **XOR** with the previous value, encode only the meaningful bits (leading/trailing zeros compressed).
- Result: ~**1.37 bytes per point** on average vs 16 raw.

### 6.4 Inverted index for labels
Query `http_requests_total{service="checkout", status="500"}` → intersect postings lists:
```
__name__="http_requests_total" → [1, 5, 9, 12, 40, ...]
service="checkout"             → [5, 9, 77, ...]
status="500"                   → [9, 12, ...]
intersection                   → [9]
```
Same idea as a search engine's inverted index. This index is what blows up with cardinality.

### 6.5 Alternatives
Columnar stores (ClickHouse, Apache Druid, InfluxDB IOx/Parquet) also work well, especially for high-cardinality analytics; TimescaleDB adds time partitioning to Postgres. Mention them as options.

---

## 7. Deep Dive #2: Scaling Ingestion and Storage

- **Shard by series**: `hash(metric name + sorted labels) → shard` (consistent hashing). All points of one series go to one ingester, which keeps its chunk in memory.
- **Replicate** each series to 3 ingesters (write to all, query deduplicates) so an ingester crash doesn't lose recent data. Alternatively rely on Kafka replay + WAL.
- **Kafka in front**: absorbs bursts, decouples producers from TSDB hiccups, lets the alerting stream and archive consume the same data.
- **Agents buffer locally** (memory + disk) if ingestion is down, then backfill; if the buffer is full, **drop** (never block the application).
- **Multi-tenancy**: per-tenant limits on ingestion rate and **active series**; reject new series beyond the limit with a clear error. This is the main defense against cardinality explosions.
- **Long-term storage**: ingesters flush 2-h blocks to object storage; a **store gateway** serves queries for old data from S3 (with index caching). Compute and storage scale independently.

---

## 8. Deep Dive #3: Downsampling and Retention

| Age | Resolution | Stored aggregates |
|---|---|---|
| 0–15 days | Raw (10 s) | value |
| 15 days–3 months | 5 min | min, max, sum, count (→ avg), last |
| 3 months–2 years | 1 h | min, max, sum, count, last |

- A **compactor** job reads raw blocks and writes rollup blocks. Store **several aggregates**, not just the average, because "max CPU last year" can't be answered from averages.
- Counters: downsample carefully (keep counter resets in mind) so `rate()` still works.
- Histograms: sum buckets per interval; quantiles remain computable.
- The query engine automatically picks the resolution: a 1-year graph with 1,000 pixels doesn't need 3 M raw points per series.

---

## 9. Deep Dive #4: Querying

Query example (PromQL):
```
histogram_quantile(0.99,
  sum by (le, region) (rate(http_request_duration_seconds_bucket{service="checkout"}[5m])))
```
Execution:
1. **Index lookup**: find series matching the label selectors (postings intersection) on each shard.
2. **Fetch chunks** for the time range (head in memory, older blocks from disk/S3).
3. **Compute per series** (`rate` over 5-min windows).
4. **Aggregate** (`sum by le, region`): partial aggregation on each shard, final merge on the query node (map-reduce).
5. **Quantile** from merged buckets.

Speed-ups:
- **Query splitting** by time (one sub-query per day, run in parallel) and **result caching** per split (past days never change).
- **Recording rules**: precompute expensive, frequently used queries every 30–60 s into new series (e.g. `job:http_errors:rate5m`). Dashboards and alerts read the cheap precomputed series.
- **Limits**: max series touched, max samples, query timeout, so one bad dashboard can't take down the query tier.

---

## 10. Deep Dive #5: Alerting

### 10.1 Rule evaluation
```yaml
alert: CheckoutHighErrorRate
expr: sum(rate(http_requests_total{service="checkout",status=~"5.."}[5m]))
      / sum(rate(http_requests_total{service="checkout"}[5m])) > 0.05
for: 5m                  # must be true continuously for 5 min (avoid flapping)
labels: { severity: page, team: payments }
annotations: { runbook: "https://..." }
```
- The evaluator runs every rule every 15–60 s against recent data (served from ingesters' memory: fast).
- State machine per alert: `inactive → pending (condition true, waiting for "for") → firing → resolved`.
- **HA**: run 2 evaluator replicas evaluating the same rules; the alert manager **deduplicates** their notifications. Better a duplicate than a missed page.

### 10.2 Alert manager
- **Dedupe** identical alerts from replicas.
- **Group**: 200 hosts failing at once → one notification "200 instances of HostDown in us-east-1" (grouping by labels, with `group_wait`/`group_interval`).
- **Inhibit**: if "Region us-east-1 down" is firing, suppress the 500 dependent alerts.
- **Silence**: mute during maintenance.
- **Route**: by labels to the right team and channel (page vs Slack); escalation policies if not acknowledged.
- Sends through notification providers (PagerDuty, Slack, email, SMS); this is the notification system guide applied to alerts.

### 10.3 Alerting philosophy (worth saying)
- Alert on **symptoms users feel** (error rate, latency, SLO burn rate), not every cause (CPU 80%).
- **SLO burn-rate alerts** (Google SRE): page when the error budget is burning fast (e.g. 14× over 1 h), ticket when slow.
- Every page must be actionable and have a runbook.

### 10.4 Monitoring the monitor
- **Dead man's switch**: an alert that always fires ("Watchdog"); an external service pages you if it *stops* receiving it.
- A small, independent **meta-monitoring** setup (different cluster/region/vendor) that watches the main system's ingestion lag, query errors, and alert pipeline health.
- **Absent-data alerts** (`absent(up{job="checkout"})`): silence can mean the target or the pipeline is broken.

---

## 11. End-to-End Flows

### 11.1 A data point's life
1. Checkout service increments `http_requests_total{status="500"}` in process (in-memory counter, cheap).
2. Agent scrapes `/metrics` every 10 s, batches with other series, compresses, pushes to the ingestion gateway.
3. Gateway validates tenant limits → Kafka (partition by series hash).
4. Ingester for that series appends to the in-memory chunk + WAL.
5. Two hours later, the head is cut into a block and uploaded to S3; 15 days later the compactor downsamples it; after 2 years it's deleted.

### 11.2 Error spike to page
1. Deploy introduces a bug at 10:00; 5xx rate goes to 9%.
2. Evaluator (10:00:30) sees the rule true → `pending`; still true at 10:05:30 → `firing`.
3. Both evaluator replicas send to the alert manager → deduped → grouped with related alerts → routed to payments on-call via PagerDuty.
4. On-call opens the linked dashboard (queries recent data from ingesters, < 1 s), rolls back; rule resolves; "resolved" notification sent.

---

## 12. Scaling and Failure Modes

| Failure / pressure | Mitigation |
|---|---|
| Cardinality explosion (someone adds `user_id` label) | Per-tenant active-series limits, label allowlists in agents, cardinality dashboards, reject new series |
| Ingestion backlog | Kafka buffer; autoscale ingesters; agents buffer then drop oldest |
| Ingester crash | WAL replay + replicas; Kafka replay |
| Heavy query overload | Query limits, timeouts, per-tenant query concurrency, result cache, recording rules |
| Object storage slow | Cache index headers and chunks in store gateways |
| Monitoring down during incident | Separate failure domain, meta-monitoring, dead man's switch |
| Alert storm | Grouping, inhibition, rate-limited notifications |
| Clock skew from hosts | Accept points within a window of server time; reject far-future samples |

---

## 13. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Storage engine | TSDB with compressed chunks + inverted label index | Relational DB | 10 M writes/s, ~11× compression |
| Collection | Local agent with pre-aggregation, push via Kafka | Central pull of every target | Scales, buffers, controls cardinality at the edge |
| Percentiles | Histograms (aggregatable) | Client-side summaries / averages | Can compute global p99 |
| Retention | Raw short + downsampled long (min/max/sum/count) | Raw forever | Cost; long-range queries don't need raw |
| Sharding | By series hash, replicated | By metric name | Even load; one series stays on one node |
| Old data | Blocks in object storage + store gateway | Local disks only | Cheap, durable, compute/storage separation |
| Expensive queries | Recording rules + query result cache | Compute on every refresh | Dashboards and alerts stay fast |
| Alerting HA | Duplicate evaluators + dedupe in alert manager | Single evaluator | Missing a page is worse than a duplicate |
| Consistency | Eventual, best-effort ingestion | Strong | Monitoring prefers availability; a lost point is fine |

---

## 14. Interview Walkthrough (45 min)
1. **(5)** Requirements: metrics only (not logs/traces), scale, retention, alerting, query patterns.
2. **(5)** Estimates: 100 M series, 10 M points/s, compression, cardinality.
3. **(5)** Data model: name + labels, counters/gauges/histograms, cardinality rules; push vs pull.
4. **(10)** Architecture: agents → gateway → Kafka → ingesters (sharded, replicated) → blocks in S3; query service; alert evaluator + alert manager.
5. **(15)** Deep dives: TSDB layout and Gorilla compression; inverted index; downsampling; query fan-out and recording rules; alerting pipeline.
6. **(5)** Failure modes: cardinality explosion, monitoring the monitor.

---

## 15. Practice Questions (with short answers)
1. **Why not store metrics in MySQL/Postgres?** 10 M append-only writes/s and time-range scans per series; B-tree indexes and row overhead are far too expensive. A TSDB compresses ~11× and writes in batches.
2. **What is cardinality and why does it matter?** The number of unique label combinations (series). Memory and index size scale with it; unbounded labels like user_id explode it.
3. **How does Gorilla compression work?** Delta-of-delta encoding for regular timestamps, XOR encoding for similar consecutive float values.
4. **Push or pull?** Pull gives a free health signal and server-controlled rate; push suits short-lived jobs and NAT. At scale, local agents scrape and push batched data.
5. **How do you compute a global p99 latency?** Use histograms: sum bucket counts across instances, then compute the quantile. Averaging per-host p99s is wrong.
6. **How do you keep year-long dashboards fast?** Downsampled rollups (5 min, 1 h) with min/max/sum/count; the query engine picks the coarsest resolution that fits the graph.
7. **How do you avoid alert floods?** Group alerts by labels, inhibit dependent alerts, rate-limit notifications, and alert on symptoms/SLO burn rates.
8. **How do you know the monitoring system itself is down?** Dead man's switch alert monitored by an external service, and independent meta-monitoring.
9. **What happens if ingestion is down for 10 minutes?** Agents buffer to disk and backfill; Kafka absorbs bursts; if buffers overflow, drop data rather than block apps.
10. **How do you make an expensive dashboard query cheap?** Recording rules precompute it every minute into a new series; cache results for past time ranges.

---

## 16. References
- Pelkonen et al., "Gorilla: A Fast, Scalable, In-Memory Time Series Database" (Facebook, VLDB 2015).
- Fabian Reinartz, "Writing a Time Series Database from Scratch" (Prometheus TSDB v2 design, 2017).
- Prometheus documentation: data model, metric types, histograms, alerting rules, Alertmanager.
- Thanos / Cortex / Grafana Mimir architecture docs.
- Uber Engineering: "M3: Uber's Open Source, Large-scale Metrics Platform".
- Netflix Tech Blog: "Introducing Atlas".
- Google, "Monarch: Google's Planet-Scale In-Memory Time Series Database" (VLDB 2020).
- *Site Reliability Engineering* (Google), ch. 6 "Monitoring Distributed Systems"; *SRE Workbook*, "Alerting on SLOs".
- *System Design Interview Vol. 2*, ch. 5 "Metrics Monitoring and Alerting System".
