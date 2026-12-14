# Web Crawler System Design (End-to-End)

> Goal: design a distributed crawler that downloads billions of web pages to feed a search index (Googlebot, Bingbot, Common Crawl). Start from seed URLs, fetch pages, extract links, and keep going, **politely, without duplicates, and while prioritizing pages that matter**.

---

## 0. Why this problem matters

A crawler looks like a simple BFS loop, but at web scale every line of that loop breaks:
- **The frontier (queue of URLs to visit) has billions of entries** and needs priority *and* per-host fairness.
- **Politeness**: you must not hammer any single website, which conflicts with wanting maximum throughput.
- **Dedupe**: the same URL appears millions of times; the same content lives at many URLs.
- **The web is adversarial and messy**: spider traps, infinite calendars, malformed HTML, slow servers, redirects loops.
- **It never ends**: pages change, so the crawler must decide what to **re-crawl** and when.

It introduces **Bloom filters**, **consistent hashing of work by host**, and **two-level queues (priority × politeness)**.

The single most important insight:

> **Partition everything by host.** Assign each hostname to exactly one crawler worker (consistent hashing), so that worker alone owns that host's queue, its rate limit, its `robots.txt`, and its DNS cache. Politeness becomes a local timer instead of a distributed lock, and the URL frontier becomes **front queues for priority** feeding **back queues for per-host politeness**. Dedupe URLs with a sharded seen-set (Bloom filter + exact store) and content with fingerprints.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | Given seed URLs, fetch pages over HTTP(S), extract links, and enqueue new URLs. |
| F2 | Store fetched content (HTML) for downstream indexing. |
| F3 | **Politeness**: obey `robots.txt` and limit request rate per host. |
| F4 | **Dedupe** URLs (don't fetch the same URL twice per crawl cycle) and **content** (detect identical/near-identical pages). |
| F5 | **Prioritize** important pages (high PageRank, popular domains, freshly changed). |
| F6 | **Re-crawl** pages periodically based on how often they change. |
| F7 | Handle HTML only (extensible to PDFs, images later). |

### 1.2 Out of scope (mention)
Indexing, ranking, rendering JavaScript-heavy pages (mention a headless-browser tier), login-protected content, the deep web.

### 1.3 Non-functional
| Property | Target |
|---|---|
| **Scale** | ~1 B pages/month (and design should scale 10×) |
| **Politeness** | ≤ 1 request per host every few seconds by default, respect `Crawl-delay` |
| **Robustness** | Survive traps, bad HTML, timeouts, crashes of workers without losing the frontier |
| **Extensibility** | Pluggable content processors (HTML parser, PDF, image, dedupe, URL filters) |
| **Efficiency** | Maximize pages/s within politeness; don't waste fetches on duplicates or junk |

---

## 2. Back-of-the-envelope estimation

| Metric | Value |
|---|---|
| Pages/month | **1 B** |
| Fetch QPS | 1 B / (30 × 86,400) ≈ **400 pages/s** avg; plan for **~1,000/s** peak |
| Avg page size | ~**500 KB** uncompressed HTML+headers (~100 KB compressed) |
| Storage/month | 1 B × 100 KB compressed ≈ **100 TB/month**; 5-year retention of versions ≈ **6 PB** |
| Bandwidth | 1,000 pages/s × 500 KB ≈ **500 MB/s ≈ 4 Gbps** |
| URLs discovered | ~50 links/page → **50 B links/month**, mostly duplicates |
| URL seen-set | 10 B unique URLs × ~8 B fingerprint ≈ **80 GB** (fits sharded in memory/SSD) |
| Distinct hosts | ~**100–300 M** |

What the numbers tell you:
- **Fetching is network- and latency-bound, not CPU-bound.** One fetch takes 100 ms to several seconds; to do 1,000/s you need **thousands of concurrent connections** (async I/O), spread across many machines.
- **Link extraction produces 50× more URLs than you fetch**, so the dedupe check is the hottest operation in the system.
- **Politeness limits per-host throughput** to ~0.3–1 page/s, so you need **many hosts in flight concurrently** (thousands) to reach 1,000 pages/s.

---

## 3. The Basic Loop (and why it breaks)

```
frontier = [seeds]
while frontier:
    url = frontier.pop()
    if seen(url): continue
    html = fetch(url)
    store(html)
    for link in extract_links(html):
        frontier.push(normalize(link))
```

| Line | What breaks at scale |
|---|---|
| `frontier.pop()` | Billions of URLs: doesn't fit in memory; FIFO ignores priority; pops 1,000 URLs from the same host in a row → you DDoS it. |
| `seen(url)` | 50 B checks/month on a 10 B set. |
| `fetch(url)` | Slow servers, DNS latency, traps, robots rules. |
| `store(html)` | 100 TB/month; duplicate content. |
| `extract_links` | Relative URLs, session IDs, infinite URL spaces. |

The rest of the guide fixes each line.

---

## 4. High-Level Architecture

```
        Seed URLs / re-crawl scheduler
                   │
                   ▼
┌───────────────────────────────────────────┐
│ URL Frontier (sharded by host hash)        │
│  front queues: priority 1..N               │
│  back queues: one per host, + ready-heap   │◄─────────────────────────┐
│  (disk-backed; in-memory heads)            │                          │
└───────────────┬───────────────────────────┘                          │
                │ next URL whose host is "ready"                         │
                ▼                                                        │
┌───────────────────────────┐   ┌──────────────┐                        │
│ Fetcher workers (async)   │──►│ DNS resolver │ (local cache)          │
│  robots.txt check (cache) │   └──────────────┘                        │
│  HTTP GET, timeouts,      │                                           │
│  redirects, size caps     │                                           │
└───────────┬───────────────┘                                           │
            ▼                                                            │
┌───────────────────────────┐    ┌─────────────────────────┐            │
│ Content processor         │───►│ Content store (S3/HDFS, │──► Indexer │
│  content dedupe (SimHash) │    │ WARC files) + metadata  │            │
│  parse HTML, extract links│    └─────────────────────────┘            │
└───────────┬───────────────┘                                           │
            ▼                                                            │
┌───────────────────────────┐   ┌───────────────────────────┐          │
│ URL filter + normalizer   │──►│ URL seen? (Bloom + KV,     │── new ──┘
│  blocklist, trap rules,   │   │ sharded by URL hash)       │   (routed to the
│  scope rules              │   └───────────────────────────┘    owner shard of
└───────────────────────────┘                                    the URL's host)
```

### Components
- **URL Frontier**: decides *what to fetch next*. The heart of the crawler (§5).
- **Fetchers**: async HTTP clients (thousands of connections per machine), with robots check, timeouts, max size, redirect limit.
- **DNS resolver**: DNS lookups take 10–200 ms and public resolvers rate-limit you; run a **local caching resolver** per worker/rack.
- **Content processor**: content-level dedupe, parsing, link extraction. CPU-bound, so scaled separately from fetchers.
- **URL filter/normalizer**: canonicalize, drop junk, detect traps.
- **URL seen-set**: has this URL ever been enqueued? (§6).
- **Content store**: compressed page blobs (WARC format) + metadata table (url, fetch time, status, hash, size).

In practice a crawler node often bundles frontier shard + fetcher + parser for its hosts, with cross-node messaging only for URLs whose host belongs to another node.

---

## 5. Deep Dive #1: The URL Frontier

Two conflicting goals: **priority** (fetch important pages first) and **politeness** (never hit one host too often). The classic design (Mercator) uses two levels of queues.

```
          new URLs (with priority score)
                    │
         ┌──────────▼──────────┐
         │ Prioritizer          │
         └─┬───────┬────────┬──┘
           ▼       ▼        ▼
       [F1 high] [F2]  ... [Fn low]      FRONT QUEUES (priority)
           │       │        │
         ┌─▼───────▼────────▼──┐
         │ Biased selector      │  picks from high-priority queues more often
         └──────────┬───────────┘
                    ▼
         ┌──────────────────────┐
         │ Back-queue router     │  host → back queue mapping table
         └─┬──────┬───────┬─────┘
           ▼      ▼       ▼
       [host A] [host B] [host C] ...    BACK QUEUES (one host each)
           │      │       │
         ┌─▼──────▼───────▼─────┐
         │ Min-heap by           │  key = earliest time host may be hit again
         │ next_allowed_time     │
         └──────────┬────────────┘
                    ▼
                 fetchers
```

How it works:
1. **Front queues**: URLs go to one of N priority queues based on a score (PageRank of the domain, link depth, freshness need, is-it-a-seed, ...).
2. **Biased selector** pulls from front queues, favoring high priority (weighted random, not strict, so low priority doesn't starve).
3. **Back queues**: each back queue holds URLs for **exactly one host**. When a back queue empties, the router refills it by pulling from front queues until it gets a URL for a new host.
4. **Ready heap**: a min-heap keyed by `next_allowed_time[host]`. A fetcher pops the host whose time has come, takes one URL from its back queue, fetches, then pushes the host back with `now + delay`.
5. **Delay** = `max(robots Crawl-delay, k × last_response_time, default)`. Using a multiple of the last response time (e.g. 10×) automatically backs off from slow (overloaded) servers.

Rule of thumb: keep ~3× more back queues than fetcher threads, so there's always a ready host.

### 5.1 Storage
The frontier holds billions of URLs, so it can't live in memory. Keep queue **heads and tails in memory** and the middle on disk (append-only files, RocksDB, or Kafka partitions). Reads and writes are sequential, which disks handle well.

### 5.2 Distributing the frontier
- **Shard by host**: `owner = consistent_hash(hostname) → crawler node`. All URLs of a host live on one node, so politeness, robots cache, and DNS cache are local.
- When a parser on node A extracts a link to a host owned by node B, it sends the URL to B (batched).
- **Consistent hashing** means adding/removing nodes only moves ~1/N of hosts.
- Hot domains (wikipedia.org, a huge CDN host) still get one owner, but politeness caps their rate anyway, so skew is bounded. For giant sites with permission to crawl faster, split by subdomain.

---

## 6. Deep Dive #2: URL Dedupe and Normalization

### 6.1 Normalize first
`http://Example.com:80/a/../b/?utm_source=x&id=3#top` and `http://example.com/b/?id=3` are the same page. Normalize:
- Lowercase scheme and host; remove default ports; resolve `.` and `..`; remove fragments (`#...`).
- Sort query params; strip known tracking params (`utm_*`, `fbclid`, session IDs).
- Respect `<link rel="canonical">` once the page is fetched.

### 6.2 Seen-set
Check every extracted URL: "have we enqueued this before?" 50 B checks/month against a ~10 B set.
- Store a **64-bit fingerprint** of the normalized URL (not the string).
- **Bloom filter** in memory in front of an exact store:
  - Bloom says "not seen" → definitely new → enqueue and add.
  - Bloom says "maybe seen" → check the exact store (RocksDB/KV), or just accept the small false-positive rate and skip it.
- A Bloom filter with 1% false-positive rate needs ~**9.6 bits/element**: 10 B URLs ≈ **12 GB**, split across nodes. A 1% FP means 1% of new URLs are wrongly skipped, which is usually acceptable for a crawler (they'll probably be discovered again later and you can periodically rebuild the filter).
- **Shard the seen-set by URL hash** (or by host, co-located with the frontier shard; host sharding keeps the check local, which is better).

### 6.3 Content dedupe
~30% of the web is duplicate or near-duplicate content (mirrors, print versions, `?sort=` variants).
- **Exact duplicates**: hash of the normalized body (SHA-256 / 64-bit). Lookup in a hash store.
- **Near duplicates**: **SimHash** (64-bit fingerprint where similar docs differ in few bits); two pages are near-duplicates if Hamming distance ≤ 3. Google used this (Manku et al., 2007). Index fingerprints in permuted tables to find near matches quickly.
- On duplicate: store a pointer, don't index again, and **lower the priority** of URLs from that pattern.

---

## 7. Deep Dive #3: Politeness and robots.txt

- Fetch `https://host/robots.txt` before crawling a host, cache it (24 h typical), and refetch on expiry. If robots returns 5xx, assume **disallow all** temporarily; if 404, allow all.
- Parse `User-agent`, `Disallow`, `Allow`, `Crawl-delay`, and `Sitemap:` lines.
- **One connection per host at a time** (or a small number), plus delay between requests (§5).
- Identify yourself: `User-Agent: MyCrawler/1.0 (+https://example.com/bot)`; provide a contact page.
- Honor `noindex`/`nofollow` meta tags and `X-Robots-Tag` headers.
- Back off on 429/503 using `Retry-After`; repeated errors → long cooldown for the host.

Politeness is both an ethical rule and a practical one: impolite crawlers get IP-blocked.

---

## 8. Deep Dive #4: Fetching Robustly

- **Async I/O** (epoll/event loop): one machine can keep thousands of connections open. Thread-per-request doesn't scale to this.
- **Timeouts**: connect (~5 s), total (~30 s). **Max body size** (e.g. 10 MB): truncate or abort.
- **Redirects**: follow up to ~5 hops; the redirect target goes through normalization + seen-set check (it may belong to another host, so route it to its owner instead of fetching inline).
- **Conditional GETs** for re-crawls: `If-Modified-Since` / `If-None-Match`: a `304 Not Modified` saves bandwidth.
- **Compression**: send `Accept-Encoding: gzip, br`.
- **DNS**: local caching resolver; prefetch DNS for hosts about to become ready.
- **JS-heavy pages**: route a subset to a separate **headless-browser rendering tier** (Chrome); it's 10–100× more expensive, so only for important sites that need it.

---

## 9. Deep Dive #5: Spider Traps and Junk

Traps generate infinite URLs: `/calendar?month=2026-13`, `/a/b/a/b/a/b/...`, session IDs in every link, faceted search with millions of filter combinations.

Defenses:
- **Max URL length** (e.g. 2,000 chars) and **max path depth**.
- **Repeated path segments** detection (`/a/b/a/b`).
- **Per-host page budget** per crawl cycle, scaled by host importance. A small site that suddenly has 10 M URLs is probably a trap.
- **Low-value patterns**: if many pages from a URL pattern are near-duplicates, lower its priority or block the pattern.
- **Manual blocklist** and spam/malware domain lists.

---

## 10. Deep Dive #6: Re-crawl and Freshness

After the first pass, most work is re-crawling. Pages change at very different rates: a news homepage every minute, an old blog post never.

- Track per URL: `last_fetch`, `last_change`, change history.
- Estimate **change rate** (e.g. Poisson model: if it changed in 3 of last 10 visits at weekly intervals, it changes ~0.3/week).
- Schedule next visit ≈ proportional to expected change interval, weighted by importance: `priority = importance × P(changed since last fetch)`.
- Use **sitemaps** (`<lastmod>`), RSS feeds, and push protocols (IndexNow, WebSub) as cheap change signals.
- Re-crawls go through the same frontier with a computed priority; the **re-crawl scheduler** feeds due URLs in.

---

## 11. Data Model

```
url_metadata (wide-column, key = url_fingerprint)
  url, host, status (queued/fetched/error/blocked), last_fetch_at, last_change_at,
  http_status, content_hash, simhash, etag, last_modified, change_rate, priority,
  depth, discovered_from

host_metadata (key = host)
  robots_txt, robots_fetched_at, crawl_delay, ip, avg_response_ms, error_count,
  page_budget, pages_this_cycle, next_allowed_time

content store (object storage)
  WARC files ~1 GB each: [headers + compressed body] per record; indexed by (url_fp → file, offset)
```

Storing pages in large WARC files instead of one object per page avoids billions of tiny objects.

---

## 12. End-to-End Flow: one URL

1. Parser on node 3 extracts `https://Blog.Example.com/post/42?utm_source=tw`.
2. Normalize → `https://blog.example.com/post/42`. Filter: length ok, not blocklisted.
3. `hash(blog.example.com)` → owner node 7. Batched send to node 7.
4. Node 7: Bloom check → not seen → add to Bloom + seen store → prioritizer assigns score → front queue F2.
5. Back-queue router moves it to the `blog.example.com` back queue. Ready-heap says this host is next allowed at `t+2s`.
6. At `t+2s`, a fetcher pops the host. robots.txt cached (allows `/post/`). DNS from local cache. `GET` with gzip.
7. 200 OK, 80 KB. Content hash → not a duplicate. Write to WARC buffer + `url_metadata`. Push `next_allowed_time = now + max(2s, 10 × 150ms)`.
8. Parser extracts 60 links → back to step 1 for each.
9. Re-crawl scheduler later computes when to revisit based on observed change rate.

---

## 13. Scaling and Failure Modes

| Failure / pressure | Mitigation |
|---|---|
| Crawler node dies | Its frontier shard is on durable disk/replicated (or in Kafka); consistent hashing reassigns its hosts to neighbors, which load the shard |
| Duplicate fetch after crash | Acceptable (at-least-once); content hash makes it harmless downstream |
| Seen-set grows too large | Bloom filters rebuilt per crawl cycle; exact store on SSD; shard more |
| Hot host / huge site | Politeness caps it; per-host budget; split by subdomain if permitted |
| DNS bottleneck | Local caching resolvers, prefetch |
| Slow/hanging servers | Strict timeouts; async I/O so one slow host doesn't block others; adaptive delay |
| Traps | Depth/length limits, budgets, pattern detection |
| Getting blocked | Strict robots, adaptive delay, identifiable UA, contact page |
| Storage cost | Compress, dedupe content, keep only latest N versions for low-value pages |

Scaling knobs: more fetcher nodes (bounded by number of distinct ready hosts), more parser capacity (CPU), more frontier/seen-set shards (memory/disk). Geographically distribute fetchers to be close to hosts (lower latency, more throughput per connection).

---

## 14. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Traversal | Priority-based with politeness | Pure BFS / DFS | BFS hammers hosts; DFS falls into traps; priority gets important pages first |
| Work partitioning | By host (consistent hashing) | By URL hash | Politeness, robots, DNS all local; no distributed locks |
| URL seen-set | Bloom + exact store | Exact DB lookup only | 50 B checks/month; Bloom answers most in memory |
| Bloom false positives | Accept (~1%) | Always confirm in store | Missing 1% of new URLs is cheap; they'll be rediscovered |
| Content dedupe | Exact hash + SimHash | None | ~30% duplicate content; saves storage and index work |
| Frontier storage | Disk-backed queues, in-memory heads | All in memory / DB | Billions of entries; sequential I/O is cheap |
| Fetch model | Async I/O | Thread per request | Thousands of concurrent slow connections |
| JS rendering | Separate tier for selected sites | Render everything | 10–100× cost |
| Page storage | Big WARC files | One object per page | Billions of tiny objects are expensive |

---

## 15. Interview Walkthrough (45 min)
1. **(5)** Requirements: purpose (search index?), scale (1 B pages/month), HTML only, politeness, freshness.
2. **(5)** Estimates: ~400–1,000 pages/s, 100 TB/month, 50 B links, network-bound.
3. **(5)** Basic loop and why each line breaks.
4. **(10)** Architecture: frontier → fetchers (DNS, robots) → store → parser → filter → seen-set → frontier. Partition by host.
5. **(15)** Deep dives: frontier front/back queues + ready heap; URL dedupe with Bloom filters; content dedupe with SimHash; politeness/robots; traps; re-crawl scheduling.
6. **(5)** Failures and scaling: node failure + consistent hashing, DNS, slow servers.

---

## 16. Practice Questions (with short answers)
1. **How do you avoid overloading a website?** Assign each host to one worker; one back queue per host; min-heap of next allowed fetch time; delay from robots `Crawl-delay` or a multiple of response time.
2. **How does the frontier balance priority and politeness?** Front queues by priority feed back queues per host; a biased selector favors high priority; the ready heap enforces per-host delay.
3. **How do you check 50 B URLs against a 10 B seen-set?** 64-bit fingerprints in sharded Bloom filters (~12 GB at 1% FP), with an exact store for confirmation if needed, co-located with the host's frontier shard.
4. **What's the cost of a Bloom false positive here?** A genuinely new URL is skipped. Usually fine for a crawler; it can be rediscovered, and filters are rebuilt each cycle.
5. **How do you detect near-duplicate pages?** SimHash fingerprints; near-duplicate if Hamming distance ≤ 3.
6. **How do you handle a spider trap?** URL length/depth limits, repeated-segment detection, per-host page budgets, demoting patterns that yield near-duplicate pages.
7. **Why partition by host instead of URL?** So politeness, robots.txt, DNS, and connection reuse are all local to one worker; with URL partitioning, every worker would need to coordinate per-host rate limits.
8. **How do you decide when to re-crawl?** Estimate change rate per URL from history; schedule proportional to change rate × importance; use sitemaps, feeds, and conditional GETs.
9. **A crawler node crashes. What's lost?** Nothing durable: frontier shard is on disk/replicated; its hosts are reassigned via consistent hashing; in-flight fetches are repeated.
10. **What's the bottleneck?** Network latency and politeness, not CPU. You need many hosts in flight concurrently and async I/O.

---

## 17. References
- Heydon & Najork, "Mercator: A Scalable, Extensible Web Crawler" (1999): front/back queue frontier.
- Manku, Jain, Das Sarma, "Detecting Near-Duplicates for Web Crawling" (Google, WWW 2007): SimHash.
- *System Design Interview Vol. 1* (Alex Xu), ch. 9 "Design a Web Crawler".
- Olston & Najork, "Web Crawling" (Foundations and Trends in IR, 2010).
- Common Crawl documentation; WARC file format (ISO 28500).
- RFC 9309: Robots Exclusion Protocol.
