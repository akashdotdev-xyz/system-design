# File Sync (Dropbox / Google Drive) System Design (End-to-End)

> Goal: design a service that keeps a user's files in sync across laptops, phones, and the web, with sharing, version history, and offline edits. Think Dropbox, Google Drive, OneDrive, iCloud Drive.

---

## 0. Why this problem matters

File sync looks like "upload files to S3", but the interesting parts are elsewhere:
- **Efficiency**: a 2 GB file where 10 KB changed must not be re-uploaded → **chunking + content hashing + delta sync**.
- **Correctness across devices**: several devices edit offline, then reconnect → you need an **ordered change log per namespace** and **conflict handling**.
- **Metadata is the real database**: billions of files, folders, versions, and permissions, with strong consistency for each user's tree.
- **Notifications**: devices must learn about changes quickly without constantly polling.

The single most important insight:

> **Separate file content from file metadata.** Content is split into **content-addressed chunks** (key = SHA-256 of the bytes) in object storage, which gives dedupe and delta sync for free: only chunks the server doesn't already have are uploaded. Metadata (tree, versions, which chunks make up each file) lives in a strongly consistent DB as an **append-only journal per namespace with a monotonically increasing cursor**. Every device syncs by asking "what changed since cursor N?", and a commit only succeeds if all its chunks exist and the parent version matches; otherwise it's a conflict.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | Upload, download, update, delete, move/rename files and folders. |
| F2 | **Automatic sync** across all of a user's devices; desktop client watches a local folder. |
| F3 | **Offline edits** that sync when the device reconnects. |
| F4 | **Version history** and restore (e.g. 30–180 days); undelete. |
| F5 | **Sharing**: share files/folders with other users (view/edit), and public links. |
| F6 | **Conflict handling** when the same file is edited on two devices. |
| F7 | Large files (up to tens of GB). |

### 1.2 Out of scope (mention)
Real-time collaborative editing inside a document (Google Docs: OT/CRDTs; separate problem), full-text search of contents, previews/thumbnails pipeline, enterprise admin/DLP.

### 1.3 Non-functional
| Property | Target | Why |
|---|---|---|
| **Durability** | 11 nines; never lose a committed file | It's people's data. |
| **Consistency** | Strong per namespace (a user's view of their tree is ordered and consistent); eventual across devices (seconds) | Avoid lost updates and ghost files. |
| **Sync latency** | Changes appear on other online devices in a few seconds | |
| **Bandwidth efficiency** | Upload only changed chunks; dedupe | Users' upload links are slow; storage is cost. |
| **Availability** | High; clients work offline anyway | |
| **Scale** | 500 M users, 100 B+ files, EBs of storage | |

---

## 2. Back-of-the-envelope estimation
Assumptions: **500 M users**, **100 M DAU**, average 200 files/user changed rarely, ~**10 file changes/DAU/day**, average file 1 MB (heavy tail), 15 GB average used per user.

| Metric | Value |
|---|---|
| Total files | 500 M × 1,000 ≈ **500 B files** (metadata rows: big!) |
| Logical storage | 500 M × 15 GB ≈ **7.5 EB** before dedupe |
| File changes/day | 100 M × 10 = **1 B/day** → **~12 K commits/s** avg, ~50 K/s peak |
| Upload bandwidth | 1 B × ~1 MB (changed chunks only, often far less) ≈ **~1 PB/day** worst case |
| Metadata per file | ~500 B (path, ids, hashes, chunk list) → 500 B × 500 B = **250 TB** of metadata |
| Online devices holding a notification connection | ~**200 M** concurrent long-polls/WebSockets |

What the numbers tell you:
- **Metadata at 250 TB and 50 K writes/s needs a sharded DB.** Shard by namespace (user / shared folder) so each tree is on one shard and transactions stay local.
- **Content storage is exabytes**, so dedupe and tiering are worth real money. Dedupe across users of identical files (same popular PDF, same OS installer) saves a lot.
- **Hundreds of millions of idle connections** waiting for change notifications → a dedicated notification tier (like the chat guide's gateway).

---

## 3. Core Concepts

### 3.1 Chunks (blocks)
Files are split into chunks; each chunk is identified by its **hash**:
```
file "report.pdf" (10 MB) = [h1, h2, h3]       (4 MB chunks: Dropbox uses 4 MB blocks)
edit page 7               = [h1, h2', h3]      → upload only h2'
```
- **Fixed-size chunks** (Dropbox: 4 MB): simple, but inserting bytes at the start shifts every chunk boundary, so everything looks changed.
- **Content-defined chunking (CDC)** with a rolling hash (Rabin fingerprint / FastCDC): boundaries are chosen where the rolling hash matches a pattern, so an insertion only changes the chunks around it. Average chunk ~1–4 MB. Better delta sync for files edited in the middle; slightly more CPU.
- Mention **rsync-style binary diff within a chunk** as a further optimization for small edits to big chunks (Dropbox does "streaming sync" and binary diffs).

### 3.2 Namespaces
A **namespace** is a tree with its own change journal: each user's root is one namespace, and every shared folder is its own namespace **mounted** into each member's tree. This is how Dropbox models sharing: a shared folder's journal is shared; each user sees it mounted at their chosen path.

### 3.3 The journal and cursors
Every change in a namespace gets the next **journal ID (JID)**: a monotonic per-namespace counter.
```
ns=42: jid 1001  ADD    /photos/a.jpg   rev 1  blocks [h1,h2]
       jid 1002  EDIT   /notes.txt      rev 5  blocks [h7]
       jid 1003  DELETE /old.doc
       jid 1004  MOVE   /a.txt → /b/a.txt
```
A device's **cursor** = `{namespace: last_jid_seen}` for each namespace it has. Sync = "give me entries after my cursor". This is the same idea as sequence numbers in the chat guide.

---

## 4. API Design

```
# Content (block server)
POST /v1/blocks/check        { "hashes": ["h1","h2","h3"] }   → { "missing": ["h2"] }
PUT  /v1/blocks/{hash}       (body = chunk bytes; server verifies sha256 == hash)
GET  /v1/blocks/{hash}

# Metadata
POST /v1/files/commit
{ "namespace_id": 42, "path": "/notes.txt", "parent_rev": 5,
  "blocks": ["h1","h2'","h3"], "size": 10485760, "client_mtime": ... }
→ 200 { "rev": 6, "jid": 1009 }
→ 409 { "conflict": true, "server_rev": 6 }         (someone else committed rev 6 first)
→ 400 { "missing_blocks": ["h2'"] }

POST /v1/files/delete | move | create_folder
GET  /v1/list_changes?cursor=...   → { "entries": [...], "cursor": "...", "has_more": false }
GET  /v1/longpoll?cursor=...       → { "changes": true } (or WebSocket push)
GET  /v1/files/{id}/revisions      → version history
POST /v1/files/{id}/restore        { "rev": 3 }

# Sharing
POST /v1/shares  { "path": "/Project", "with": "bob@x.com", "role": "editor" }
POST /v1/links   { "path": "/a.pdf", "expires_at": ... }
```

Note the separation: **block upload is idempotent and content-addressed**, so retrying a chunk upload is always safe. **Commit is the atomic step** that makes a new version visible.

---

## 5. Data Model

```
namespaces          (ns_id, owner_id, type: root|shared, latest_jid)

journal             (ns_id, jid, op, path/file_id, rev, blocklist_hash, size, ts, device_id)
                    PK (ns_id, jid): append-only, sharded by ns_id

files (current state, derived from journal)
                    (ns_id, file_id, parent_id, name, is_folder, rev, blocks[], size,
                     content_hash, modified_at, deleted)
                    unique (ns_id, parent_id, name)

file_versions       (file_id, rev, blocks[], size, created_at, device_id)  ← version history

mounts              (user_id, ns_id, mount_path, role)        ← shared folders in a user's tree
block_refs          (hash, refcount, storage_location, size)  ← for dedupe & garbage collection
devices             (device_id, user_id, cursors{ns_id: jid}, last_seen)
```

Stores:
- **Metadata**: sharded SQL (MySQL/Postgres via Vitess or similar; Dropbox built "Edgestore" on MySQL, Google Drive uses Spanner). Shard key = `ns_id`, so a commit is a single-shard transaction.
- **Blocks**: object storage (S3; Dropbox moved to its own "Magic Pocket"). Key = hash. Erasure-coded for durability at lower cost than 3× replication.
- **Caches**: hot metadata in Memcached/Redis; block existence in a Bloom filter/cache.

---

## 6. High-Level Architecture

```
 Desktop / mobile / web client
 ┌──────────────────────────────────────────────┐
 │ watcher (FS events) → indexer (chunk+hash)    │
 │ local DB: file → blocks, rev; cursor per ns   │
 │ upload/download queues; conflict handler       │
 └───────┬───────────────────┬───────────────┬──┘
         │ blocks            │ metadata       │ long-poll / WebSocket
         ▼                   ▼                ▼
 ┌──────────────┐   ┌──────────────────┐   ┌──────────────────────┐
 │ Block service│   │ Metadata service  │   │ Notification service  │
 │ check/put/get│   │ commit, list,     │   │ holds device conns,   │
 └──────┬───────┘   │ share, versions   │   │ subscribed to ns_ids  │
        │           └──────┬───────────┘   └──────────▲───────────┘
        ▼                  ▼                          │
  Object storage     Metadata DB (sharded by ns_id)   │
  (blocks by hash)         │  commit → jid++           │
        ▲                  └──► Kafka: ns-changes ─────┘
        │                              │
        │                              └──► search indexer, previews, virus scan, audit
        └── CDN / edge for downloads (signed URLs)
```

### Components
- **Client**: does most of the work: watching the file system, chunking and hashing, tracking local state, uploading missing blocks, committing, applying remote changes, handling conflicts.
- **Block service**: thin layer in front of object storage: auth, hash verification, dedupe check.
- **Metadata service**: the source of truth for trees and versions; validates commits.
- **Notification service**: tells online devices "namespace 42 has changes"; devices then call `list_changes`. It sends **only a hint**, not the data (same pattern as push notifications in the chat guide).

---

## 7. Deep Dive #1: Upload and Commit Protocol

```
Client                         Block svc / storage            Metadata svc
  │ file changed: chunk + hash → [h1, h2', h3]                     │
  │── check [h1,h2',h3] ─────────────►│                             │
  │◄── missing: [h2'] ────────────────│                             │
  │── PUT h2' (bytes) ───────────────►│ verify sha256, store        │
  │── commit(ns, path, parent_rev=5, blocks=[h1,h2',h3]) ──────────►│
  │                                    │      BEGIN (shard of ns)    │
  │                                    │      check rev == 5         │
  │                                    │      check all blocks exist │
  │                                    │      jid = latest_jid + 1   │
  │                                    │      insert journal row     │
  │                                    │      update files, versions │
  │                                    │      COMMIT                 │
  │◄──────────────────── ok rev=6, jid=1009 ────────────────────────│
  │                                                     publish ns-change → notify devices
```

Properties:
- **Blocks before metadata**: a commit referencing blocks that don't exist is rejected. So no device ever sees a file whose content is missing.
- **Idempotent blocks**: uploading the same hash twice is a no-op. Retries are safe.
- **Optimistic concurrency** on commit: `parent_rev` must match the current `rev`. This prevents lost updates (same idea as compare-and-set).
- **Cross-user dedupe**: if another user already uploaded identical bytes, `check` says nothing is missing and the upload is instant. Security caveat: global dedupe leaks "this file exists somewhere" (an attacker can probe for known files). Mitigations: dedupe per user/org only, or require proof of possession; mention this trade-off.
- **Garbage collection**: blocks are refcounted (or periodically mark-and-swept from all live versions). A block is deleted only after no version references it and the version-history window has passed.

---

## 8. Deep Dive #2: Download / Sync Protocol

1. Device holds a long-poll (or WebSocket) on the notification service with its cursor.
2. When namespace 42 changes, the notification service wakes up all devices subscribed to ns 42 ("changes available").
3. Device calls `list_changes(cursor)` → entries since its cursor (paginated), and a new cursor.
4. For each entry:
   - ADD/EDIT: compare block list with local blocks; **download only missing blocks** (also content-addressed, so local dedupe across files works too); assemble file in a temp location; atomically rename into place.
   - DELETE / MOVE: apply locally (move to OS trash for safety on deletes).
5. Persist the new cursor **after** applying (so a crash re-applies; operations must be idempotent).
6. If the cursor is too old (journal compacted), the server returns `reset`, and the client does a full listing and reconciles.

Why cursor + journal instead of "send me the current tree"? A tree of 100 K files is expensive to diff; the journal gives exactly the delta, in order.

---

## 9. Deep Dive #3: Conflicts

A conflict happens when two devices edit the same file from the same base revision:
```
Laptop (offline):  notes.txt rev 5 → edit → commit(parent_rev=5)  ✅ rev 6
Phone (offline):   notes.txt rev 5 → edit → commit(parent_rev=5)  ❌ 409, server is at rev 6
```
Options:
| Strategy | Behavior | Used by |
|---|---|---|
| **Conflicted copy** | Keep server's version as `notes.txt`; save the loser as `notes (Phone's conflicted copy 2026-12-14).txt` | Dropbox |
| Last-writer-wins | Overwrite; older version stays in history | Simpler systems |
| Merge | Automatic 3-way merge for text / structured formats | Git, collaborative editors |

Conflicted copies are the safe default for opaque files: **never silently lose data**; let the human merge. Version history makes even LWW recoverable.

Other tricky cases (mention):
- **Edit vs delete**: one device edits, another deletes → typically restore the file (edit wins) since deletion of edited data is surprising.
- **Move vs edit**: handled cleanly if you track files by `file_id` instead of path.
- **Case-insensitive file systems** (macOS/Windows) vs case-sensitive (Linux): `Report.txt` and `report.txt` collide → rename one.
- **Folder rename while a child is edited**: path-based logic breaks; ID-based logic handles it.

---

## 10. Deep Dive #4: The Client

The desktop client is where much of the real complexity lives (Dropbox rewrote theirs in Rust as "Nucleus"). Key ideas:
- **Three trees** (Dropbox's model): **remote** (what the server says), **local** (what's on disk), **synced** (the last state both agreed on). Comparing each with the synced tree tells you who changed what: local-only change → upload; remote-only → download; both → conflict.
- **File watching**: OS events (FSEvents, inotify, ReadDirectoryChangesW) plus periodic full scans because events can be dropped.
- **Wait for files to settle**: don't upload a file still being written (debounce by mtime/size stability).
- **Throttling**: user-configurable bandwidth limits; pause on metered networks.
- **Selective sync / online-only files**: placeholders that download on open (Smart Sync / Files On-Demand).
- **LAN sync**: devices on the same network can fetch blocks from each other.

---

## 11. Deep Dive #5: Sharing and Permissions

- A shared folder is its **own namespace** with an ACL (`ns_id → [(user, role)]`).
- Each member has a **mount** of that namespace in their tree. Moving/renaming the mount point only affects that user's view.
- Commits to a shared namespace check the committer's role (editor vs viewer).
- Notification fan-out: a change in a shared namespace wakes all members' devices (fan-out problem from the news feed guide; huge team folders with 10 K members → batch the notifications, devices pull).
- Public links: a token → (ns, file_id, permissions, expiry); downloads go through signed URLs from the block service/CDN.
- Removing access: delete the mount + ACL entry; devices receive a "namespace unmounted" change and remove local copies (optionally).

---

## 12. End-to-End Flows

### 12.1 Edit a large file on the laptop, see it on the phone
1. User saves a 200 MB video project; the watcher sees the change; after it settles, the indexer re-chunks with CDC: 50 chunks, only 2 new hashes.
2. `check` → 2 missing → upload 2 × 4 MB (instead of 200 MB).
3. `commit(parent_rev=12)` → rev 13, jid 88021 in the user's namespace.
4. Kafka `ns-change(ns=7, jid=88021)` → notification service → phone's long-poll returns.
5. Phone calls `list_changes` → sees the edit. It's an "online-only" file on mobile, so it just updates metadata; content is fetched on open.

### 12.2 Two offline edits conflict
1. Laptop and phone both edit `todo.txt` rev 4 offline.
2. Laptop reconnects first: commit with parent 4 → rev 5.
3. Phone reconnects: commit with parent 4 → 409.
4. Phone client: downloads rev 5 as `todo.txt`, renames its own version to `todo (Phone's conflicted copy).txt`, commits that as a new file. Both versions are preserved; the user merges.

---

## 13. Scaling and Failure Modes

| Failure / pressure | Mitigation |
|---|---|
| Upload interrupted | Blocks are idempotent; resume by re-checking which blocks are missing |
| Crash between block upload and commit | Orphan blocks, cleaned by GC after a grace period; no visible effect |
| Metadata shard hot (huge team namespace) | Shard by ns_id; very large namespaces get dedicated shards; cache listings |
| Notification storm (shared folder with 10 K members) | Coalesce notifications per namespace; devices pull at their own pace with jitter |
| Thundering herd after an outage (all devices reconnect) | Jittered reconnect, rate limits on `list_changes`, cursors so each device only pulls its delta |
| Journal grows forever | Compact old entries; clients with very old cursors get `reset` and do a full reconcile |
| Data corruption | Hash verification on upload, on read, and by background scrubbers; erasure coding across zones |
| Accidental mass delete (ransomware encrypts files) | Version history and "rewind" a whole folder to a point in time |

---

## 14. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Content model | Content-addressed chunks | Whole-file upload | Delta sync, dedupe, resumability |
| Chunk boundaries | Content-defined (or fixed 4 MB for simplicity) | Fixed-size only | Insertions don't shift all boundaries |
| Metadata store | Sharded SQL by namespace, strongly consistent | Eventually consistent NoSQL | Commits need atomic CAS and ordered journal per tree |
| Sync model | Journal + cursor per namespace | Diff full trees | Exact deltas, cheap, ordered |
| Change notification | Long-poll/WebSocket hint, then pull | Push full changes / periodic polling | Small messages, devices pull at their pace; fast without polling cost |
| Conflict policy | Conflicted copy | Last-writer-wins | Never lose user data silently |
| Dedupe scope | Per user/org (or global with care) | Global | Privacy leak of global dedupe |
| Storage durability | Erasure coding | 3× replication | Same durability at ~1.5× instead of 3× cost |

---

## 15. Interview Walkthrough (45 min)
1. **(5)** Requirements: sync across devices, offline, sharing, versions, max file size; scale.
2. **(5)** Estimates: 500 B files → huge metadata; EB of content; ~12 K commits/s; 200 M idle connections.
3. **(10)** Core idea: split content (chunks by hash in object storage) from metadata (journal per namespace). APIs: check/put blocks, commit with parent_rev, list_changes with cursor.
4. **(10)** Architecture: client (watcher, chunker, local DB) ↔ block service, metadata service, notification service; Kafka for downstream.
5. **(10)** Deep dives: upload/commit protocol; sync with cursors; conflicts; CDC chunking; sharing via namespaces.
6. **(5)** Failures, GC, dedupe privacy, thundering herd.

---

## 16. Practice Questions (with short answers)
1. **How do you avoid re-uploading a 2 GB file after a small edit?** Chunk the file, hash each chunk, ask the server which hashes are missing, upload only those, then commit the new block list.
2. **Why content-defined chunking?** With fixed-size chunks, inserting a byte near the start shifts every boundary; CDC picks boundaries from content so only nearby chunks change.
3. **How does a device know what changed?** Each namespace has an append-only journal with increasing IDs; the device stores a cursor and asks for entries after it.
4. **How do you prevent lost updates?** Commit includes `parent_rev`; the server accepts only if it matches the current rev (optimistic concurrency); otherwise 409 → conflict handling.
5. **What does Dropbox do on conflict?** Keeps both: the server's version keeps the name; the other becomes a "conflicted copy".
6. **How are shared folders modeled?** As separate namespaces with their own journal and ACL, mounted into each member's tree.
7. **How do devices learn about changes quickly?** A long-poll/WebSocket to a notification service that sends a "changes available" hint; then the device pulls from its cursor.
8. **Is cross-user dedupe safe?** It saves storage but can leak whether a file exists; limit dedupe scope or require proof of possession.
9. **How do you delete block data safely?** Refcount or mark-and-sweep from live versions; delete only after the version-history window and a grace period.
10. **Why shard metadata by namespace?** A commit touches one namespace's journal and tree; keeping it on one shard makes the transaction local and the ordering simple.

---

## 17. References
- Dropbox Tech Blog: "Streaming File Synchronization", "Rewriting the heart of our sync engine" (Nucleus), "Inside the Magic Pocket", "Edgestore".
- Muthitacharoen et al., "A Low-bandwidth Network File System" (LBFS, 2001): content-defined chunking.
- Xia et al., "FastCDC" (USENIX ATC 2016).
- Tridgell, "The rsync algorithm" (1996).
- Harnik et al., "Side Channels in Cloud Services: Deduplication in Cloud Storage" (2010).
- *System Design Interview Vol. 1* (Alex Xu), ch. 15 "Design Google Drive".
