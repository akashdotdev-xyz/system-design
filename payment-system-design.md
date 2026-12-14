# Payment System Design (End-to-End)

> Goal: design the payment backend of an e-commerce or ride-sharing company: accept a customer's payment through a payment service provider (PSP) such as Stripe/Adyen/PayPal, record every movement of money correctly, pay out sellers/drivers, and reconcile everything with banks. Think the payments platform inside Amazon, Uber, Airbnb, or Shopify.

---

## 0. Why this problem matters

Money is where "eventually it'll be fine" is not good enough:
- **A double charge** is a support ticket, a chargeback, and a trust problem. **A missed charge** is lost revenue.
- **Every request crosses an external system** (PSP, card networks, banks) that is slow, can time out *after* succeeding, and reports results asynchronously.
- **Money must be traceable**: every cent must be accounted for, auditable, and must match what the bank says.
- **Exactly-once is impossible over the network**, so you build it from **idempotency + state machines + reconciliation**.

It connects to earlier guides: idempotency keys (notification system), outbox and at-least-once messaging (message queue), sagas and holds (ticket booking).

The single most important insight:

> **Effectively-exactly-once money movement = idempotency keys on every call + a persisted state machine per payment + an append-only double-entry ledger + reconciliation against external records.** Write your intent durably *before* calling the PSP, pass the same idempotency key on every retry so the PSP never charges twice, move the payment through explicit states using conditional updates, record every money movement as balanced ledger entries (debits = credits, never update or delete), and run daily reconciliation to catch whatever the first three missed.

---

## 1. Requirements

### 1.1 Functional
| # | Requirement |
|---|---|
| F1 | **Pay-in**: charge a customer for an order (card, wallet, bank transfer) through a PSP. |
| F2 | **Pay-out**: transfer money to sellers/drivers' bank accounts on a schedule. |
| F3 | **Refunds** (full/partial) and handling **chargebacks/disputes**. |
| F4 | **Ledger**: record every money movement; compute balances (customer, seller, platform, fees). |
| F5 | **Reconciliation** with PSP settlement reports and bank statements. |
| F6 | Payment status queries; webhooks/events to other services (order service). |

### 1.2 Out of scope (mention)
Building a PSP or card network, fraud/risk ML (mention as a step), multi-currency FX details (mention), tax, PCI scope details beyond tokenization.

### 1.3 Non-functional
| Property | Target | Why |
|---|---|---|
| **Correctness** | No double charge; no lost payment; every cent accounted for | Money and legal obligations. |
| **Consistency** | Strong for payment state and ledger | Balances must be right. |
| **Reliability** | Recover cleanly from crashes/timeouts at any step | External calls fail ambiguously. |
| **Auditability** | Immutable history of every change | Regulators, finance, disputes. |
| **Security** | Never store raw card numbers (PCI DSS); encryption; least privilege | |
| **Latency** | Checkout p99 of a few seconds (dominated by PSP) | |
| **Scale** | Modest QPS compared to other systems; correctness ≫ throughput | |

---

## 2. Back-of-the-envelope estimation
Assumptions: **10 M transactions/day** (large marketplace).

| Metric | Value |
|---|---|
| Payment QPS | 10 M / 86,400 ≈ **115/s** avg, ~1,000/s peak (Black Friday) |
| Ledger entries | ~4–10 per payment (charge, fee, seller credit, platform revenue, refund...) → ~**100 M/day** |
| Ledger storage | 100 M × 200 B ≈ **20 GB/day** → ~7 TB/year (kept for years) |
| PSP webhooks | ~2–3 per payment → **~350/s** peak-ish |

What the numbers tell you:
- **Throughput is not the challenge.** A well-run relational database handles this. Choose a **strongly consistent ACID store** without hesitation.
- The challenge is **correctness under partial failure** and **auditability**.

---

## 3. Payment Flow Primer

```
Customer ─► your checkout ─► PSP (Stripe/Adyen) ─► card network (Visa/MC) ─► issuing bank
                                                                              (customer's bank)
         money settles later: issuing bank → acquiring bank → PSP → your merchant account (T+1..3)
```
- **Authorization**: the issuer approves and **holds** the amount on the card.
- **Capture**: you ask to actually take the held amount (immediately, or later, e.g. when the item ships; auths expire after ~7 days).
- **Settlement**: money arrives in your account days later, minus fees, in a batch, described in a **settlement report**.
- **Refund**: reverse after capture. **Void**: cancel an auth before capture (free).
- **Chargeback**: customer disputes with their bank; money is pulled back; you can submit evidence.

**PCI DSS**: raw card numbers never touch your servers. The client sends card details directly to the PSP (hosted fields / SDK) and you receive a **token** (`pm_123`). This keeps you out of most PCI scope.

---

## 4. API Design

```
POST /v1/payments
Idempotency-Key: order_8812-attempt-1
{
  "order_id": "order_8812",
  "amount": 4999, "currency": "USD",            ← integer minor units, never floats
  "payment_method": "pm_token_from_psp",
  "capture": "automatic" | "manual",
  "metadata": {...}
}
→ 200 { "payment_id": "pay_77", "status": "SUCCEEDED" | "PROCESSING" | "REQUIRES_ACTION" | "FAILED",
        "next_action": { "type": "3ds_redirect", "url": "..." } }

POST /v1/payments/{id}/capture     { "amount": 4999 }      Idempotency-Key
POST /v1/payments/{id}/refunds     { "amount": 1500, "reason": "..." }   Idempotency-Key
GET  /v1/payments/{id}

POST /v1/webhooks/psp              (signed by PSP; verify signature; idempotent on event_id)

POST /v1/payouts                   (internal: scheduled job)
GET  /v1/accounts/{id}/balance
```

Rules:
- **Amounts as integers in minor units** (cents) with an explicit currency. Floats lose cents.
- **Idempotency-Key required** on all mutating calls. Same key + same body → same result; same key + different body → 422 error.

---

## 5. Data Model

```
payments
  payment_id (PK), order_id, customer_id, amount, currency, status, psp, psp_payment_id,
  idempotency_key UNIQUE, payment_method_token, failure_code, version, created_at, updated_at

payment_attempts                  ← each call to a PSP (retries, failover to a second PSP)
  attempt_id, payment_id, psp, psp_idempotency_key, request, response, status, created_at

refunds
  refund_id, payment_id, amount, status, psp_refund_id, idempotency_key UNIQUE

idempotency_keys
  key, endpoint, request_hash, response_snapshot, status (IN_PROGRESS|DONE), created_at, expires_at

ledger_accounts
  account_id, owner_type (customer|seller|platform|psp_clearing|fees), owner_id, currency

ledger_entries   (APPEND-ONLY)
  entry_id, transaction_id, account_id, direction (DEBIT|CREDIT), amount, currency,
  created_at, reference (payment_id/refund_id/payout_id)
  constraint: for each transaction_id, Σ debits = Σ credits

balances (derived, cached)        account_id, balance, as_of_entry_id

outbox                            event_id, aggregate_id, type, payload, published_at

webhook_events                    psp_event_id UNIQUE, type, payload, processed_at
```

Store: **Postgres/MySQL** (or Spanner/CockroachDB for global scale), with synchronous replication. Ledger tables are append-only (enforced by permissions: no UPDATE/DELETE grants).

---

## 6. High-Level Architecture

```
 Checkout (client) ──card details──► PSP hosted fields ──► token pm_123
     │
     ▼
 Order service ──POST /payments (Idempotency-Key)──► Payment service
                                                       │ 1. idempotency check/insert
                                                       │ 2. risk check (fraud service)
                                                       │ 3. persist payment (CREATED) + attempt
                                                       │ 4. call PSP with idempotency key
                                                       │ 5. conditional state update
                                                       │ 6. ledger entries + outbox (same txn)
                                                       ▼
                         ┌──────────────┐     ┌──────────────────┐
                         │ Payments DB  │     │ Ledger (double-  │
                         │ (state)      │     │ entry, append-   │
                         └──────────────┘     │ only)            │
                                              └──────────────────┘
 PSP ──webhooks (async results, refunds, disputes)──► Webhook handler ──► Payment service
 Outbox relay ──► Kafka: payment-events ──► Order service, notifications, analytics, payouts

 Payout service (scheduled) ──► reads seller balances from ledger ──► PSP/bank payout API
 Reconciliation (daily) ◄── PSP settlement files, bank statements ──► compare with ledger ──► mismatches queue
 Retry/recovery worker: finds payments stuck in PROCESSING → queries PSP status
```

---

## 7. Deep Dive #1: Idempotency End to End

### 7.1 Why
The order service calls `POST /payments`, the network drops the response, the order service retries. Without idempotency → two charges.

### 7.2 At your API
```
BEGIN
  INSERT INTO idempotency_keys (key, endpoint, request_hash, status) VALUES (..., 'IN_PROGRESS')
  ON CONFLICT (key) DO NOTHING
COMMIT
if inserted:            process the request; store response; status = DONE
elif row.status = DONE: if request_hash matches → return stored response; else 422
elif IN_PROGRESS:       return 409 "request in progress, retry later" (or wait)
```
Keys expire after ~24 h–7 days.

### 7.3 Toward the PSP
Pass an idempotency key derived from **your** attempt ID (`Idempotency-Key: att_123` on Stripe; `reference` on Adyen). Retrying the same attempt with the same key → the PSP returns the original result instead of charging again.

### 7.4 Toward consumers
Events carry `payment_id`/`event_id`; consumers (order service) apply them idempotently. Webhooks from the PSP are deduped by `psp_event_id` (unique constraint).

---

## 8. Deep Dive #2: The Payment State Machine

```
CREATED ──► PROCESSING ──► SUCCEEDED ──► (PARTIALLY_)REFUNDED
   │            │   │
   │            │   └──► REQUIRES_ACTION (3DS) ──► PROCESSING
   │            └──► FAILED
   └──► CANCELLED
SUCCEEDED ──► DISPUTED ──► WON / LOST
```

Rules:
- Every transition is a **conditional update**: `UPDATE payments SET status='SUCCEEDED', version=version+1 WHERE payment_id=? AND status='PROCESSING' AND version=?`. Late or duplicate events (webhook arriving after the sync response, or twice) become no-ops.
- **Persist before calling out** ("write-ahead"): insert the payment as CREATED and the attempt row *before* calling the PSP. If you crash during the call, a recovery worker finds it.
- **Ambiguous outcomes** (timeout, 5xx): the payment stays PROCESSING. **Do not** create a new charge with a new key. The recovery worker **retries with the same idempotency key** or **queries the PSP** by your reference, and the webhook will eventually tell you the truth.
- Terminal states never change except via explicit follow-ups (refund, dispute) that are their own records.

### 8.1 Synchronous vs asynchronous results
Some methods resolve immediately (cards: success/decline in ~1–2 s); others are async (bank transfers, some wallets, 3DS). Design for async always: the client gets `PROCESSING` and listens for the final event; webhooks are the source of truth for async outcomes.

---

## 9. Deep Dive #3: Double-Entry Ledger

### 9.1 Why
A single `balance` column that gets updated is impossible to audit and easy to corrupt. Accounting solved this centuries ago: **every transaction debits some accounts and credits others by the same total.** The ledger is append-only; balances are sums of entries.

### 9.2 Example: $100 order, 10% platform fee, PSP fee $3
| Txn | Account | Debit | Credit |
|---|---|---|---|
| Charge captured | PSP clearing (money owed to us by PSP) | 100 | |
| | Seller payable | | 90 |
| | Platform revenue | | 10 |
| PSP fee | Payment processing expense | 3 | |
| | PSP clearing | | 3 |
| Settlement arrives | Bank (cash) | 97 | |
| | PSP clearing | | 97 |
| Payout to seller | Seller payable | 90 | |
| | Bank (cash) | | 90 |

After everything, PSP clearing nets to 0; if not, something is missing. That's what makes reconciliation possible.

### 9.3 Rules
- **Immutable**: never update or delete. Mistakes are fixed by **reversing entries** (a new transaction).
- **Balanced per transaction** (enforce in the write path and verify in batch checks).
- **Same DB transaction** as the payment state change (or written from the outbox event with idempotent `transaction_id`), so state and ledger never disagree.
- **Balances**: compute from entries, cache in a `balances` table updated in the same transaction, or snapshot periodically (`balance as of entry N` + sum of newer entries).
- **Multi-currency**: one account per currency; FX conversions are explicit transactions through FX accounts.

---

## 10. Deep Dive #4: Reliability Across Services

### 10.1 Outbox for events
Payment state + ledger + outbox row in one DB transaction; a relay publishes outbox rows to Kafka (at-least-once). Order service never misses "payment succeeded", and never sees an event for an uncommitted change.

### 10.2 Saga with the order service
Order placed → payment requested → payment succeeded → order confirmed. If inventory reservation fails *after* payment, the compensating action is a **refund** (or void the authorization if you used manual capture). Use **authorize at checkout, capture at fulfillment** when goods may be unavailable: voiding an auth is free and invisible to the customer.

### 10.3 Recovery worker
Every N minutes: find payments in PROCESSING older than X → query PSP by reference → apply the result via the state machine. Find CREATED payments with no attempt → retry or cancel. This is the safety net for crashes and lost webhooks.

### 10.4 Retries
- Retry only **retryable** failures (timeouts, 5xx, 429) and always with the **same idempotency key**.
- **Never retry declines** (insufficient funds, do-not-honor) automatically; that's how you get flagged by card networks.
- Exponential backoff with jitter; circuit breaker per PSP.

### 10.5 Multiple PSPs
Route by cost, region, method, and success rate; fail over on outage. Failover for an **ambiguous** attempt is dangerous (the first PSP may have charged): only fail over when the first attempt definitively failed, or void/refund the first if both succeed (reconciliation catches it).

---

## 11. Deep Dive #5: Reconciliation

Even with all of the above, records diverge: lost webhooks, PSP bugs, manual adjustments, fees you didn't expect. **Reconciliation** is the final guarantee.

- Daily, ingest the PSP's **settlement report** (every transaction, fee, refund, chargeback, payout) and the **bank statement**.
- Match each external record to internal records by reference (`psp_payment_id`, your attempt ID) and amount/currency.
- Classify mismatches:
  | Mismatch | Typical cause | Action |
  |---|---|---|
  | In PSP, not in ours | Crash after charge, lost webhook | Auto-create/repair from PSP data, or refund if no order |
  | Ours SUCCEEDED, not in PSP | Bug or PSP delay | Re-check next day; escalate |
  | Amount differs | Fees, FX, partial capture | Post adjustment entries |
  | Unknown chargeback | Dispute | Create dispute record, ledger entries |
- Auto-fix known patterns; send the rest to a **finance operations queue**.
- Track **unreconciled amount over time**: it should be near zero.

---

## 12. Deep Dive #6: Payouts

- Sellers accumulate balance in `seller payable` accounts.
- A scheduled job (daily/weekly) computes payable = balance − reserves (for refunds/chargebacks) − holds (new sellers, risk).
- Creates a `payout` record (idempotent by `(seller, period)`), calls the PSP/bank payout API with the payout ID as idempotency key, and posts ledger entries on success.
- Bank payouts are slow and can bounce (wrong account) → state machine: `PENDING → IN_TRANSIT → PAID | FAILED` (then credit the balance back).

---

## 13. End-to-End Flow: checkout

1. Client collects card via PSP hosted fields → token `pm_123`.
2. Order service → `POST /payments` with `Idempotency-Key: order_8812-1`, $49.99.
3. Payment service: inserts idempotency key (IN_PROGRESS), runs risk check, inserts payment `CREATED` and attempt `att_1`, commits.
4. Calls Stripe `PaymentIntent.create(confirm=true)` with `Idempotency-Key: att_1`.
5. **Timeout.** Payment stays `PROCESSING`. Order service gets `PROCESSING` back.
6. 30 s later, Stripe webhook `payment_intent.succeeded` arrives → verify signature → dedupe by event id → conditional update `PROCESSING → SUCCEEDED` → ledger entries (PSP clearing / seller payable / platform revenue) → outbox event → commit.
7. Kafka → order service marks the order paid → confirmation email.
8. Next day, reconciliation matches the settlement line for `att_1` (amount 4999 − fee) → clearing account balanced.

If the webhook had been lost: the recovery worker would query Stripe for `att_1` after 5 min and apply the same transition.

---

## 14. Scaling and Failure Modes

| Failure | Mitigation |
|---|---|
| Client/order service retries | Idempotency key at API |
| Crash before calling PSP | CREATED payment found by recovery worker → retry/cancel |
| Crash after PSP charged, before DB update | Same idempotency key on retry returns original result; webhook; recovery worker; reconciliation |
| PSP timeout | Stay PROCESSING; retry with the same key / query status; never a new key |
| Duplicate/out-of-order webhooks | Unique event ID; conditional state transitions |
| PSP outage | Circuit breaker; route new payments to a second PSP; queue non-urgent ones |
| DB failover | Synchronous replication (RPO=0) for payments and ledger |
| Ledger imbalance bug | Balanced-transaction constraint; batch integrity checks; reconciliation alerts |
| Hot account (platform revenue gets every txn) | Sharded sub-accounts summed for balance; or async balance aggregation |

---

## 15. Trade-off Summary

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Database | Relational ACID with sync replication | Eventually consistent NoSQL | Correctness ≫ throughput |
| Exactly-once | Idempotency keys + state machine + reconciliation | Distributed transactions with PSP | 2PC across external systems isn't possible |
| Ambiguous PSP result | Keep PROCESSING, retry same key / query | Treat as failure and retry with new key | New key risks double charge |
| Money records | Double-entry, append-only ledger | Mutable balance columns | Auditable, self-checking |
| Amounts | Integers in minor units + currency | Floats | Rounding errors |
| Events to other services | Transactional outbox | Publish after commit | No lost or phantom events |
| Capture | Auth then capture at fulfillment (when relevant) | Immediate capture | Free voids when orders fail |
| Card data | PSP tokenization | Store card numbers | PCI scope and risk |
| Final safety net | Daily reconciliation | Trust the pipeline | Something always slips through |

---

## 16. Interview Walkthrough (45 min)
1. **(5)** Requirements: pay-in, refunds, payouts, ledger, reconciliation; correctness first; PCI.
2. **(5)** Estimates: low QPS → choose ACID relational DB; focus on correctness.
3. **(5)** APIs with idempotency keys, integer amounts; PSP tokenization flow.
4. **(10)** Architecture: payment service, PSP integration, webhook handler, ledger, outbox/Kafka, recovery worker, reconciliation, payouts.
5. **(15)** Deep dives: idempotency at every hop; state machine and ambiguous timeouts; double-entry ledger example; reconciliation.
6. **(5)** Failure scenarios walkthrough (crash at each step), multi-PSP, hot accounts.

---

## 17. Practice Questions (with short answers)
1. **How do you prevent double charges?** Idempotency keys at your API and on every PSP call (same key on retries), plus a unique constraint per order/attempt and conditional state transitions.
2. **The PSP call timed out. Did the customer get charged?** Unknown. Keep the payment PROCESSING, retry with the same idempotency key or query the PSP, and wait for the webhook. Never retry with a new key.
3. **Why double-entry bookkeeping?** Every transaction balances, the ledger is append-only and auditable, and imbalances reveal bugs or missing records.
4. **How do you fix a wrong ledger entry?** Post a reversing transaction and a correct one; never update or delete.
5. **How do other services learn about payment results reliably?** Transactional outbox → Kafka; consumers handle events idempotently.
6. **What does reconciliation catch?** Lost webhooks, crashes between charge and DB write, PSP bugs, fee differences, chargebacks: anything where your records and the PSP/bank disagree.
7. **Why store amounts as integers?** Floating point can't represent most decimal fractions exactly; cents would drift.
8. **Auth vs capture: why separate?** Authorization holds funds; capturing only on fulfillment lets you void for free if the order fails.
9. **How do you handle a webhook that arrives before your synchronous response is processed?** Both paths go through the same conditional state machine; whichever arrives first wins, the other is a no-op.
10. **How do you avoid storing card numbers?** Client-side PSP SDK/hosted fields return a token; your servers only see tokens.
11. **When can you fail over to a second PSP?** When the first attempt definitively failed. If ambiguous, failing over risks charging twice; if it happens, refund one via reconciliation.

---

## 18. References
- Stripe docs: "Idempotent requests", PaymentIntents lifecycle, webhooks best practices.
- Stripe Engineering: "Designing robust and predictable APIs with idempotency" (Brandur Leach).
- Airbnb Engineering: "Avoiding Double Payments in a Distributed Payments System".
- Uber Engineering: "Uber's Payments Platform" / "Gulfstream".
- Square/Block, Modern Treasury: "Accounting for developers" series (double-entry ledgers).
- *System Design Interview Vol. 2*, ch. 11 "Payment System" and ch. 12 "Digital Wallet".
- PCI Security Standards Council: PCI DSS overview.
