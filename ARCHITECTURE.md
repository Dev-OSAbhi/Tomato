# Tomato — System Architecture & Reliability Design

**Tomato** is a real-time food delivery orchestration backend built in Go, PostgreSQL, and Redis. It separates transactional order & dispatch truth from high-frequency GPS ingestion and realtime Server-Sent Events (SSE) fan-out, guaranteeing zero double-assignments, strict rider carrying-capacity invariants, idempotent payments, and deterministic recovery under partial failures.

---

## 1. System Topology

```mermaid
flowchart LR
    Clients["Customers / Restaurants / Riders / Ops"] -->|"HTTP/JSON + SSE"| API["tomato-server (Gin API + SSE Hub)"]
    API -->|"Transactions, Locks, Jobs, Events"| PG[("PostgreSQL Primary\n(Source of Truth)")]
    API -->|"GEOADD / Latest GPS Cache"| Redis[("Redis\n(Disposable Serving Cache)")]
    API -.->|"LISTEN / NOTIFY dispatch_wakeup"| PG
    Worker["tomato-worker (Async Dispatch Fleet)"] -->|"FOR UPDATE SKIP LOCKED\nExpiry & Repair Reaper"| PG
    Worker -->|"GEOSEARCH (optional prefilter)"| Redis
    API -->|"Optional Tool-Calling"| LLM["OpenAI-Compatible LLM\n(Deterministic DB Fallback)"]
```

### Deployment Profiles

The codebase ships as clear modular binaries ([cmd/server](cmd/server/main.go), [cmd/worker](cmd/worker/main.go), [cmd/simulator](cmd/simulator/main.go)) supporting two operational profiles over the exact same API and domain model:

| Component | Evaluation / Single-City Profile (`docker-compose.yml`) | Large-Audience Scale-Out Profile |
|---|---|---|
| **Order API & Payments** | `tomato-server` (Go/Gin) + PostgreSQL primary | Stateless API fleet across AZs; one order-writing authority per city with reserved connection pools for checkout/payments |
| **Async Dispatch** | Embedded worker + standalone `tomato-worker` consuming `dispatch_jobs` with `FOR UPDATE SKIP LOCKED` and 10s leases | Worker fleet scaled by due-job age and city; dispatch state co-located in the city's transactional database |
| **Rider Locations** | Separate `rider_locations` table (composite spatial + freshness index) + Redis GEO (`riders:geo`) | Dedicated ingestion fleet + partitioned Redis GEO by city/cell; out-of-order sample rejection; coalesced DB writes |
| **Realtime Tracking** | In-process `tracking.Hub` with bounded per-subscriber channels + durable `order_events` replay (`Last-Event-ID`) | Dedicated SSE gateway fleet fed by an outbox relay from `order_events`, order-keyed snapshot cache, and bounded GPS channel |
| **Recovery & Ops** | Transactional outbox/job tables, repair reaper, deterministic AI delay classification (`GET /api/ops/delays`) | Continuous WAL archiving, cross-AZ synchronous standby, provider payment reconciliation, load shedding, and failover drills |

---

## 2. Data Ownership & Boundaries

**PostgreSQL owns durable business truth**:
- `users`, `restaurants`, `riders` — actor identities and physical carrying `capacity`
- `orders`, `idempotency_keys`, `operation_receipts` — lifecycle state, totals in minor currency units, and idempotent write outcomes
- `payment_events`, `refunds` — unique provider event receipts and refund obligations
- `dispatch_claims`, `dispatch_jobs` — slot reservations, offer leases, and queued dispatch work
- `order_events` — monotonically versioned durable event log per order

**Redis owns disposable serving state**:
- `riders:geo` (`GEOADD`) and `rider:loc:<rider_id>` hashes with 5-minute TTL
- Losing Redis temporarily degrades live map proximity cache without ever releasing a rider slot, reversing a payment, or reopening an assigned order. Fresh 5-second pings and PostgreSQL `rider_locations` rebuild state automatically.

### Why `rider_locations` Is Separate From `riders`
Riders ping every 5 seconds (`POST /api/riders/:id/location`). Storing coordinates in `rider_locations` (isolated from `riders` and `dispatch_claims`) ensures GPS ingestion never contends for row locks with transactional dispatch, offer acceptance, or capacity updates. Out-of-order samples (`sample_at < existing.sample_at`) are rejected in memory and via SQL `WHERE rider_locations.sample_at <= EXCLUDED.sample_at`.

---

## 3. Core Invariants & Concurrency Control

### Order & Payment Lifecycle

```mermaid
stateDiagram-v2
    [*] --> PLACED: POST /api/orders (Idempotency-Key)
    PLACED --> PLACED: payment.succeeded webhook (payment_status=PAID)
    PLACED --> ACCEPTED: Restaurant / Admin (requires PAID)
    ACCEPTED --> READY: Restaurant / Admin (enqueues dispatch_job)
    READY --> PICKED_UP: Assigned Rider (requires ACCEPTED claim)
    PICKED_UP --> DELIVERED: Assigned Rider (closes claim, frees slot)
    PLACED --> CANCELLED: Customer / Restaurant / Admin
    ACCEPTED --> CANCELLED: Restaurant / Admin (refund if PAID)
    READY --> CANCELLED: Restaurant / Admin (revokes claim, refund if PAID)
```

### Preventing Double Assignment & Capacity Violations
In `migrations/001_init.sql`, `dispatch_claims` models every pending offer (`OFFERED`) and active delivery (`ACCEPTED`) as an explicit physical slot reservation (`slot_index` in `0 .. rider.capacity - 1`):

1. **At most one live claim per order**:
   ```sql
   CREATE UNIQUE INDEX uq_live_claim_per_order
       ON dispatch_claims (order_id)
       WHERE status IN ('OFFERED', 'ACCEPTED');
   ```
2. **At most one live claim per rider slot**:
   ```sql
   CREATE UNIQUE INDEX uq_live_claim_per_rider_slot
       ON dispatch_claims (rider_id, slot_index)
       WHERE status IN ('OFFERED', 'ACCEPTED');
   ```
3. **Consistent lock ordering**: Both offer creation (`tryOfferToRider`) and offer acceptance (`AcceptOffer`) acquire row locks in deterministic order (`dispatch_claims` → `orders` → `riders`), preventing deadlocks under parallel workers.
4. **Authoritative deadline check on acceptance**: `AcceptOffer` evaluates `expires_at <= NOW()` against PostgreSQL wall time *after* acquiring locks. Even if the background expiry reaper has not yet run, an acceptance at or past the 30-second deadline transitions the claim to `EXPIRED`, re-arms `dispatch_jobs`, and returns `409 OFFER_EXPIRED`.

### Idempotency & Payment Security
- **Order creation (`POST /api/orders`)**: Serializes concurrent retries of the same `(customer_id, Idempotency-Key)` via `pg_advisory_xact_lock`, verifies the SHA-256 request hash, replays the original `201` order on identical retry, and rejects payload mismatches with `409 IDEMPOTENCY_CONFLICT`.
- **Payment webhooks (`POST /api/payments/webhook`)**: Verifies `X-Signature: t=<unix>,v1=<hex>` via constant-time `hmac.Equal` over `<t>.<raw body>` within a 5-minute timestamp tolerance, enforces `data.amount == order.total`, and rejects verified replays with `409 DUPLICATE_PAYMENT_EVENT` (enforced by unique indexes on `provider_event_id` and `uq_paid_order`).
- **Lifecycle retries (`POST /api/orders/:id/status`)**: Optional `Idempotency-Key` records `operation_receipts` inside the transition transaction so network retries after commit recover their original response cleanly.

---

## 4. Dispatch, Offline Detection, Tracking & AI Support

- **Async Dispatch & Repair**: Transitioning to `READY` atomically inserts a `dispatch_jobs` row and fires `pg_notify('dispatch_wakeup', order_id)`. Workers claim jobs with `FOR UPDATE SKIP LOCKED` and 10-second leases. A 500 ms reaper expires timed-out `OFFERED` claims, re-queues the order to the next nearest rider, and repairs any orphaned `READY` order lacking a live claim or pending job.
- **Offline Detection (60s SLA)**: A background sweeper (`SweepOfflineRiders`) and every dispatch/tracking query enforce `last_seen_at >= NOW() - 60s`. Silent riders are excluded from dispatch, removed from Redis GEO, and their active tracking streams switch to `rider_online: false`, `eta_quality: "STALE_SIGNAL"`, `eta_seconds: null`.
- **Bonus Dispatch Policies**:
  - *Two-Order Batching*: Same-restaurant orders whose pickup is still open (`ACCEPTED`/`READY`) and whose combined route adds `<= 180s` detour to either customer can share a rider with free capacity (`batched: true`).
  - *Surge Awareness*: `GetSurgeSnapshot` measures local unserved demand vs. free rider slots (`1.0x`–`2.0x`), shortening retry backoff in shortage cells and boosting dispatch priority by waiting age to prevent starvation.
  - *Rate Limiting*: Per-category token-bucket limiter (`order_create`, `location_ping`, `offer_poll`, `support_ask`, `eval_actors`, `tracking_sse`).
- **Realtime Tracking (`GET /api/orders/:id/track`)**: Subscribes *before* reading the initial snapshot to close the snapshot-to-stream gap, replays missed `order_events` via `Last-Event-ID`, drops superseded GPS frames in bounded channels (size 64) when viewers lag, and withholds precise rider coordinates once `DELIVERED` or `CANCELLED`.
- **Grounded AI Support (`POST /api/support/ask`)**: Executes four read-only DB tools (`get_order_status`, `get_rider_telemetry`, `get_dispatch_history`, `classify_delay_reason`)—either through an OpenAI-compatible tool-calling loop or deterministically—and verifies the answer aligns with authoritative status.

---

## 5. Capacity Planning & Failure Recovery

### Planning Traffic Scenarios

| Scenario | Implied Load | Architectural Response |
|---|---|---|
| Single-city baseline / evaluator | 50k orders/day (~0.58/s avg); evaluator burst 300 orders / 120s (2.5/s) | Indexed PG job queue + `SKIP LOCKED` workers; verified at 300 orders in 2.84s (`p95 = 513 ms`) |
| Peak city burst (5M accounts, 1% / min) | ~833 checkouts/s | Stateless API horizontal scaling, PgBouncer / pooled connections, rate-limited ingress |
| 5M live tracking viewers | ~333k heartbeats/s (15s); ~1M GPS fan-out msgs/s (2.4+ Gbps) | Dedicated SSE gateway fleet, brokered `order_events` relay, slow-consumer shedding |
| 100,000 online riders | 20,000 GPS pings/s (5s interval) | Isolated `rider_locations` writes, partitioned Redis GEO cells, coalesced DB persistence |

### Failure & Recovery Matrix

| Failure Mode | Customer / Rider Experience | System Recovery Mechanism |
|---|---|---|
| Request drops before commit or loses HTTP response | Action pending confirmation | Retry with the same `Idempotency-Key`; transaction rolls back completely or replays stored receipt |
| API/worker crashes right after `READY` commit | Order stays `READY` ("Finding a rider") | Reclaim expired 10s job lease; 500 ms repair sweep recreates missing `dispatch_jobs` |
| Rider accepts at/after 30s offer timeout | `409 OFFER_EXPIRED` | DB wall-clock check under lock expires claim and wakes `dispatch_jobs` for the next rider |
| Redis unavailable | Live proximity cache degraded | Automatic fallback to PostgreSQL `rider_locations` spatial index; slots and orders unaffected |
| SSE disconnect or gateway restart | Brief stream interruption | Reconnect with `Last-Event-ID` replays missed `order_events` + fresh `snapshot` |
| Primary / AZ failure (HA deployment) | Brief retryable `503` | Synchronous standby promotion after fencing old primary; idempotent client retry |

**Recovery Targets (HA Production Profile)**: Zero acknowledged write loss and <2 min write recovery for single-AZ loss (synchronous replication); <1 min RPO and <30 min RTO for regional failover with post-restore settlement reconciliation before reopening writes.

---

## 6. Verification & Release Gates

1. **Unit & Concurrency Race Suite** (`go test -v -race ./...`): Verifies state machine transitions, HMAC signature/replay rejection, token-bucket rate limiting, 8-worker concurrent dispatch over 40 orders (`0` double assignments, `0` capacity violations), post-timeout offer acceptance rejection (`409 OFFER_EXPIRED`), 60s offline detection, batching, paid cancellation refunds, and SSE delivery.
2. **Load Simulation** (`cmd/simulator`): Exercises 100 moving riders and 200–300 concurrent orders end-to-end through the HTTP API, verifying zero double assignments and sub-second `READY` → `Accept` latency.
3. **Deployment Gate**: Containerized multi-service deployment (`postgres:16-alpine`, `redis:7-alpine`, `tomato-server`, `tomato-worker`) with OpenAPI `/docs`, `/health` readiness checks, and `EVAL_ENABLED` isolation.
