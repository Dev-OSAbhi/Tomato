# Tomato — Real-Time Food Delivery Dispatch Backend

A high-concurrency Go + PostgreSQL + Redis backend for city-scale food delivery orchestration (50,000+ orders/day), async rider dispatch, high-frequency GPS ingestion, live SSE tracking with dynamic ETA, signed idempotent payments, and tool-grounded AI support.

## Architecture Overview

```
                    ┌──────────────────────────────┐
HTTP Clients ──────▶│       tomato-server          │
(Customer/Rest/     │  Gin API + Rate Limiter      │
 Rider/Admin)       │  Auth (JWT) + OpenAPI /docs  │
                    │  SSE Tracking Hub            │
                    └──────┬───────────────┬───────┘
                           │               │
         Transactional     ▼               ▼  Fast GEO + Cache
         Source of Truth  PostgreSQL      Redis GEO
         (orders, claims, │               (riders:geo,
          jobs, events)   │                latest samples)
                          ▲
                    ┌─────┴────────────────────────┐
                    │       tomato-worker          │
                    │  FOR UPDATE SKIP LOCKED      │
                    │  30s Offer Expiry Reaper     │
                    │  Batching + Surge Engine     │
                    └──────────────────────────────┘
```

### Core Modules
- **`internal/auth`**: HS256 JWT issuance/verification, role-based access control (`customer`, `restaurant`, `rider`, `admin`), and `POST /api/eval/actors` test seeding (controlled by `EVAL_ENABLED`).
- **`internal/orders`**: Idempotent order creation (`Idempotency-Key` + SHA-256 request hash), strict order state machine (`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` + role-scoped `CANCELLED`), atomic `dispatch_jobs` enqueue on `READY`, and HMAC-SHA256 payment webhook verification (`X-Signature`) with replay rejection (`409`).
- **`internal/location`**: High-frequency GPS ingestion (`POST /api/riders/:id/location`) writing to a separate `rider_locations` table (zero lock contention with rider capacity records) plus Redis GEO (`GEOADD`), out-of-order timestamp rejection, and 60-second offline detection sweeper.
- **`internal/dispatch`**: Async dispatch workers consuming `dispatch_jobs` via `FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY dispatch_wakeup`, 30-second offer expiry & escalation reaper, partial unique constraints preventing double assignment & capacity violations, plus **same-restaurant 2-order batching** and **surge-aware dispatch priority**.
- **`internal/tracking`**: Realtime Server-Sent Events (`GET /api/orders/:id/track`) with `Last-Event-ID` durable replay, immediate authorized `snapshot`, versioned `status_update` / `rider_location` / `eta_update` frames, and stale-signal handling when a rider is silent > 60s.
- **`internal/support`**: `POST /api/support/ask` and `GET /api/ops/delays` backed by read-only database tools (`get_order_status`, `get_rider_telemetry`, `get_dispatch_history`, `classify_delay_reason`) with optional OpenAI-compatible tool calling and a deterministic grounded fallback.

## Walkthrough Design Highlights

1. **How double assignment and over-capacity are prevented under parallel dispatch**:
   - Every pending offer (`OFFERED`) and confirmed assignment (`ACCEPTED`) occupies a physical slot (`slot_index` in `0..capacity-1`) in `dispatch_claims`.
   - Two PostgreSQL partial unique indexes enforce structural invariants at the database level:
     - `uq_live_claim_per_order` on `(order_id) WHERE status IN ('OFFERED', 'ACCEPTED')` guarantees **at most one live rider claim per order**.
     - `uq_live_claim_per_rider_slot` on `(rider_id, slot_index) WHERE status IN ('OFFERED', 'ACCEPTED')` guarantees **no rider can exceed carrying capacity**.
   - Workers lock `(order, rider)` in consistent order; `FOR UPDATE SKIP LOCKED` prevents workers from contending on the same job.

2. **What happens when a rider accepts after the 30-second timeout**:
   - `POST /api/riders/:id/offers/:offerId/accept` locks the claim, order, and rider rows, then rechecks `expires_at <= NOW()` against PostgreSQL's authoritative wall clock **after** lock acquisition.
   - Even if the background expiry reaper has not yet run, an acceptance at or past the deadline transitions the claim to `EXPIRED`, wakes up the `dispatch_jobs` row to offer the next nearest rider, and returns `409 OFFER_EXPIRED`.
   - An idempotent retry of an already-accepted offer returns `200 OK` with the confirmed assignment.

3. **How location writes scale**:
   - `rider_locations` is stored separately from `riders` and `dispatch_claims` so 5-second GPS pings never acquire locks on capacity or assignment rows.
   - Latest samples are cached in memory + Redis GEO (`GEOADD`), out-of-order stale timestamps are rejected without overwriting newer positions, and SSE tracking coalesces superseded GPS frames in bounded per-subscriber channels.

## API Contract & Docs

- **OpenAPI / Swagger UI**: `GET /docs` and `GET /openapi.json`
- **Order API**: `POST /api/orders` (requires `Idempotency-Key`), `GET /api/orders/:id`, `POST /api/orders/:id/status`, `GET /api/orders/:id/track` (SSE; supports `Authorization: Bearer <jwt>` or `?token=<jwt>`)
- **Rider API**: `POST /api/riders/:id/location`, `GET /api/riders/:id/offers`, `POST /api/riders/:id/offers/:offerId/accept`
- **Payments**: `POST /api/payments/webhook` (`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`, default secret `whsec_aiopen_r2_test`)
- **AI Support & Ops**: `POST /api/support/ask`, `GET /api/ops/delays`, `GET /api/ops/surge`
- **Eval Hook**: `POST /api/eval/actors` (enabled via `EVAL_ENABLED=true`)

### Bonus Features Implemented
1. **Two-Order Route Batching**: Same-restaurant orders with open pickup and <= 3 minutes added detour can be batched onto a rider with spare capacity (`batched: true`).
2. **Surge-Aware Assignment**: Computes geographic demand-to-supply ratio (`1.0x` to `2.0x`), accelerates dispatch retries in shortage zones, and applies waiting-age priority to prevent starvation.
3. **Per-Category Rate Limiting**: Token-bucket rate limiter with separate tiers for order creation, location pings, offer polling, support, eval seeding, and SSE reconnects (`429 RATE_LIMITED` + `Retry-After`).

## Running Locally & Testing

### Docker Compose
```bash
docker compose up --build
```
The API and Swagger docs will be available at `http://localhost:8080/docs`.

### Running Tests
```bash
# Unit + live PostgreSQL race & integration tests
TEST_DATABASE_URL="postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable" go test -v -race ./...
```

### Running the Simulator (200 Orders, 100 Moving Riders)
```bash
go run ./cmd/simulator -url http://127.0.0.1:8080 -riders 100 -orders 200 -duration 90s

# Evaluator 300 orders / 2 minute stress profile:
go run ./cmd/simulator -url http://127.0.0.1:8080 -riders 100 -orders 300 -duration 120s
```
