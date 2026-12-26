# Tomato

**City-scale real-time food delivery dispatch backend** written in Go, PostgreSQL, and Redis.

Designed for 50,000+ daily orders in a single city with transactional dispatch safety, high-frequency rider GPS ingestion, live Server-Sent Events (SSE) tracking with dynamic ETA, HMAC-signed idempotent payment webhooks, and tool-grounded AI order support.

> See [ARCHITECTURE.md](./ARCHITECTURE.md) for the full systems design, database invariants, failure recovery matrix, and scale-out plan.

---

## Key Features

- **Auth & RBAC (`internal/auth`)**: HS256 JWT authentication across `customer`, `restaurant`, `rider`, and `admin` roles, consistent error envelope (`{"error": {"code", "message", "details"}}`), and `EVAL_ENABLED`-gated actor seeding (`POST /api/eval/actors`).
- **Idempotent Orders & State Machine (`internal/orders`, `internal/domain`)**:
  - `Idempotency-Key` enforcement with SHA-256 request-hash verification (`409 IDEMPOTENCY_CONFLICT` on payload mismatch).
  - Strict lifecycle transitions: `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` plus role-scoped `CANCELLED`.
  - Restaurant acceptance is strictly gated on confirmed payment; paid pre-pickup cancellations atomically record pending refunds.
- **Signed Payment Webhooks (`internal/orders`)**: Constant-time HMAC-SHA256 `X-Signature` verification (`t=<unix>,v1=<hex>`) against exact raw request bytes, 5-minute replay window, amount verification, and `409 DUPLICATE_PAYMENT_EVENT` replay rejection.
- **High-Frequency Rider Locations (`internal/location`)**: Isolated `rider_locations` persistence + Redis GEO (`riders:geo`), out-of-order timestamp rejection, 5 km nearest-rider search, and a background sweeper marking riders silent for >60 seconds offline.
- **Concurrent-Safe Async Dispatch (`internal/dispatch`)**:
  - `READY` transitions atomically enqueue `dispatch_jobs` and notify workers via PostgreSQL `LISTEN/NOTIFY` (`never` inside the HTTP handler).
  - `FOR UPDATE SKIP LOCKED` worker leases, 30-second offer TTL, post-lock DB `clock_timestamp()` deadline checks (`409 OFFER_EXPIRED`), and automatic next-rider escalation.
  - Database partial unique indexes (`uq_live_claim_per_order`, `uq_live_claim_per_rider_slot`) make double assignment and over-capacity writes structurally impossible.
- **Realtime SSE Tracking & ETA (`internal/tracking`)**: `GET /api/orders/:id/track` delivers an immediate authorized `snapshot`, supports `Last-Event-ID` replay, streams live `rider_location` and `status_update` events with recalculated ETA, and marks `STALE_SIGNAL` when a rider goes silent >60s.
- **Grounded AI Support & Ops (`internal/support`)**: `POST /api/support/ask` and `GET /api/ops/delays` answer order status and delay-reason queries strictly through read-only DB tool calls (with optional OpenAI-compatible LLM tool-calling and a deterministic fallback).
- **Bonus Capabilities**:
  1. **2-Order Route Batching**: Batches same-restaurant orders with open pickup onto a single rider when spare capacity exists and added detour is `<= 180s`.
  2. **Surge-Aware Assignment**: Dynamically computes geographic demand-to-supply multipliers (`1.0x`–`2.0x`), accelerates shortage-zone dispatch retries, and prioritizes aged waiting orders.
  3. **Per-Category Rate Limiting**: Token-bucket rate limiter with dedicated quotas per endpoint class (`429 RATE_LIMITED` + `Retry-After`).

---

## Project Layout

```text
├── cmd/
│   ├── server/          # HTTP API, SSE gateway, and optional embedded dispatch worker
│   ├── worker/          # Standalone horizontal dispatch worker process
│   └── simulator/       # Load simulator (100 moving riders, 200–300 concurrent orders)
├── internal/
│   ├── api/             # Gin router, strict JSON binding, rate limiter, OpenAPI /docs
│   ├── auth/            # JWT issuance/verification, RBAC middleware, eval actor seeder
│   ├── config/          # Environment configuration loader
│   ├── db/              # pgxpool setup and advisory-locked embedded SQL migrations
│   ├── dispatch/        # Async job workers, offer lifecycle, expiry reaper, batching, surge
│   ├── domain/          # Core entities, state machine policy, error types, geo math
│   ├── location/        # Rider GPS ingestion, Redis GEO + PG spatial queries, offline sweep
│   ├── orders/          # Idempotent checkout, transitions, refunds, payment webhook handler
│   ├── support/         # Tool-grounded AI support & operational delay classifier
│   └── tracking/        # Bounded-channel SSE hub & durable order_events replay
├── migrations/          # Embedded PostgreSQL schema (001_init.sql)
├── tests/               # End-to-end & concurrency race integration tests
├── Dockerfile
├── docker-compose.yml
├── ARCHITECTURE.md
└── README.md
```

---

## Quick Start

### 1. Run with Docker Compose

```bash
export JWT_SECRET="$(openssl rand -hex 32)"  # persist privately for subsequent restarts
docker compose up -d --build
```

Services started:
- **API & Docs**: `http://localhost:8080` (Swagger UI at `http://localhost:8080/docs`, spec at `/openapi.json`, health at `/health`)
- **Dispatch Worker**: `tomato-worker` running alongside `tomato-server`
- **PostgreSQL 16**: `localhost:5432`
- **Redis 7**: `localhost:6379`

### 2. Run Locally (Go + PostgreSQL)

```bash
export DATABASE_URL="postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable"
export REDIS_URL="redis://localhost:6379/0"   # optional
export JWT_SECRET="$(openssl rand -hex 32)"
export EVAL_ENABLED="true"
export PAYMENT_WEBHOOK_SECRET="whsec_aiopen_r2_test"

go run ./cmd/server
```

---

## Configuration

| Variable | Default | Description |
|---|---|---|
| `PORT` | `8080` | HTTP server port |
| `DATABASE_URL` | `postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable` | PostgreSQL connection string |
| `REDIS_URL` | *(empty — PG fallback)* | Redis URL for `riders:geo` cache |
| `JWT_SECRET` | required (32+ bytes) | HS256 signing secret |
| `PAYMENT_WEBHOOK_SECRET` | required (evaluation Compose supplies `whsec_aiopen_r2_test`) | HMAC-SHA256 webhook verification secret |
| `WEBHOOK_TOLERANCE_SECONDS` | `300` | Allowed webhook timestamp skew (seconds) |
| `EVAL_ENABLED` | `false` (evaluation Compose enables it) | Enables `POST /api/eval/actors` test hook |
| `RUN_EMBEDDED_WORKER` | `true` | Runs async dispatch worker inside `tomato-server` |
| `DISPATCH_WORKERS` | `4` | Concurrent dispatch worker goroutines per process |
| `DISPATCH_POLL_INTERVAL_MS` | `200` | Idle job polling interval (ms) |
| `OFFER_TIMEOUT_SECONDS` | `30` | Rider offer acceptance deadline |
| `RIDER_OFFLINE_SECONDS` | `60` | Silence duration before marking rider offline |
| `DISPATCH_RADIUS_KM` | `5.0` | Nearest-rider search radius |
| `BATCHING_ENABLED` | `true` | Enables 2-order same-restaurant route batching |
| `BATCH_MAX_DETOUR_SECONDS` | `180` | Max added detour per customer for batching |
| `SURGE_ENABLED` | `true` | Enables demand/supply surge multiplier & priority |
| `RATE_LIMIT_ENABLED` | `true` | Enables per-category token-bucket rate limiting |
| `OPENAI_API_KEY` / `LLM_API_KEY` | *(empty)* | Optional API key for LLM tool-calling in `/api/support/ask` |
| `LLM_BASE_URL` | `https://api.openai.com/v1` | OpenAI-compatible base URL |
| `LLM_MODEL` | `gpt-4o-mini` | Model name when LLM key is set |

---

## API Overview

Interactive documentation and request/response schemas are served at **`GET /docs`** and **`GET /openapi.json`**.

| Endpoint | Auth | Purpose |
|---|---|---|
| `GET /health` | Public | Database, Redis, and SSE subscriber health check |
| `GET /docs`, `GET /openapi.json` | Public | Swagger UI and OpenAPI 3.0.3 specification |
| `POST /api/auth/register`, `/login` | Public | Actor registration and JWT login |
| `POST /api/eval/actors` | `EVAL_ENABLED` | Seed riders, restaurants, and customers with JWTs |
| `POST /api/orders` | `customer`, `admin` | Idempotent order creation (`Idempotency-Key` required; amounts in minor units) |
| `GET /api/orders/:id` | Owner / Assigned | Order details, live ETA, and active rider coordinates |
| `POST /api/orders/:id/status` | Role-scoped | Enforce state transitions and cancellations |
| `GET /api/orders/:id/track` | Owner / Assigned | SSE live tracking (`Authorization: Bearer` or `?token=`) |
| `POST /api/riders/:id/location` | `rider`, `admin` | High-frequency GPS ping ingestion |
| `GET /api/riders/:id/offers` | `rider`, `admin` | Poll active unexpired dispatch offers |
| `POST /api/riders/:id/offers/:offerId/accept` | `rider`, `admin` | Accept offer atomically before 30s deadline |
| `POST /api/payments/webhook` | `X-Signature` | Signed payment webhook (`t=<unix>,v1=<hmac_sha256>`) |
| `POST /api/support/ask` | Authenticated | Tool-grounded order status & delay explanation |
| `GET /api/ops/delays`, `/api/ops/surge` | `admin` / Auth | Ops delay breakdown and live zone surge snapshot |

---

## Testing & Simulation

### Unit & Concurrency Race Tests

Requires a running PostgreSQL instance for the integration/race suite in `tests/`:

```bash
TEST_DATABASE_URL="postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable" \
  go test -v -race -count=1 ./...
```

Verified coverage includes:
- Legal/illegal order transitions, payment gate, and cancellation/refund rules
- Webhook HMAC verification, timestamp expiry (`401`), and replay rejection (`409`)
- 8-worker parallel dispatch & duplicate accept races (`0` double assignments, `0` capacity violations)
- Post-timeout offer rejection (`409 OFFER_EXPIRED`) and escalation to next rider
- 60-second offline detection, out-of-order GPS rejection, same-restaurant batching, SSE live delivery, grounded AI support, and `429 RATE_LIMITED` enforcement

### Load Simulator

```bash
# 200 orders across 100 moving riders
go run ./cmd/simulator -url http://127.0.0.1:8080 -riders 100 -orders 200 -duration 60s

# 300 orders / 2-minute evaluator profile
go run ./cmd/simulator -url http://127.0.0.1:8080 -riders 100 -orders 300 -duration 120s
```

Observed results against the live Docker Compose stack (with Redis GEO, batching, surge, and rate limiting enabled): **200/200 orders delivered in `5.256s`**, **`0` double assignments**, **`0` errors**, `READY → Accept` **`p50 = 463 ms`**, **`p95 = 1153 ms`**.
