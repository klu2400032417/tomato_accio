# Tomato Live

Production-grade backend for real-time food order dispatch and live rider tracking built with **Python 3.12**, **FastAPI**, **SQLAlchemy 2.0 (async)**, **PostgreSQL**, **Redis (GEO + Pub/Sub + Queue/Locks)**, and **Docker Compose**.

## Architecture

```
                        +-----------------------------+
  Customer / Restaurant |         FastAPI API         |  SSE Clients
  Rider / Payment WH -->|   (app/main.py + routers)   |---(GET /track)--->
                        |  JWT RBAC | Pydantic v2     |
                        |  Rate Limiter | Uniform Err |
                        +------+---------------+------+
                               |               |
                     SQLAlchemy 2.0      Redis Pipeline
                       (asyncpg)       (GEO/Heartbeat/PubSub)
                               |               |
                 +-------------v---+    +------v--------------+
                 |   PostgreSQL    |    |        Redis        |
                 | - orders        |    | - riders:geo        |
                 | - rider_offers  |    | - riders:heartbeat  |
                 | - riders        |    | - riders:last_seen  |
                 | - webhook_evts  |    | - dispatch:queue    |
                 | - idempotency   |    | - dispatch:retry    |
                 | - status_events |    | - order:events:*    |
                 +--------+--------+    +------+-------+------+
                          |                    ^       |
                          |   FOR UPDATE /     |       | BLPOP + Pub/Sub
                          |   SKIP LOCKED      |       |
                          +--------+-----------+       |
                                   |                   v
                        +----------+--------------------+---+
                        |     Async Dispatch Worker         |
                        |   (python -m app.workers.main)    |
                        | - Expanding radius GEOsearch      |
                        |   (2km -> 5km -> 10km)            |
                        | - 30s offer timeout & re-dispatch |
                        | - 60s offline-rider sweeper       |
                        +-----------------------------------+
```

## Project Layout

- `app/api/` — `auth.py`, `orders.py`, `riders.py`, `payments.py`, `support.py`, `dispatch.py`, `eval.py`
- `app/domain/` — `order_state_machine.py`, `eta.py`, `delay_classifier.py`, `batching_surge.py`
- `app/workers/` — `dispatch_worker.py` (queue consumer, surge-aware & batching scorer, offer timeout/re-dispatch loop, offline-rider sweeper), `main.py`
- `app/realtime/` — `sse_hub.py` (Redis Pub/Sub -> Server-Sent Events with initial snapshot + keep-alive)
- `app/core/` — `config.py`, `security.py`, `errors.py`, `hmac_utils.py`, `rate_limit.py`, `database.py`, `redis_client.py`, `models.py`, `schemas.py`, `logging.py`
- `tests/` — `test_domain_unit.py`, `test_dispatch_race.py`
- `scripts/simulate.py` — async simulator for 200 orders and 100 moving riders

## Quickstart

1. Copy environment variables (optional; `docker-compose.yml` loads `.env.example` automatically):
   ```bash
   cp .env.example .env
   ```
2. Start the full stack (`postgres`, `redis`, `api`, `worker`):
   ```bash
   docker compose up --build -d
   ```
3. Check health and interactive OpenAPI docs:
   - Health: http://localhost:8000/health
   - Swagger UI: http://localhost:8000/docs
4. Run the test suite (unit + concurrent integration race tests):
   ```bash
   docker compose exec api pytest -v
   ```
5. Run the load simulator (200 orders + 100 moving riders):
   ```bash
   docker compose exec api python scripts/simulate.py --orders 200 --riders 100
   ```

## Uniform Error Format

Every error response (4xx, 5xx, validation, auth, state transition, rate limit) follows one consistent schema:

```json
{
  "error": {
    "code": "INVALID_STATE_TRANSITION",
    "message": "Cannot transition order from 'PLACED' to 'READY'",
    "details": { "from": "PLACED", "to": "READY", "allowed_next": ["ACCEPTED", "CANCELLED"] }
  }
}
```

## ETA Calculation

ETA uses the Haversine great-circle distance divided by `AVERAGE_CITY_SPEED_KMH` (default `25.0 km/h`):

- `PICKED_UP`: rider → customer (falls back to restaurant → customer if rider position is unavailable).
- `READY` with assigned rider: (rider → restaurant + restaurant → customer) + 60s pickup buffer.
- `PLACED` / `ACCEPTED` / unassigned `READY`: restaurant → customer + 300s baseline prep buffer.
- `DELIVERED` / `CANCELLED`: `0`.

## Bonus Features Implemented

1. **Route-Aware Batching (up to 2 orders per rider)** — `app/domain/batching_surge.py`
   - When a rider is carrying 1 active order (`READY` or `PICKED_UP`) and has remaining capacity (`capacity >= 2`), the dispatch worker evaluates pickup proximity (`BATCH_PICKUP_RADIUS_KM`, default `1.0 km`) and sequential drop-off detour (`BATCH_MAX_DETOUR_KM`, default `2.5 km`).
   - Route-compatible pairs receive a dispatch score bonus (stronger during surge), while incompatible busy riders receive a penalty so idle or aligned riders are preferred.
   - `POST /api/riders/{id}/offers/{offerId}/accept` returns `is_batched: true` when the rider holds 2 orders, and `dispatch_offered` SSE events include `is_batched`, `batched_with_order_id`, and `batch_detour_km`.
2. **Surge-Aware Assignment** — `app/domain/batching_surge.py`
   - Computes real-time demand (`READY` unassigned orders) vs supply (online riders with free capacity): `NORMAL (1.0x)`, `MODERATE (1.15x)`, `HIGH (1.35x)`, `EXTREME (1.6x)`.
   - Automatically expands search radii (`+50%`) under `HIGH`/`EXTREME` surge, relaxes per-rider load penalties, and strengthens batching incentives to sustain throughput.
   - Live metrics endpoint: `GET /api/dispatch/metrics` (demand, supply, surge level/multiplier, active batched riders, rate-limit settings).
3. **Sliding-Window Rate Limiting** — `app/core/rate_limit.py`
   - Redis sorted-set sliding window raised to **`3000` requests / `60s`** by default (configurable via `RATE_LIMIT_REQUESTS` / `RATE_LIMIT_WINDOW_SECONDS`), emitting `X-RateLimit-Limit` and `X-RateLimit-Remaining` headers and uniform `429 RATE_LIMIT_EXCEEDED` responses with `Retry-After`.

## Walkthrough Answers

### (a) How double assignment is prevented

Double assignment and capacity overflows are prevented using **three defense-in-depth layers** inside a single PostgreSQL transaction on `POST /api/riders/{id}/offers/{offerId}/accept`:

1. **Deterministic row-level pessimistic locking (`SELECT ... FOR UPDATE`)**: Every accept locks rows in the strict order `orders -> rider_offers -> riders` (preventing deadlocks). Under concurrent requests for the same order, the second transaction blocks until the first commits, then observes `order.rider_id IS NOT NULL` (or `offer.status = 'EXPIRED'`) and returns HTTP `409 ORDER_ALREADY_ASSIGNED`.
2. **Atomic capacity enforcement**: While holding the `riders` row lock, the handler verifies `rider.active_order_count < rider.capacity` before incrementing `active_order_count += 1`. Three simultaneous accepts for a rider with `capacity = 2` serialize cleanly so at most two succeed and the third gets HTTP `409 RIDER_AT_CAPACITY`. When an assigned order transitions to `DELIVERED` or `CANCELLED`, `active_order_count` is decremented atomically under the same row lock.
3. **Database-level integrity constraints**:
   - Partial unique index `uq_rider_offers_one_accepted_per_order` on `rider_offers (order_id) WHERE status = 'ACCEPTED'` guarantees no two offers for the same order can ever both be accepted.
   - `CHECK (active_order_count >= 0 AND active_order_count <= capacity)` on `riders` prevents negative or over-capacity counts even under bugs.
   - The dispatch worker also counts `active_order_count + active_pending_offers < capacity` before issuing new offers to prevent offer-flooding a single nearby rider.

### (b) What happens when a rider accepts after timeout

The 30-second offer expiry is enforced **strictly server-side using PostgreSQL's clock (`now()`)**, never trusting client timestamps:

1. **On the accept endpoint**: Inside the `FOR UPDATE` transaction, the API checks `offer.status == 'EXPIRED'` or `NOT (expires_at > now())` directly against PostgreSQL. If expired, it atomically marks `offer.status = 'EXPIRED'` and `responded_at = now()`, commits that transition, and rejects the request with HTTP `409` and error code `OFFER_EXPIRED`.
2. **In the background worker**: Every second, `DispatchWorker.expire_overdue_offers()` sweeps `PENDING` offers with `expires_at <= now()` using `SELECT ... FOR UPDATE SKIP LOCKED`, marks them `EXPIRED`, and immediately re-enqueues any still-unassigned `READY` order onto `dispatch:queue` so the worker offers it to the next nearest eligible rider (excluding riders who already timed out or rejected for that order).
3. **In `GET /api/riders/:id/offers`**: The query explicitly filters `status = 'PENDING' AND expires_at > now()`, so expired offers disappear immediately even before the sweeper tick runs.

### (c) How location writes scale

Rider GPS pings arrive roughly every 5 seconds per rider (`100` riders = `20 req/s`; `10,000` riders = `2,000 req/s`). Tomato Live keeps location ingestion off the PostgreSQL hot path:

1. **Single pipelined Redis write**: Each `POST /api/riders/:id/location` executes one non-transactional Redis pipeline with:
   - `GEOADD riders:geo lng lat rider_id` (`O(log N)` sorted-set update for spatial indexing),
   - `SET riders:heartbeat:{rider_id} <ts> EX 60` (automatic TTL expiry for liveness),
   - `ZADD riders:last_seen <ts> rider_id` (index for the offline sweeper),
   - `HSET riders:pos:{rider_id} lat <lat> lng <lng> ts <ts>` (constant-time lookup for SSE snapshots & ETA).
2. **Throttled PostgreSQL sync**: A Redis `SET riders:db_synced:{id} 1 NX EX 30` flag ensures each rider updates its PostgreSQL `riders` row at most once every 30 seconds (cutting DB write load by ~6x per rider at 5s ping cadence).
3. **Fan-out via Redis Pub/Sub**: Active order IDs for a rider are tracked in a Redis set `rider:active_orders:{rider_id}` (maintained on accept and removed on delivery/cancel). Idle riders perform zero order queries on location pings; riders with active orders recompute ETA in-memory (Haversine) and publish directly to `order:events:{order_id}`, allowing SSE connections to scale horizontally across API replicas.
4. **Offline exclusion without heavy scans**: Dispatch checks `EXISTS riders:heartbeat:{id}` in a single pipeline before offering, so silent riders (>60s) are excluded instantly, while the periodic sweeper (`ZRANGEBYSCORE riders:last_seen -inf now-60`) removes stale members from `riders:geo` in bounded batches and flips `is_online = false` in PostgreSQL.
