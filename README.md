# realtime-inventory

Backend for inventory tracking, order placement, and live supplier stock updates built with FastAPI, PostgreSQL, Redis Streams, and SSE.

Postgres handles all writes as the source of truth, Redis serves catalog reads and streams updates, and background workers keep the two in sync even if events arrive out of order or Redis restarts.

## Architecture

```mermaid
flowchart LR
    Client[Shop / Supplier] -->|Row-locked Tx| PG[(PostgreSQL 15)]
    PG -->|Poll unsent rows| Relay[Outbox Relay]
    Relay -->|XADD| Stream[(Redis Stream: inventory:events)]
    Stream -->|Consumer Group| Proj[Projector + Lua CAS]
    Proj -->|HSET / SADD| Cache[(Redis 7 Catalog)]
    Stream -->|Shared XREAD| Hub[FastAPI SSEHub]
    Hub -->|asyncio.Queue| Viewer[Supplier Viewer]
    PG -.->|10s drift check| Recon[Reconciler]
    Recon -.->|Lua-guarded repair| Cache
```

### How it works

- **Orders and stock updates:** `POST /orders` and `PATCH /inventory/{inventory_id}/stock` lock the target row in Postgres, update quantity, bump a `version` column, and write an event row to `inventory_outbox` in the same transaction. Orders also check `Idempotency-Key` so retries don't double-charge or double-deduct stock.
- **Outbox to Redis:** `outbox_relay` polls committed outbox rows and pushes them into the `inventory:events` Redis stream. Keeping the DB write and Redis publish decoupled avoids partial failures where Postgres commits but Redis misses the update.
- **Stale update guard:** `projector` reads from the stream and updates Redis catalog hashes using a Lua script. If an incoming event has a version lower than or equal to what's already cached, Redis ignores it.
- **Live supplier feed (SSE):** Rather than opening a Redis connection per browser tab, FastAPI runs one shared `XREAD` loop and fans events out to per-supplier `asyncio.Queue`s. Browsers trade their JWT for a short-lived single-use ticket (`POST /supplier/stream-ticket`) to open the EventSource stream, and pass `Last-Event-ID` on reconnect to replay missed events via `XRANGE`.
- **Fallback and self-healing:** If the Redis catalog index is missing, `GET /catalog` falls back directly to Postgres. Every 10 seconds, `reconciler` diffs Postgres against Redis and repairs missing/drifted items (using the same Lua version check) while cleaning up orphaned keys.

## Stack & Containers

Everything runs as 6 containers via Docker Compose:

| Container | Process | Role |
| :--- | :--- | :--- |
| `inv_api` | `uvicorn app.main:app` | REST API, JWT auth, SSE hub, and `/viewer` UI |
| `inv_outbox_relay` | `python -m app.workers.outbox_relay` | Relays `inventory_outbox` rows to Redis Streams |
| `inv_projector` | `python -m app.workers.projector` | Updates Redis catalog hashes from the stream |
| `inv_reconciler` | `python -m app.workers.reconciler` | Periodic Postgres-to-Redis drift check and repair |
| `inv_postgres` | `postgres:15-alpine` | Primary DB (host port `5433`, persistent `pg_data` volume) |
| `inv_redis` | `redis:7-alpine` (`--appendonly yes`) | Streams, catalog cache, SSE tickets, reconciler stats |

## Endpoints

| Endpoint | Auth | Notes |
| :--- | :--- | :--- |
| `POST /auth/register` | None | Create a `supplier` or `shop` account |
| `POST /auth/login` | None | Returns JWT `access_token` |
| `POST /inventory` | Supplier JWT | Add a new SKU |
| `PATCH /inventory/{inventory_id}/stock` | Supplier JWT | Adjust stock by `delta` (`!= 0`) |
| `POST /orders` | Shop JWT + `Idempotency-Key` | Place order atomically; returns `409` if out of stock |
| `GET /catalog` | None | Reads from Redis, falls back to Postgres on cache miss |
| `GET /catalog/reconciler-stats` | None | Run count, drift detected, items repaired, orphans removed |
| `POST /supplier/stream-ticket` | Supplier JWT | Issues single-use Redis ticket for SSE |
| `GET /supplier/stream?ticket=...` | Ticket | Supplier-filtered SSE stream (supports `Last-Event-ID`) |
| `GET /viewer` | None | Minimal live dashboard for testing supplier feeds |
| `GET /health` | None | Basic health check |

## Running locally

1. Add a `.env` file in the root with your `JWT_SECRET` (Compose handles the internal `postgres:5432` and `redis:6379` URLs for the containers).
2. Boot the stack:
   ```bash
   docker compose up --build -d
   docker compose ps
   ```
3. Useful URLs once running:
   - API docs: `http://127.0.0.1:8000/docs`
   - Live viewer: `http://127.0.0.1:8000/viewer`
   - Reconciler stats: `http://127.0.0.1:8000/catalog/reconciler-stats`
4. Stop everything:
   ```bash
   docker compose down
   ```

## Tests

```bash
pytest -v
```

5 integration tests across 3 files:
- `tests/test_concurrency.py` - fires concurrent orders at limited stock to verify zero oversells and idempotency key deduplication.
- `tests/test_phase3_recovery.py` - checks that the Lua script drops stale versions and `GET /catalog` falls back to Postgres when `catalog:items` is deleted.
- `tests/test_phase4_resilience.py` - checks `Last-Event-ID` SSE replay and confirms `reconcile_once()` rebuilds the Redis catalog after a full `FLUSHDB`.

Note: if you run `test_phase3_recovery.py` while the full Compose stack is up, stop `inv_reconciler` first (`docker stop inv_reconciler`) so it doesn't auto-heal the deleted Redis key before the fallback assertion runs, then start it back up afterward.

## Load test results

Tested against the 6-container Compose stack locally for 60 seconds with 50 concurrent users (ramp-up 10/s). All shop orders and supplier restocks hit a single shared SKU to force row-lock contention:

```bash
locust -f locustfile.py --headless -u 50 -r 10 -t 60s --host [http://127.0.0.1:8000](http://127.0.0.1:8000)
```

| Endpoint | Requests | Failures | p50 | p95 | Req/s |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `GET /catalog` | 3,365 | 0% | 22 ms | 49 ms | 57.62 |
| `POST /orders` | 2,020 | 0% | 310 ms | 760 ms | 34.59 |
| `PATCH /inventory/{inventory_id}/stock` | 656 | 0% | 240 ms | 600 ms | 11.23 |
| `POST /supplier/stream-ticket` | 650 | 0% | 22 ms | 50 ms | 11.13 |
| `POST /auth/register` & `/auth/login` | 100 | 0% | 1,700–1,800 ms | 3,000–3,100 ms | 1.72 |
| **Total** | **6,791** | **0%** | **35 ms** | **600 ms** | **116.29** (~136 steady-state) |

Redis reads (`GET /catalog` and ticket minting) stayed at 22 ms median even while 2,676 writes queued on the same Postgres row. Auth latencies were high only during the initial 50-user bcrypt ramp-up. No 5xx errors or deadlocks occurred.

### Container memory (`docker stats --no-stream` post-run)

| Container | RAM |
| :--- | :---: |
| `inv_postgres` | 47.57 MiB |
| `inv_api` | 43.43 MiB |
| `inv_outbox_relay` | 33.27 MiB |
| `inv_projector` | 32.55 MiB |
| `inv_reconciler` | 31.84 MiB |
| `inv_redis` | 9.82 MiB |
| **Total** | **198.48 MiB** |
