# QueueFlow: Distributed Job Queue (local prototype)

A fault-tolerant job processing engine with priority scheduling, concurrent
workers, automatic retries, lease-based crash recovery and real-time
observability. It runs **entirely locally**, with no Redis, PostgreSQL, Docker or
cloud services. Persistence is a single SQLite file through a pure-Go driver
(no CGO). The architecture keeps Redis and PostgreSQL as drop-in upgrades
behind interfaces.

> **Status:** Phase 1 of 6 is complete (backend foundation and SQLite). See
> [DEVELOPMENT_STATUS.md](DEVELOPMENT_STATUS.md) for progress and
> [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the design, the
> concurrency decisions and the sequence diagrams.

## Requirements

- Go 1.21+ (older versions fetch the pinned toolchain automatically; developed on 1.27). Nothing else for the backend.
- Node 20+ for the dashboard (Phase 5).

## Run the backend

```bash
cd backend
go run ./cmd/api
```

On first start this creates `backend/data/queueflow.db`, applies migrations and
listens on `http://127.0.0.1:8080`. Stop it with Ctrl+C for a graceful shutdown.

Optional configuration: copy `.env.example` to `backend/.env` and edit. Real
environment variables override the file.

### Seed demo data

With the server running, in a second terminal:

```bash
cd backend
go run ./cmd/seed -n 200          # 4 demo queues + 200 mixed jobs
```

### Try the API

```bash
curl -X POST http://127.0.0.1:8080/api/v1/jobs \
  -H "Content-Type: application/json" -H "Idempotency-Key: rpt-1024" \
  -d '{"name":"generate-monthly-report","type":"report_generation",
       "payload":{"report_id":"RPT-1024","format":"pdf"},
       "priority":"high","max_retries":3,"timeout":120}'

curl "http://127.0.0.1:8080/api/v1/jobs?status=QUEUED&priority=high,critical&sort=priority&order=asc"
curl  http://127.0.0.1:8080/api/v1/system/status
```

| Endpoint | Description |
|---|---|
| `POST /api/v1/jobs` | Submit a job (`201`). Replaying with the same `Idempotency-Key` returns `200` and the original job; a different body returns `422`. |
| `GET /api/v1/jobs` | Filter by `status`, `priority`, `queue`, `type`, `worker`, `q`, `created_after/before`; sort with `sort` and `order`; page with `limit` and `offset`. |
| `GET /api/v1/jobs/:id` · `/events` · `/attempts` | Job detail, execution timeline, attempts |
| `POST/GET /api/v1/queues`, `GET/PATCH/DELETE /api/v1/queues/:id` | Queue management (`DELETE` refuses active jobs unless `?force=true`; never while any job is processing) |
| `POST /api/v1/queues/:id/pause` · `/resume` | Pause or resume dispatch |
| `GET /api/v1/events` | Structured event log (`severity`, `component`, `type`, `job_id`, `worker_id`, `q`, `since`, `until`, `before_id`) |
| `GET /health` · `/ready` · `/api/v1/system/status` | Liveness, readiness, system overview |

## Tests

```bash
cd backend
go vet ./...
go test ./...
```

## Layout

```
backend/
  cmd/api            server entry point
  cmd/seed           demo workload generator
  internal/domain    entities, state machine, priorities
  internal/store     repository interfaces (+ sqlite/ implementation, migrations)
  internal/jobs      submission, validation, idempotency
  internal/queues    queue management
  internal/api       Gin router, middleware, handlers
docs/ARCHITECTURE.md design, decisions, diagrams
```

## Delivery guarantee

QueueFlow provides **at-least-once** execution with idempotency support. It does
**not** claim exactly-once execution: a worker can finish a side effect and
crash before acknowledging, and the job will then run again. See
[docs/ARCHITECTURE.md §D10](docs/ARCHITECTURE.md#d10-delivery-guarantee-at-least-once-never-exactly-once).
