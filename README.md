# QueueFlow: Distributed Job Queue (local prototype)

A fault-tolerant job processing engine with priority scheduling, concurrent
workers, automatic retries, lease-based crash recovery and real-time
observability. It runs **entirely locally**, with no Redis, PostgreSQL, Docker or
cloud services. Persistence is a single SQLite file through a pure-Go driver
(no CGO). The architecture keeps Redis and PostgreSQL as drop-in upgrades
behind interfaces.

> **Status:** Phases 1–3 of 6 are complete. The backend executes jobs end to end
> with priority scheduling, concurrent workers, retries, a DLQ, cancellation,
> timeouts and crash recovery. The dashboard comes in Phase 5. See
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

On first start this creates `backend/data/queueflow.db`, applies migrations,
starts 4 embedded workers (4 slots each) and listens on `http://127.0.0.1:8080`.
Stop it with Ctrl+C for a graceful shutdown: in-flight jobs finish (or are
released back to the queue at the deadline) and the workers deregister.

### Standalone worker processes (optional)

Extra worker processes share only the SQLite file and claim jobs atomically,
so they can run alongside the embedded workers:

```bash
cd backend
go run ./cmd/worker -workers 2 -concurrency 4
```

Kill one abruptly (`taskkill /F /IM worker.exe` or `kill -9`) while it runs
long jobs. Within a few seconds the api marks it `DEGRADED`, then `OFFLINE`, and
re-queues its jobs once their leases expire. Another worker completes them,
and the abandoned attempt stays in each job's history.

Optional configuration: copy `.env.example` to `backend/.env` and edit. Real
environment variables override the file.

### Seed demo data

With the server running, in a second terminal:

```bash
cd backend
go run ./cmd/seed -n 200          # 4 demo queues + 200 mixed jobs
```

The demo handlers simulate work. Payload fields control them: `duration_ms`,
`fail_rate` (0–1), `permanent`, `panic` and `ignore_cancel`. Types:
`email.send`, `report.generate`, `file.process`, `ai.inference`,
`demo.flaky`, `demo.always_fail`, `demo.long_running`, `demo.timeout`,
`demo.panic`, `demo.permanent_fail`.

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
| `POST /api/v1/jobs/:id/cancel` | Cancel a waiting job (`200`) or ask a running job to stop cooperatively (`202`) |
| `POST/GET /api/v1/queues`, `GET/PATCH/DELETE /api/v1/queues/:id` | Queue management (`DELETE` refuses active jobs unless `?force=true`; never while any job is processing) |
| `POST /api/v1/queues/:id/pause` · `/resume` | Pause or resume dispatch |
| `GET /api/v1/events` | Structured event log (`severity`, `component`, `type`, `job_id`, `worker_id`, `q`, `since`, `until`, `before_id`) |
| `GET /health` · `/ready` · `/api/v1/system/status` | Liveness, readiness, system overview (including the live worker pool and dispatcher state) |

## Tests

```bash
cd backend
go vet ./...
go test ./...
```

## Layout

```
backend/
  cmd/api            server: API + control plane + embedded workers
  cmd/worker         standalone worker process
  cmd/seed           demo workload generator
  internal/domain    entities, state machine, priorities
  internal/store     repository interfaces (+ sqlite/ implementation, migrations)
  internal/queue     QueueBackend + in-memory priority dispatcher
  internal/worker    handler contract, worker pool, leases, heartbeats
  internal/engine    startup recovery, scheduler, lease reaper, health monitor
  internal/retry     backoff policies
  internal/handlers  demo job handlers
  internal/jobs      submission, validation, idempotency, cancellation
  internal/queues    queue management
  internal/api       Gin router, middleware, handlers
docs/ARCHITECTURE.md design, decisions, diagrams
```

## Delivery guarantee

QueueFlow provides **at-least-once** execution with idempotency support. It does
**not** claim exactly-once execution: a worker can finish a side effect and
crash before acknowledging, and the job will then run again. See
[docs/ARCHITECTURE.md §D10](docs/ARCHITECTURE.md#d10-delivery-guarantee-at-least-once-never-exactly-once).
