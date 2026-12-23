# QueueFlow: Distributed Job Queue (local prototype)

A fault-tolerant job processing engine with priority scheduling, concurrent
workers, automatic retries, lease-based crash recovery and real-time
observability. It runs **entirely locally**, with no Redis, PostgreSQL, Docker or
cloud services. Persistence is a single SQLite file through a pure-Go driver
(no CGO). The architecture keeps Redis and PostgreSQL as drop-in upgrades
behind interfaces.

> **Status:** Phases 1–5 of 6 are complete: the backend (priority
> scheduling, concurrent workers, retries, a DLQ, cancellation, timeouts,
> crash recovery, cron schedules, analytics, Prometheus metrics, a live SSE
> stream, backpressure, chaos controls) and the live dashboard. Phase 6 adds
> load testing, benchmarks and an OpenAPI spec. See
> [DEVELOPMENT_STATUS.md](DEVELOPMENT_STATUS.md) for progress and
> [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the design, the
> concurrency decisions and the sequence diagrams.

## Requirements

- Go 1.21+ (older versions fetch the pinned toolchain automatically; developed on 1.27). Nothing else for the backend.
- Node 20+, only to build the dashboard (about 225 MB of `node_modules`). The built dashboard is served by the Go server, so Node isn't needed to run it.

## Run the backend

```bash
cd backend
go run ./cmd/api
```

On first start this creates `backend/data/queueflow.db`, applies migrations,
starts 4 embedded workers (4 slots each) and listens on `http://127.0.0.1:8080`.
Stop it with Ctrl+C for a graceful shutdown: in-flight jobs finish (or are
released back to the queue at the deadline) and the workers deregister.

## Dashboard

Build it once; the Go server then serves it at `http://127.0.0.1:8080/`:

```bash
cd frontend
npm install
npm run build        # writes frontend/dist, which the api serves (QF_UI_DIR)
```

Restart `go run ./cmd/api` from `backend/` after the first build (the server
logs `dashboard enabled`). Until then it serves the API only.

To work on the dashboard with hot reload, run the backend as usual and, in a
second terminal:

```bash
cd frontend
npm run dev          # http://localhost:5173, proxies /api to :8080 (QF_API overrides)
```

Other scripts: `npm run typecheck`, `npm test`, `npm run preview`.

The npm scripts call each tool through `node` instead of the usual `.bin`
shims, because those shims break when the project path contains `&` (as it
does on the development machine).

The Testing page is the quickest tour: send the *Long* preset, crash a busy
worker, and watch its jobs get recovered on Overview and in Events.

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
| `POST /api/v1/jobs/:id/retry` · `/replay`, `DELETE /api/v1/jobs/:id`, `POST /api/v1/jobs/bulk` | Retry a failed or dead job (fresh attempt budget, history kept); replay as a new job; delete a finished job; bulk `retry`/`replay`/`cancel`/`delete` |
| `GET /api/v1/dlq` · `/dlq/summary` · `/dlq/:id`, `POST /dlq/:id/retry` · `/replay`, `DELETE /dlq/:id`, `POST /dlq/bulk` | Dead letter queue with failure categories (`timeout`, `worker_lost`, `panic`, `no_handler`, `unrecoverable`, `retries_exhausted`) |
| `GET /api/v1/workers` · `/workers/:id` · `/jobs` · `/metrics`, `PUT /workers/scale`, `POST /workers/:id/crash` | Worker registry with CPU and memory, execution history and metrics; resize the embedded pool; simulate a crash |
| `GET/POST /api/v1/schedules`, `GET/PATCH/DELETE /schedules/:id`, `POST /:id/enable` · `/disable` · `/trigger`, `POST /schedules/preview` | Cron schedules (5-field cron, `@daily` etc., IANA timezones) with readable descriptions and next-run previews |
| `GET /api/v1/analytics/{overview,throughput,latency,workers,failures,queue-depth,priorities}?range=5m…7d` | Dashboard analytics (p50/p95/p99, queue wait, utilisation, failure breakdowns) |
| `GET /api/v1/stream` | Server-Sent Events: live `event` frames (resumable with `Last-Event-ID`) and `stats` snapshots |
| `GET/PUT /api/v1/chaos/settings`, `POST /chaos/stall-db`, `GET /demo/presets`, `POST /demo/workload` | Fault injection (extra latency, failure rate, DB writer stall) and demo workload presets |
| `GET /metrics` | Prometheus text format |
| `GET /health` · `/ready` · `/api/v1/system/status` | Liveness, readiness, system overview (including the live worker pool and dispatcher state) |
| `GET /` and any other page path | The dashboard, when `frontend/dist` has been built |

Submissions get `429` with `Retry-After` when a queue's `max_depth` or
`QF_MAX_PENDING` is exceeded, and when a client goes over the per-IP API rate limit.

## Tests

```bash
cd backend
go vet ./...
go test ./...

cd ../frontend
npm run typecheck
npm test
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
  internal/engine    startup recovery, promoter, lease reaper, health monitor, extra loops
  internal/scheduler cron parser, CronScheduler, schedule management
  internal/metrics   analytics, time-series sampler, Prometheus exposition
  internal/stream    SSE hub tailing the events table
  internal/sysstats  process CPU/memory sampling (no cgo)
  internal/retry     backoff policies
  internal/handlers  demo job handlers, chaos knobs, workload presets
  internal/jobs      submission, validation, idempotency, cancellation
  internal/queues    queue management
  internal/api       Gin router, middleware, handlers
frontend/
  src/pages          one file per page (lazily loaded)
  src/components     layout, slot board, charts, tables, dialogs, ui/ primitives
  src/lib            typed API client, live stream, hooks, formatting, theme
docs/ARCHITECTURE.md design, decisions, diagrams
```

## Delivery guarantee

QueueFlow provides **at-least-once** execution with idempotency support. It does
**not** claim exactly-once execution: a worker can finish a side effect and
crash before acknowledging, and the job will then run again. See
[docs/ARCHITECTURE.md §D10](docs/ARCHITECTURE.md#d10-delivery-guarantee-at-least-once-never-exactly-once).
