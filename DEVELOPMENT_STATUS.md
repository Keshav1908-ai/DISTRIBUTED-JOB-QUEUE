# Development Status

_Last updated: 2026-12-23_

## Phase plan

| # | Phase | Status |
|---|---|---|
| 1 | Backend foundation & SQLite | ✅ Complete |
| 2 | Dispatcher (priority + aging) & concurrent worker pool, claim/lease/ack, heartbeats, standalone worker | ✅ Complete |
| 3 | Retry/backoff, cancellation, timeouts, DLQ, lease reaper, startup recovery, graceful shutdown | ✅ Complete |
| 4 | Remaining REST endpoints (retry/replay/delete, workers, DLQ, schedules + cron, analytics, worker scaling, chaos actions) + SSE + `max_depth` backpressure | ⏭ Next |
| 5 | React dashboard (QueueFlow): all pages, live updates, chaos/testing panel | Pending |
| 6 | Integration & failure tests, load-test script, benchmark report, docs polish | Pending |

## Completed modules

### Phase 1: foundation
- Domain model, closed state machine (`CanTransition`/`SourcesOf`), priorities, ULID IDs, typed errors.
- SQLite store: WAL, a single writer (`BEGIN IMMEDIATE`) plus a read-only pool, and embedded migrations.
- Job submission: validation, idempotency (fingerprint + partial unique index), delayed jobs to `SCHEDULED`, durable-first enqueue.
- Queue management: create, update, pause/resume, safe delete.
- Gin API with request IDs, access logs, CORS allow-list, body limits, strict JSON, and an error envelope.
- Config, structured logging, `cmd/seed`.

### Phase 2: distributed execution
- **`queue.QueueBackend` + `Dispatcher`**: four FIFO heaps per queue, with strict, aging (static key `ready_at + rank × interval`) and weighted (8:4:2:1 smooth WRR) policies. It also handles round-robin across queues, pause, `max_concurrency`, token-bucket `rate_limit_per_sec`, a bounded buffer, dedupe, and broadcast wake-ups.
- **Lease protocol** (`store.LeaseRepository`):
  - `ClaimJob`: compare-and-set `QUEUED → PROCESSING` that opens an attempt row and installs a fresh fencing token.
  - `ClaimNext`: a single-statement pick-and-claim for standalone processes that honours pause, concurrency and aging.
  - `RenewLease`, which also surfaces cancel requests.
  - `FinishAttempt`: fenced by the token, and also updates worker counters.
- **Worker registry** (`store.WorkerRegistry`): register/upsert, heartbeat (revives degraded workers), deregister, stale detection (`DEGRADED` after 3 missed beats, `OFFLINE` after 6), and marking embedded workers offline on startup.
- **Worker pool** (`internal/worker`):
  - Resizable workers × concurrency slots; heartbeats; a lease keeper renewing at TTL/3.
  - Handler registry, `Permanent` errors, stack capture, and panic recovery with a real stack.
  - `DispatchSource` (embedded workers) and `PollSource` (standalone processes).
- **Demo handlers**: email, report, file and AI jobs, plus flaky, always-fail, long-running, timeout, panic and permanent-fail types. Payload knobs drive them.
- **`cmd/worker`**: a standalone worker process that shares only the database file.

### Phase 3: reliability
- **Retry policies**: fixed, exponential, and exponential with equal jitter, capped at 5 minutes. `Decide` chooses `RETRYING`, then `DEAD_LETTER`, or `FAILED` when `dead_letter=false`. Permanent errors skip straight to the DLQ.
- **Timeouts**: a per-attempt context deadline and a grace period. A handler that ignores cancellation is recorded as `TIMED_OUT` at timeout + grace, and its slot is held until it returns.
- **Cancellation**: waiting jobs are cancelled atomically. Running jobs are cancelled cooperatively through `cancel_requested`, which the worker sees on lease renewal. Exposed as `POST /api/v1/jobs/:id/cancel` (`200` or `202`).
- **Engine control plane** (`internal/engine`):
  - Startup recovery: the previous process's workers are marked `OFFLINE` and their jobs recovered immediately.
  - Promoter: moves due `SCHEDULED`/`RETRYING` jobs to `QUEUED`.
  - Lease reaper: fenced with the stale token.
  - Health monitor and reconcile, which rebuilds the dispatcher from SQLite.
- **Graceful shutdown**: HTTP stops first. Workers stop acquiring and drain while leases keep renewing. At the deadline, unfinished jobs are released to `QUEUED` with the attempt refunded and marked `ABANDONED`. Workers then deregister.
- **Simulated crash** (`Pool.Crash`) for the chaos panel.
- `/api/v1/system/status` now includes the live pool, dispatcher stats and handler types.

## Pending modules

- **Phase 4**:
  - Job endpoints: `POST /jobs/:id/retry`, `/replay`, `DELETE /jobs/:id`.
  - Workers, DLQ and schedules endpoints, including a cron parser and a `scheduler.Scheduler` interface.
  - Analytics (throughput, p50/p95/p99 latency, wait time, utilisation) behind `metrics.MetricsCollector`.
  - Worker scale and crash endpoints, plus a demo workload endpoint.
  - An SSE stream that tails the `events` table, so it also sees standalone-worker events.
  - `max_depth` → `429`.
- **Phase 5**: frontend. **Phase 6**: k6/Go load script, benchmark report, more failure simulations.

## Known issues / limitations

- `go test -race` is unavailable: it needs CGO and a C compiler, which is not installed on this low-resource machine. Concurrency tests instead assert invariants under real contention (single winner, executed-exactly-once counts).
- **One api process per database file.** On startup the api marks all `embedded` workers `OFFLINE`. A second api process on the same file would steal running jobs. Fencing keeps that safe, but it is wasteful. Standalone workers are fine in any number.
- Standalone workers enforce pause, `max_concurrency` and aging in SQL. They do **not** enforce `rate_limit_per_sec`, which lives in the embedded dispatcher's token bucket. The embedded dispatcher's concurrency count also does not include jobs held by standalone processes.
- A handler that never returns keeps its slot forever, since Go cannot kill goroutines. The attempt is still recorded as timed out and the job retried.
- When the reaper re-queues a job that a still-running *embedded* slot was holding, the job is re-dispatched by the next reconcile pass (≤5 s) instead of immediately.
- No authentication (the API binds to `127.0.0.1` by default).

## Tests executed

`cd backend && go vet ./... && go test ./...`: all packages pass. The engine and queue suites were repeated 5× without failure.

| Package | Highlights |
|---|---|
| `domain` | transition table, terminal states, priorities, concurrent unique IDs |
| `store/sqlite` | migrations; idempotency (50 concurrent submissions → 1 row); CAS (20 claimers → 1 winner); **fencing** (wrong-token renew/finish and double ack rejected); retry, promote and refund history; **`ClaimNext` across two DB handles: 8 claimers, 300 jobs, each claimed exactly once**; pause, concurrency and aging in SQL; cancel (queued, processing, completed); stale-worker detection and recovery; queue lifecycle; event filters |
| `queue` | strict, aging (a starved low-priority job wins, a fresh one doesn't jump the queue), weighted exact shares (80/40/20/10 of 150), pause/resume wake-up, max concurrency, rate limit timing, dedupe, buffer bound, **32 concurrent poppers × 5,000 jobs, each popped once** |
| `retry` | SRS delays (2s/4s/8s), cap, overflow, jitter bounds, decision rules |
| `engine` (integration, real SQLite + workers) | **400 jobs × (4 workers × 8 slots): each executed exactly once**; retry then success with attempt history and stacks; DLQ vs `FAILED`; permanent error, panic and unknown type; timeout and grace period; cancelling running and queued jobs; strict priority order and pause; **worker crash → OFFLINE → recovered → completed by another worker**; **restart recovers a job leased for 1 h immediately**; graceful drain vs release at the deadline; **standalone pollers on separate DB handles: 200 jobs, each executed once**; resize; delayed job never runs early |
| `api` | endpoints, validation, idempotency, CORS, 200 concurrent HTTP submissions |
| `config` | .env parsing incl. inline comments and quotes, precedence, validation |

**Manual multi-process chaos run** (real binaries, 2026-12-23):
- Setup: the api ran 2 embedded workers. A separate `cmd/worker` process took 3 of 5 `demo.long_running` jobs. Lease TTL was 6 s and the heartbeat 1 s.
- The worker process was killed with `taskkill /F`.
- About 4 s later the api marked it `DEGRADED`. When the leases expired, the reaper re-queued all 3 jobs, each with attempt 1 `ABANDONED`. It then declared the worker `OFFLINE`.
- The embedded workers completed all 3 jobs on attempt 2. All 5 jobs ended `COMPLETED`, and none was lost or executed twice concurrently.

## Next implementation steps (Phase 4)

1. Job actions: retry from `FAILED`/`DEAD_LETTER` (grants a new `attempt_budget`), replay (a new job with `replay_of`), and delete (terminal jobs only).
2. `GET /workers`, `/workers/:id`, `/workers/:id/jobs`, `/workers/:id/metrics`; `PUT /workers/scale`; `POST /workers/:id/crash` (chaos).
3. DLQ endpoints with failure categorisation; bulk retry and replay.
4. `scheduler.Scheduler` + cron parser; schedules CRUD with enable/disable; human-readable cron descriptions.
5. `metrics.MetricsCollector`, analytics endpoints from `job_attempts`, and a Prometheus-format `/metrics`.
6. SSE `/api/v1/stream` tailing the `events` table, plus periodic stats snapshots.
7. `max_depth` admission control → `429`; a demo workload endpoint for the testing panel.
