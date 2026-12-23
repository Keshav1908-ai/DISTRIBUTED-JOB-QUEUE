# Development Status

_Last updated: 2026-12-23_

## Phase plan

| # | Phase | Status |
|---|---|---|
| 1 | Backend foundation & SQLite | ✅ **Complete** |
| 2 | Dispatcher (priority + aging) & concurrent worker pool, claim/lease/ack, heartbeats, standalone worker | ⏭ Next |
| 3 | Retry/backoff, cancellation, timeouts, DLQ, lease reaper, startup recovery, graceful shutdown | Pending |
| 4 | Remaining REST endpoints (retry/cancel/replay/delete, workers, DLQ, schedules, analytics) + SSE | Pending |
| 5 | React dashboard (QueueFlow): all pages, live updates, chaos/testing panel | Pending |
| 6 | Integration & failure tests, load-test script, benchmark report, docs polish | Pending |

## Completed modules (Phase 1)

- **Domain** (`internal/domain`): job/queue/worker/attempt/event models; closed state machine with `CanTransition`/`SourcesOf`; 4 priority levels; ULID-style IDs; typed errors.
- **Persistence** (`internal/store`, `internal/store/sqlite`):
  - repository interfaces (`JobRepository`, `QueueRepository`, `EventRepository`, `Store`) as the PostgreSQL upgrade seam
  - pure-Go SQLite with WAL, a single writer connection (`BEGIN IMMEDIATE`) and a read-only reader pool
  - embedded, versioned migrations; automatic DB creation; seeded `default` queue
  - full schema: queues, jobs (with lease fields), job_attempts, events, workers, schedules
  - atomic job creation with events, idempotency (fingerprint + partial unique index), CAS transitions, filtered/sorted/paginated listing, queue stats, keyset-paginated event log
- **Services**: job submission (validation, defaults, canonical payloads, delayed → `SCHEDULED`, durable-first enqueue hook); queue create/update/pause/resume/safe delete.
- **HTTP API** (Gin): `POST/GET /api/v1/jobs`, `GET /jobs/:id`, `/jobs/:id/events`, `/jobs/:id/attempts`; queue CRUD + pause/resume; `GET /events`; `/health`, `/ready`, `/api/v1/system/status`.
- **Middleware**: request IDs, structured access logs (slog), panic recovery, CORS allow-list, body-size limit, security headers, strict JSON decoding.
- **Ops**: env/.env config with validation, graceful HTTP shutdown, `cmd/seed` demo workload generator.
- **Docs**: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) has the architecture, decisions D1–D13, and sequence diagrams.

## Pending modules

- Phase 2: `queue.QueueBackend` + in-memory dispatcher, `worker.WorkerRegistry`, worker pool, job handler registry + demo handlers (email/report/file/AI/flaky/failing/long-running), claim/renew/ack with fencing, heartbeats, `cmd/worker`.
- Phase 3: retry policies, RETRYING promotion, DLQ, timeouts, cancellation, lease reaper, startup recovery, graceful worker drain.
- Phase 4: job retry/cancel/replay/delete, workers, DLQ, schedules (cron), analytics endpoints, SSE stream, backpressure (`max_depth` → 429), rate limiting.
- Phase 5: frontend. Phase 6: load tests, benchmark report, failure-simulation tests.

## Known issues / limitations

- `go test -race` is unavailable: it needs CGO and a C compiler, which is not installed (no heavy installs on this machine). Concurrency tests assert invariants under real contention instead.
- Jobs submitted in Phase 1 stay `QUEUED`: nothing executes them until the worker pool lands in Phase 2.
- No authentication in the prototype (the API binds to `127.0.0.1` by default).
- Queue `max_concurrency`, `rate_limit_per_sec` and `max_depth` are stored and editable but not yet enforced (Phases 2 and 4).

## Tests executed

`cd backend && go vet ./... && go test ./...`

| Package | Covers | Result |
|---|---|---|
| `internal/domain` | legal/illegal transitions, terminal-state exits, `SourcesOf`, priority parsing/JSON, 2,000 concurrent unique IDs, ID sortability | ✅ pass |
| `internal/store/sqlite` | idempotent migrations, create/get + events, illegal initial status, unknown queue, **50-way concurrent idempotency → 1 row**, **20-way CAS race → 1 winner**, completed job can't re-queue, filters/sort/paging/LIKE-escaping, queue lifecycle & protected delete, event filters/keyset paging; DB path contains `&` and spaces | ✅ pass |
| `internal/api` | submit/get/timeline/attempts, 11 validation cases, 413 oversize, delayed → SCHEDULED (not dispatched), idempotent replay/mismatch/header conflict, list filters/sort/paging/bad params, queue endpoints + event log, health/ready/status, CORS, request-ID sanitising, 404/405, **200 concurrent HTTP submissions** | ✅ pass |
| `internal/config` | .env parsing, env precedence, invalid values | ✅ pass |

**Manual smoke test** (real binary, 2026-12-23):
- `/ready` returned OK.
- The SRS example job was accepted with `201`. Replaying it with the same `Idempotency-Key` returned `200`.
- `cmd/seed -n 1000 -c 16` submitted **1,000 jobs in 844 ms (~1,185 submissions/s, 0 failures)** over HTTP on localhost. That covers submission only, since no execution exists yet.
- The server was killed with `taskkill /F` and restarted. All jobs were still present.

## Next implementation steps (Phase 2)

1. `internal/queue`: `QueueBackend` interface; in-memory dispatcher with per-queue heaps (strict/aging/weighted), pause awareness, max-concurrency, bounded hand-off channel.
2. `JobRepository` additions: `ClaimJob` (CAS + attempt row + lease token), `RenewLease`, `CompleteJob` (fenced), `FailAttempt` (fenced), `ClaimNext` (single-statement claim for standalone workers).
3. `internal/worker`: handler registry and demo handlers; worker pool with configurable worker count × concurrency; heartbeats; `WorkerRegistry` backed by the `workers` table; `cmd/worker` standalone mode.
4. Tests: concurrent pool never double-executes (N workers × M jobs, assert each job executed once and attempts == 1), priority order under strict/aging, a stale-token ack is rejected.
