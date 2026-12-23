# Development Status

_Last updated: 2026-12-23_

## Phase plan

| # | Phase | Status |
|---|---|---|
| 1 | Backend foundation & SQLite | ✅ Complete |
| 2 | Dispatcher (priority + aging) & concurrent worker pool, claim/lease/ack, heartbeats, standalone worker | ✅ Complete |
| 3 | Retry/backoff, cancellation, timeouts, DLQ, lease reaper, startup recovery, graceful shutdown | ✅ Complete |
| 4 | Remaining REST endpoints (retry/replay/delete, workers, DLQ, schedules + cron, analytics, worker scaling, chaos actions) + SSE + `max_depth` backpressure | ✅ Complete |
| 5 | React dashboard (QueueFlow): all pages, live updates, chaos/testing panel | ✅ Complete |
| 6 | Integration & failure tests, load-test script, benchmark report, OpenAPI, docs polish | ✅ Complete |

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

### Phase 4: APIs, scheduling, observability, live stream
- **Job actions**: `POST /jobs/:id/retry` re-queues a `FAILED`/`DEAD_LETTER` job with a fresh attempt budget and keeps its history. `POST /jobs/:id/replay` creates a new job (`replay_of`) and leaves the original untouched. `DELETE /jobs/:id` works on terminal jobs only. `POST /jobs/bulk` runs `retry`/`replay`/`cancel`/`delete` on 1–1000 IDs and reports a result per ID.
- **Dead letter queue**: `/dlq` adds each job's last attempt and a **failure category**. The categories are `timeout`, `worker_lost`, `panic`, `no_handler`, `unrecoverable` (a permanent error skipped the retries) and `retries_exhausted`. Also `/dlq/summary`, detail, retry, replay, delete, and bulk with `"all": true`.
- **Workers**:
  - `GET /workers` merges the DB registry with the live pool state (local, retiring, crashed) and reports utilisation.
  - `/workers/:id` returns the current jobs, `/workers/:id/jobs` the attempt history, and `/workers/:id/metrics` resource samples, throughput and latency.
  - `PUT /workers/scale` and `POST /workers/:id/crash` act on the embedded pool.
  - Heartbeats now carry the process CPU %, memory and goroutine count (`internal/sysstats`, no cgo).
- **Cron scheduler** (`internal/scheduler`):
  - A 5-field parser supporting names, ranges, steps, lists, `@hourly`/`@daily`/…, and Vixie day-of-month/day-of-week OR semantics.
  - Timezone- and DST-safe `Next`; human-readable `Describe` ("At 09:00, Monday through Friday"); tzdata embedded.
  - `CronScheduler.Tick` fires due schedules through the normal submit path. Each firing has the idempotency key `schedule:<id>:<window>` and is recorded by a compare-and-set on `next_run_at`, so two schedulers never double-fire.
  - After downtime, missed windows fire **once**, not as a burst.
  - Endpoints: CRUD, enable/disable, `trigger` (run now), `preview` (description plus the next 5 runs), and detail with recent jobs.
- **Analytics** (`metrics.MetricsCollector`), computed on demand from `job_attempts` with bounded scans:
  - `overview` (with the previous period for trends), `throughput` (created, completed, failed, retried per bucket), `latency` (p50/p95/p99 execution and queue wait, by type and by priority), `workers` (utilisation timeline), `failures` (by category, type and queue; top normalised errors), `queue-depth` and `priorities`.
  - Ranges: `5m` to `7d`, about 60 buckets.
  - A sampler loop writes queue/worker time series every 10 s, kept for 7 days.
- **Prometheus** `GET /metrics`, cached for 5 s: `queueflow_jobs{status}`, `queue_jobs_pending{queue}`, `queue_jobs_processing{queue}`, `jobs_completed_total`, `jobs_failed_total`, `job_attempts_total{outcome}`, `workers_active`, `workers{status}`, worker slots, the `job_execution_duration_seconds` histogram, dispatcher gauges and uptime.
- **SSE** `GET /api/v1/stream` (`internal/stream`):
  - The hub tails the `events` table, so standalone-worker events reach the dashboard too. It sends `event` frames with `id:` set to the event ID, a `stats` snapshot every 2 s, and a ping every 15 s.
  - `Last-Event-ID` backfill covers up to 500 events. A subscriber that can't take a batch within 200 ms is dropped; its client reconnects and backfills.
- **Protection**:
  - Queue `max_depth` and global `QF_MAX_PENDING` are checked inside the insert transaction and return `429` with `Retry-After`.
  - A per-client-IP token-bucket rate limit on `/api/*` (`QF_API_RATE_LIMIT`, `QF_API_RATE_BURST`). `X-Forwarded-For` is not trusted, so the limit can't be dodged by spoofing it.
- **Chaos and demo**:
  - `PUT /chaos/settings` sets extra latency and an injected failure rate for the demo handlers. `POST /chaos/stall-db` holds the SQLite writer for up to 15 s.
  - `GET /demo/presets` and `POST /demo/workload` provide 10 presets (mixed, failing, long, timeouts, priority, load-test, …). The workload endpoint creates the demo queues on demand.
- **Engine**: `AddLoop` runs the cron scheduler and the metrics sampler on the engine's lifecycle. The engine stays decoupled from both.

### Phase 5: the dashboard
- **Stack** (`frontend/`): React 19, TypeScript (strict), Vite, Tailwind CSS v4, shadcn-style components built on Radix primitives and `class-variance-authority`, Recharts, Lucide, Motion, TanStack Query and React Router. No component kit or CSS framework beyond these.
- **One process at runtime.** `npm run build` writes `frontend/dist`, and `go run ./cmd/api` serves it at `/` (`QF_UI_DIR`), so Node is needed only to build. Unknown page paths fall back to `index.html` for client-side routes. Hashed `/assets/*` are cached as immutable. A missing asset is a real `404`, and `/api/*` keeps its JSON `404`. Path traversal is blocked by `http.Dir`. Pages get a strict same-origin Content-Security-Policy. If the dashboard hasn't been built, the server runs API-only and logs how to build it.
- **Live data**: one `EventSource` to `/api/v1/stream` per tab.
  - `stats` frames drive the header (waiting, running, busy slots).
  - `event` frames are batched every 400 ms, deduplicated by ID and merged into the feeds. Changed query keys are invalidated at most every 1.5 s, so a burst of 1,000 events causes a few refetches, not 1,000.
  - Queries keep previous data while refetching, so charts never flash a skeleton.
  - An unreachable server shows a banner. 4xx errors are not retried.
- **Pages**:
  - *Overview*: busy-slot headline with the **slot board** (one cell per worker slot, lit while busy), stat tiles with change vs the previous window, throughput and queue-depth charts, queues table, live activity.
  - *Jobs*: filters kept in the URL (status and priority chips, queue, type, search, sort), bulk retry, replay, cancel and delete, submit dialog. *Job detail*: actions, facts, error with stack, payload and result, attempts, timeline.
  - *Queues*: per-queue status bar, create and edit (concurrency, rate limit, max depth, policy), pause and resume, delete with force.
  - *Workers*: pool size slider (0–16), slot board, table with CPU, memory and heartbeat, crash button. *Worker detail*: throughput, latency, CPU and memory charts, recent attempts.
  - *Dead letters*: why-they-failed and by-type breakdowns, category chips, bulk and all-at-once retry or delete.
  - *Schedules*: list with enable switch and run-now; editor with presets and a live preview of the cron description and next runs. *Schedule detail*: recent jobs.
  - *Analytics*: throughput, run-time and wait percentiles, utilisation, failures by category, type, priority and top errors, each filterable by range, queue and type.
  - *Events*: keyset-paged history with live arrivals and filters.
  - *Testing*: workload presets, crash a busy worker, fault injection (latency and failure rate), DB writer stall, guided scenarios and a warnings feed.
- **Design**: an ops-console look with steel-grey paper, white panels and one indigo accent. Barlow for text, Barlow Semi Condensed for headings and figures, monospace only for IDs. Light, dark and system themes, chosen before first paint.
  - Chart colors follow a fixed, validated categorical order per theme.
  - Status colors are reserved and always paired with an icon and a label.
  - Every chart has a legend and a table view.
  - Motion is used only for arriving events and the bulk-action bar, and respects reduced-motion settings.
- **Performance**: each page is its own lazily loaded chunk; the app shell is 151 KB gzip and charts 122 KB gzip.

### Phase 6: verification, performance and documentation
- **Load tester** (`cmd/loadtest`): plain Go, no k6.
  - It submits over HTTP into its own `loadtest-<time>` queue, which is deleted afterwards.
  - Submissions are paced on a shared schedule (`-rate`) across `-c` clients, so the aggregate rate is exact.
  - It waits for every job to finish, then reads each job's own timestamps to report submit latency, queue wait and end-to-end p50/p95/p99, wait by priority, throughput and retries.
  - `-crash-after` kills the busiest embedded worker mid-run and reports how its jobs were recovered. `-json` saves the result.
  - `429` responses are split into rate-limited and backpressure.
- **Benchmarks** ([docs/BENCHMARKS.md](docs/BENCHMARKS.md)): capacity at 1–8 workers, scaling with real work, steady load, the three priority policies under sustained overload, retries, crash recovery, and component micro-benchmarks. All are real runs on the reference machine with reproduction commands. Headline: about 1 ms of SQLite write time per job is the ceiling for very short jobs; jobs that do real work scale with slots at 92–98% efficiency.
- **OpenAPI 3.1** (`internal/api/openapi.yaml`): every endpoint, parameter, request body, response and error, with the status codes the handlers actually return. It is embedded and served at `/api/openapi.json` and `/api/openapi.yaml`. A contract test fails if the router and the document disagree in either direction, or if a `$ref` doesn't resolve. `goccy/go-yaml` (already in the module graph through Gin) converts it to JSON; no new download.
- **Failure simulations** (`internal/engine/failure_test.go`): repeated crashes under load, a restart during retry backoff, a database stall during a burst, and a hard kill of every worker followed by a restart. Each asserts that every job reaches a final state with exactly one successful attempt, and that every abandoned attempt belongs to a worker that died.
- **Micro-benchmarks**: dispatcher, SQLite submit (serial and parallel), claim and acknowledge, cron next run.
- **Docs**: [docs/DEMO.md](docs/DEMO.md) (a 10-minute walkthrough), README sections for load testing and the API contract, architecture notes. `go.mod` now marks the three direct dependencies (Gin, SQLite, YAML) as direct.

## Possible next steps

The planned scope is complete. Natural extensions, in rough order of value:

1. **Authentication**: API keys or JWT, before exposing the API beyond `127.0.0.1`.
2. **Group commit** for acknowledgements, to raise the short-job ceiling (see [docs/BENCHMARKS.md](docs/BENCHMARKS.md#what-would-raise-the-ceiling)).
3. **PostgreSQL and Redis backends** behind the existing `store.Store` and `queue.QueueBackend` interfaces, for multiple machines.
4. **Browser tests** for the dashboard (Playwright), once installing a browser runtime is acceptable.

## Known issues / limitations

- `go test -race` is unavailable: it needs CGO and a C compiler, which is not installed on this low-resource machine. Concurrency tests instead assert invariants under real contention (single winner, executed-exactly-once counts).
- **One api process per database file.** On startup the api marks all `embedded` workers `OFFLINE`. A second api process on the same file would steal running jobs. Fencing keeps that safe, but it is wasteful. Standalone workers are fine in any number.
- Standalone workers enforce pause, `max_concurrency` and aging in SQL. They do **not** enforce `rate_limit_per_sec`, which lives in the embedded dispatcher's token bucket. The embedded dispatcher's concurrency count also does not include jobs held by standalone processes.
- A handler that never returns keeps its slot forever, since Go cannot kill goroutines. The attempt is still recorded as timed out and the job retried.
- When the reaper re-queues a job that a still-running *embedded* slot was holding, the job is re-dispatched by the next reconcile pass (≤5 s) instead of immediately.
- No authentication (the API binds to `127.0.0.1` by default).
- Analytics scan at most 50,000 rows per query (`metrics.MaxRows`). Results over that are flagged `truncated: true`. Pre-aggregated rollups would be the next step at higher volumes.
- The rate limiter and the SSE hub are in-memory and per process, which suits the single-node design.
- **Short-job ceiling**: jobs of a few milliseconds top out at roughly 450–600/s on the reference machine, because every job needs about 1 ms of serialised SQLite writes. Longer jobs are limited by worker slots instead.
- **A database stall longer than the lease** (`QF_LEASE_TTL`, 15 s; the chaos stall is capped at 15 s) can expire leases and re-run jobs. Fencing keeps that safe, with no double acknowledgement, but the handlers run again.
- The dashboard has no automated browser tests. It was checked by rendering every page headlessly against a live server (below), and its logic (formatting, event merging, API error mapping) has unit tests.
- Failure categories of historical attempts are derived from the attempt outcome and the error text the pool writes. A handler's own wording (for example "timed out") is deliberately not trusted.

## Tests executed

`cd backend && go vet ./... && go test ./...`: all packages pass. The stream suite was repeated 15×, the two engine throughput tests 5× and the four failure simulations 5× without failure.

`cd frontend && npm run typecheck && npm test && npm run build`: typecheck clean, 16 unit tests pass, and the production build succeeds without size warnings.

| Package | Highlights |
|---|---|
| `domain` | transition table, terminal states, priorities, concurrent unique IDs |
| `store/sqlite` | migrations; idempotency (50 concurrent submissions → 1 row); CAS (20 claimers → 1 winner); **fencing** (wrong-token renew/finish and double ack rejected); retry, promote and refund history; **`ClaimNext` across two DB handles: 8 claimers, 300 jobs, each claimed exactly once**; pause, concurrency and aging in SQL; cancel (queued, processing, completed); stale-worker detection and recovery; queue lifecycle; event filters |
| `queue` | strict, aging (a starved low-priority job wins, a fresh one doesn't jump the queue), weighted exact shares (80/40/20/10 of 150), pause/resume wake-up, max concurrency, rate limit timing, dedupe, buffer bound, **32 concurrent poppers × 5,000 jobs, each popped once** |
| `retry` | SRS delays (2s/4s/8s), cap, overflow, jitter bounds, decision rules |
| `engine` (integration, real SQLite + workers) | **400 jobs × (4 workers × 8 slots): each executed exactly once**; retry then success with attempt history and stacks; DLQ vs `FAILED`; permanent error, panic and unknown type; timeout and grace period; cancelling running and queued jobs; strict priority order and pause; **worker crash → OFFLINE → recovered → completed by another worker**; **restart recovers a job leased for 1 h immediately**; graceful drain vs release at the deadline; **standalone pollers on separate DB handles: 200 jobs, each executed once**; resize; delayed job never runs early; **analytics, samples and Prometheus output checked against a real run**; `AddLoop`; **failure simulations**: 4 successive crashes under a 120-job backlog, a restart during a 1.5 s retry backoff (honoured, not forgotten), 200 submissions during an 800 ms write stall (all accepted, each job run once), and a hard kill of every worker mid-burst followed by a restart (in-flight jobs recovered at startup). In every case each job has exactly one successful attempt, and abandoned attempts appear only on dead workers. |
| `scheduler` | cron parsing, edge cases and DST; due schedule fires once; **3 h of missed per-minute windows → exactly 1 job**; **8 concurrent ticks on 2 DB handles → exactly 1 job**; disabled schedules; validation; timezone-correct next runs |
| `metrics` | failure classification (handler text is not mistaken for a timeout), range bucketing, percentiles, error-key normalisation |
| `stream` | tails events and sends stats; `Last-Event-ID` backfill; a slow subscriber is dropped while a fast one keeps its stream; a new subscriber never receives history, however late the hub's cursor is |
| `api` | endpoints, validation, idempotency, CORS, 200 concurrent HTTP submissions; DLQ categories, filters, summary, retry, replay, bulk delete; job bulk ops; schedules CRUD, preview, trigger; **backpressure 429 (global and per-queue)**; **rate limit 429, including spoofed `X-Forwarded-For`**; chaos validation; demo workload; analytics; `/metrics`; **a real SSE connection receiving stats and a live `job.created` event**; dashboard serving (SPA fallback, immutable assets, CSP, missing asset 404, path traversal, API 404s unchanged, API-only when not built) |
| `config` | .env parsing incl. inline comments and quotes, precedence, validation |
| `cmd/loadtest` | nearest-rank percentiles, the result summary (counts, drain time, throughput, per-priority waits), flag validation |
| `api` (contract) | **the OpenAPI document matches the router in both directions**, every `$ref` resolves, the spec is served as JSON and YAML |
| `frontend` (Vitest) | number, duration, axis and time formatting; live event merging (dedupe, order, cap) and which queries an event invalidates; API error mapping including `429` with `Retry-After` |

**Phase 4 live smoke run** (real binary, 3 → 5 embedded workers, 2026-12-23):
- 320 demo jobs were submitted (`mixed` + `failing`). A per-minute schedule fired twice in about 75 s. The SSE stream delivered 97 events and 2 stats frames in 3 s.
- One worker was crashed mid-run. After 12.5 s it was declared `OFFLINE`, and its 4 jobs were recovered and completed.
- During a 1.5 s DB stall, a submission waited and then succeeded (`201`).
- Final state: 291 `COMPLETED` and 32 `DEAD_LETTER` (21 retries exhausted, 7 unrecoverable, 3 timeouts, 1 panic). Prometheus totals matched the analytics.
- This run found two bugs, both fixed:
  - Handler text containing "timed out" was misclassified as a timeout.
  - A race in the SSE hub's initial cursor could skip events written right after a client subscribed.

**Manual multi-process chaos run** (real binaries, 2026-12-23):
- Setup: the api ran 2 embedded workers. A separate `cmd/worker` process took 3 of 5 `demo.long_running` jobs. Lease TTL was 6 s and the heartbeat 1 s.
- The worker process was killed with `taskkill /F`.
- About 4 s later the api marked it `DEGRADED`. When the leases expired, the reaper re-queued all 3 jobs, each with attempt 1 `ABANDONED`. It then declared the worker `OFFLINE`.
- The embedded workers completed all 3 jobs on attempt 2. All 5 jobs ended `COMPLETED`, and none was lost or executed twice concurrently.

**Phase 5 dashboard run** (real binary serving `frontend/dist`, 2026-12-23):
- About 550 demo jobs were sent (`mixed` and `long`) while every page was rendered in headless Edge at 1440 px (light and dark) and 390 px. No page logged a console error, and live counts, the slot board and charts updated from the stream.
- The review found and fixed:
  - At 390 px, Overview, Workers and Events scrolled sideways. Causes: panels in grid tracks wouldn't shrink, screen-reader-only text escaped table scroll areas, and long job IDs in event messages didn't wrap.
  - Wait-time axis labels ("33 m 20 s") wrapped; axes now use one unit ("33 m").
  - The throughput subtitle read "per 1 m 00 s" instead of "per minute", and a preset was titled "Ai".
- Two flaky tests were fixed along the way:
  - **SSE**: a subscriber that connected before the hub's first cursor read could receive old events. Each subscriber now starts at the event head when it connects (or after its `Last-Event-ID`). Events written while it registers are replayed, not lost.
  - **Engine**: the two "nothing fails, so each job runs once" tests used a 600 ms lease. With 400 concurrent submissions on one SQLite writer, an acknowledgement could wait longer than that. The lease then expired, the reaper re-queued the job, the late acknowledgement was rejected by the fencing token, and the job ran a second time. That is correct at-least-once recovery, but not what those tests measure, so they now use a 10 s lease. The crash and recovery tests keep the short timings.
