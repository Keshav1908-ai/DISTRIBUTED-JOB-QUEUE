# QueueFlow Architecture

QueueFlow is a job processing engine that runs entirely on one machine with no
external services: **Go + Gin + SQLite (pure-Go driver) + in-process
coordination**. It is built around the same contracts a distributed deployment
needs (durable source of truth, compare-and-set ownership, leases with fencing
tokens, heartbeats, at-least-once delivery), so Redis and PostgreSQL can be
added later behind existing interfaces instead of by rewrite.

> Status legend: ✅ implemented. Every part of this design is implemented.
> (see [DEVELOPMENT_STATUS.md](../DEVELOPMENT_STATUS.md)).

---

## 1. Component diagram

```mermaid
flowchart LR
    subgraph Clients
        UI[React dashboard ✅<br/>served by the api from frontend/dist]
        CLI[API clients · seed · loadtest]
    end

    subgraph API["queueflow api process (go run ./cmd/api)"]
        GIN[Gin REST API ✅<br/>validation · idempotency · CORS]
        SSE[SSE hub ✅<br/>tails events table]
        JS[Job service ✅]
        QS[Queue service ✅]
        DISP[Dispatcher ✅<br/>per-queue priority heaps · aging]
        SCHED[Scheduler ✅<br/>delayed · retry backoff · cron]
        POOL[Embedded worker pool ✅<br/>N workers × concurrency]
        MON[Monitor ✅<br/>heartbeats · lease reaper]
        MET[Metrics collector ✅<br/>SQL analytics · sampler · /metrics]
    end

    EXT[Standalone worker process ✅<br/>go run ./cmd/worker]
    DB[(SQLite file · WAL ✅<br/>source of truth)]

    UI -- REST --> GIN
    UI -- EventSource --> SSE
    CLI -- REST --> GIN
    GIN --> JS & QS
    JS -- "1 commit" --> DB
    JS -- "2 notify" --> DISP
    SCHED -- "promote due jobs" --> DB
    SCHED --> DISP
    DISP -- "job IDs (bounded chan)" --> POOL
    POOL -- "claim CAS · renew · ack (fenced)" --> DB
    EXT -- "claim CAS · renew · ack (fenced)" --> DB
    MON -- "expire leases · mark workers" --> DB
    POOL & MON & JS -- events --> DB
    DB -- "tail events by id" --> SSE
    MET -- "aggregate attempts · samples" --> DB
    MET --> GIN
```

**Process layout.** One `api` process contains everything by default
(`QF_EMBEDDED_WORKERS=true`). Optional standalone `worker` processes open the same
SQLite file and coordinate through it; SQLite's WAL file locking makes the
claim/ack statements safe across processes. That gives a real "kill a worker
process" demonstration with no Redis.

## 2. Package layout

```
backend/
  cmd/api        server entry point ✅
  cmd/seed       demo workload generator (uses the public API) ✅
  cmd/worker     standalone worker process ✅
  internal/
    domain       entities, state machine, priorities, IDs, errors ✅
    store        repository interfaces (the upgrade seam) ✅
    store/sqlite SQLite implementation + embedded migrations ✅
    jobs         submission, validation, idempotency ✅
    queues       queue config, pause/resume, safe delete ✅
    api          Gin router, middleware, error envelope ✅
    config       env + .env loading ✅
    logging      slog JSON/text logger ✅
    queue        QueueBackend interface + in-memory dispatcher ✅
    worker       handler contract, pool, sources, heartbeats, leases ✅
    handlers     demo job handlers (email, report, file, AI, failure modes) ✅
    engine       control plane: recovery, promoter, reaper, monitor, reconcile ✅
    scheduler    Scheduler interface, cron parser, CronScheduler, schedule service ✅
    retry        backoff policies + retry decision ✅
    metrics      MetricsCollector: SQL analytics, sampler, Prometheus text ✅
    stream       SSE hub tailing the events table ✅
    sysstats     process CPU/memory sampling (no cgo) ✅
```

### Upgrade interfaces

| Interface | Prototype implementation | Future implementation |
|---|---|---|
| `store.JobRepository`, `QueueRepository`, `EventRepository` ✅ | SQLite | PostgreSQL (same SQL shape; `SELECT … FOR UPDATE SKIP LOCKED` for claims) |
| `queue.QueueBackend` ✅ | in-memory heaps, rebuilt from SQLite | Redis sorted sets + Lua claim scripts |
| `store.WorkerRegistry` ✅, `store.LeaseRepository` ✅ | SQLite `workers` table; fenced lease SQL | Redis keys with TTL |
| `scheduler.Scheduler` ✅ (delayed/retry promotion in `engine`) | in-process ticker over SQLite; CAS on `next_run_at` | leader-elected scheduler |
| `metrics.MetricsCollector` ✅ | SQL aggregates over `job_attempts` + sampled `metric_samples` | Prometheus / OpenTelemetry, pre-aggregated rollups |

## 3. Data model

All timestamps are `INTEGER` unix milliseconds UTC. The schema is in
[`backend/internal/store/sqlite/migrations`](../backend/internal/store/sqlite/migrations).

| Table | Purpose | Key indexes |
|---|---|---|
| `queues` | name, status (ACTIVE/PAUSED), priority policy, max concurrency, rate limit, max depth | `UNIQUE(name)` |
| `jobs` | the durable job record including lease fields (`worker_id`, `lease_token`, `lease_expires_at`) | dispatch `(status, priority, run_at, created_at)`; lease `(status, lease_expires_at)`; partial `UNIQUE(idempotency_key)` |
| `job_attempts` | one row per execution attempt (worker, timings, outcome, error, stack) | `UNIQUE(job_id, attempt_number)` |
| `events` | append-only log that serves both the per-job timeline and the system event log | `(job_id, id)`, `(created_at)`, `(worker_id, id)` |
| `workers` | registration, status, counters, last heartbeat | `(status, last_heartbeat)` |
| `schedules` | cron definitions with next/last run, fire count, last error | `(enabled, next_run_at)` |
| `metric_samples` | queue depth / processing / worker-slot time series (`queue_id = '*'` is global) | `PK(queue_id, ts)` |
| `worker_samples` | per-worker status, active jobs, CPU, memory over time | `PK(worker_id, ts)` |

The SRS lists `job_events`; it is generalised to `events` so the Event Logs page
and the job timeline read the same records.

## 4. Job state machine ✅

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> QUEUED
    CREATED --> SCHEDULED: run_at in the future
    SCHEDULED --> QUEUED: due (scheduler)
    QUEUED --> PROCESSING: claim (CAS + lease)
    PROCESSING --> COMPLETED: ack with valid lease token
    PROCESSING --> RETRYING: failure, attempts remain
    RETRYING --> QUEUED: backoff elapsed
    PROCESSING --> QUEUED: lease expired, attempts remain
    PROCESSING --> DEAD_LETTER: attempts exhausted / unrecoverable
    PROCESSING --> FAILED: attempts exhausted, dead_letter=false
    RETRYING --> DEAD_LETTER
    DEAD_LETTER --> QUEUED: operator retry
    FAILED --> QUEUED: operator retry
    CREATED --> CANCELLED
    SCHEDULED --> CANCELLED
    QUEUED --> CANCELLED
    RETRYING --> CANCELLED
    PROCESSING --> CANCELLED: handler honours cancel signal
    COMPLETED --> [*]
    CANCELLED --> [*]
```

The table lives in one place (`domain/status.go`). Repositories never accept a
target status directly: they derive the legal source states with
`domain.SourcesOf(to)` and issue

```sql
UPDATE jobs SET status = :to, ... WHERE id = :id AND status IN (:legal_sources)
```

Zero affected rows means the caller lost a race or asked for an illegal edge,
and the result is a `ConflictError` that carries the current status. A
`COMPLETED` job therefore cannot return to `QUEUED`. Tests cover this
(`TestTransitionCompareAndSet`, `TestTerminalStatesHaveNoAutomaticExits`).
*Replay* always creates a **new** job (`replay_of` → original) so history is
never rewritten.

## 5. Critical concurrency & reliability decisions

### D1. SQLite is the source of truth; memory is a rebuildable index ✅
Submission commits the job **and** its `job.created`/`job.queued` events in one
transaction, and only then notifies the dispatcher (`jobs.Enqueuer`). If the
process dies between commit and notify, nothing is lost. Startup recovery and a
periodic reconcile sweep reload `QUEUED` jobs from SQLite. The in-memory heap is
never the only copy of a job.

### D2. Single-writer SQLite connection ✅
SQLite permits one writer at a time. The store opens **two pools**:
- **writer**: exactly 1 connection, `_txlock=immediate` (`BEGIN IMMEDIATE`).
  Writes queue in Go rather than spinning on `SQLITE_BUSY`, and
  read-then-write transactions such as idempotency checks cannot deadlock on
  lock upgrade.
- **reader**: N `query_only` connections. In WAL mode readers never block the
  writer.

`synchronous=NORMAL` in WAL mode is crash-safe for the database file. A power
loss can lose the last few transactions but cannot corrupt the database. A
`kill -9` of the process loses nothing that was committed.

### D3. Claiming is a compare-and-set, not GET-then-SET ✅
Two independent layers prevent double execution:
1. **Dispatcher** (in-process): a mutex-guarded heap hands each job ID to one
   worker goroutine over a bounded channel.
2. **Database CAS** (authoritative, also across processes):
   ```sql
   UPDATE jobs SET status='PROCESSING', worker_id=?, lease_token=?, lease_expires_at=?,
          attempts = attempts + 1, started_at = COALESCE(started_at, ?)
   WHERE id = ? AND status = 'QUEUED'
   RETURNING ...
   ```
   The `job_attempts` row is inserted in the same transaction. Standalone
   workers that have no dispatcher pick the next job inside a single statement
   (`WHERE id = (SELECT … ORDER BY priority, run_at LIMIT 1) AND status='QUEUED'`),
   which is atomic under SQLite's write lock.

If the dispatcher ever delivered a job twice, the second claim affects 0 rows
and is dropped. `TestTransitionCompareAndSet` already shows 20 racing goroutines
producing exactly one winner.

### D4. Leases with fencing tokens ✅
Every claim mints a random `lease_token`. While the handler runs, the worker
renews the lease every `lease/3`. **Every** later write by that worker (renew,
ack, fail, cancel-ack) includes `AND lease_token = ?`. If a worker stalls, its
lease expires and the job is recovered and re-claimed with a new token. When the
stale worker wakes up, its ack affects 0 rows, is rejected, and is logged as
`job.stale_ack_rejected`. A worker can never complete a job it no longer owns.

### D5. Heartbeats and failure detection ✅
Workers upsert `workers.last_heartbeat` every `QF_HEARTBEAT_INTERVAL` (default
2s). The monitor marks a worker `DEGRADED` after 3 missed intervals and `OFFLINE`
after 6. A lease reaper (1s tick) moves `PROCESSING` jobs with
`lease_expires_at < now` back to `QUEUED`, or to `DEAD_LETTER` if attempts are
exhausted, and marks the attempt `ABANDONED`.

### D6. Startup recovery ✅
On boot: (1) mark workers from previous runs `OFFLINE`; (2) recover
`PROCESSING` jobs whose lease belongs to a worker that is no longer alive.
Embedded workers die with the process, so their jobs are recovered immediately.
Jobs held by standalone workers wait for lease expiry. (3) Load
`QUEUED`/`RETRYING`/`SCHEDULED` jobs into the dispatcher and scheduler
indexes.

### D7. Priority scheduling without starvation ✅
Each queue has a heap ordered by *effective priority*, then `run_at`, then ID.
The policy is set per queue:
- `strict`: the rank is used as-is.
- `aging` (default): `effective = max(0, rank − ⌊wait / aging_interval⌋)`. A
  low-priority job that has waited 3 intervals competes as critical, which
  bounds starvation.
- `weighted`: levels are served round-robin with weights 8:4:2:1.

Across queues the dispatcher round-robins over active (non-paused) queues while
respecting each queue's `max_concurrency` and token-bucket `rate_limit_per_sec`.

### D8. Retries and backoff ✅
`delay(n) = base × 2^(n−1)`, capped at 5 minutes. `fixed` uses `base`;
`exponential_jitter` uses *equal jitter* (`d/2 + rand(0, d/2)`) to avoid
thundering herds while keeping a floor. A failed attempt moves the job
`PROCESSING → RETRYING` with `run_at = now + delay`. The scheduler moves it back
to `QUEUED` when due. Once attempts are exhausted the job moves to `DEAD_LETTER`
(or `FAILED` if `dead_letter=false`). Handlers can return a *permanent* error to
skip straight to the DLQ.

### D9. Timeouts and cooperative cancellation ✅
Each attempt runs under `context.WithTimeout(timeout_seconds)`. Go cannot kill a
goroutine, so on timeout the attempt is recorded as `TIMED_OUT`, the retry
policy is applied, and the lease is released. A handler that ignores its
context keeps its concurrency slot until it returns, which stops runaway
goroutines from piling up. Cancelling a `PROCESSING` job sets
`cancel_requested=1`. The worker sees the flag on its next lease renewal and
cancels the handler context. A handler that returns `context.Canceled` ends the
job as `CANCELLED`.

### D10. Delivery guarantee: at-least-once, never "exactly-once"
A handler can complete its side effect and crash before the ack commits. The
lease then expires and the job runs again. QueueFlow therefore guarantees
**at-least-once** execution. Handlers receive the job ID, attempt number and
idempotency key so they can deduplicate side effects (e.g. pass the job ID as
the payment provider's idempotency key, or use `INSERT … ON CONFLICT DO NOTHING`).

### D11. Submission idempotency ✅
`Idempotency-Key` (header or body). Inside the write transaction: look up the
key. If it is found with the same request fingerprint (SHA-256 of queue, name,
type, canonical payload, priority and retry settings), the existing job is
returned with `200` and `Idempotent-Replayed: true`. If the fingerprint
differs, the response is `422 idempotency_mismatch`. A partial unique index
backs this up. `TestIdempotencyUnderConcurrency` fires 50 concurrent
submissions with one key and asserts 1 row and 1 creator.

### D12. Backpressure ✅
- ✅ per-queue `max_concurrency` and token-bucket `rate_limit_per_sec` at dispatch
- ✅ bounded dispatcher buffer (`QF_DISPATCH_BUFFER`); overflow stays durable in SQLite and is picked up by reconcile
- ✅ global worker concurrency (`QF_WORKERS × QF_WORKER_CONCURRENCY`)
- ✅ per-queue `max_depth` and global `QF_MAX_PENDING`: checked inside the insert transaction (so concurrent submitters cannot overshoot) → `429` + `Retry-After`
- ✅ per-client-IP API rate limit (token bucket; `X-Forwarded-For` not trusted)

### D13. Graceful shutdown ✅
On SIGINT/SIGTERM: stop the HTTP listener ✅ → stop claiming → let in-flight jobs
finish within `QF_SHUTDOWN_TIMEOUT` while leases keep renewing → ack completed
jobs → release unfinished leases (back to `QUEUED`, attempt `ABANDONED`) →
deregister workers (`OFFLINE`) → close the DB.

### Implementation notes (Phases 2–3)
- **Aging is a static key.** `key = ready_at + rank × aging_interval`.
  Comparing two jobs, *now* cancels out of `rank − wait/interval`, so heaps never
  need re-sorting. The dispatcher compares only the heads of the four per-level
  heaps. Standalone workers use the same formula in SQL
  (`ORDER BY run_at + priority × interval`).
- **Wake-ups are broadcast.** The dispatcher closes and replaces a channel on
  every state change, so a burst of pushes wakes every blocked worker slot
  rather than just one.
- **The reaper is fenced too.** It recovers a job with
  `FinishAttempt(..., token = the stale token)`. If the worker acknowledged
  between the reaper's read and its write, the recovery becomes a no-op.
- **Shutdown refunds the attempt** (`max_attempts + 1`) because it is not the
  job's fault. A crash or an expired lease **consumes** the attempt, so a job
  that crashes its worker every time (a poison pill) still ends in the DLQ.
- **Lost lease ⇒ result discarded.** The worker logs `job.stale_ack_rejected`
  in the job's timeline. That is the fencing token at work, visible to users.
- **Simulated crash** (`Pool.Crash`, used by tests and the chaos panel) stops
  heartbeats, acks and releases at once, exactly like a killed process.

### Implementation notes (Phase 4)
- **The events table is the bus.** The SSE hub tails `events` by
  autoincrement ID rather than subscribing to in-process callbacks. Events
  written by standalone worker processes therefore reach the dashboard, and
  `Last-Event-ID` resumption is just `WHERE id > ?`. The hub's cursor never
  skips past events once a client is subscribed. A subscriber that can't
  take a batch within 200 ms is dropped and backfills on reconnect, so one
  slow tab can't stall the rest.
- **Cron firing is exactly-once-recorded.** `CronScheduler.Tick` submits the
  job with the idempotency key `schedule:<id>:<window-ms>`, then advances
  `next_run_at` with a compare-and-set on the value it read. Two schedulers,
  or a crash between the two steps, cannot produce a second job for the
  same window. Missed windows after downtime collapse into a single
  catch-up firing.
- **Analytics are computed, not stored.** Throughput, latency percentiles,
  wait times and failure breakdowns are computed from `job_attempts` with
  bounded scans (≤ 50k rows, flagged `truncated`). Only gauges that can't
  be reconstructed later (queue depth, worker utilisation, CPU and memory)
  are sampled into time-series tables every 10 s and pruned after 7 days.
- **Failure categories come from facts.** They are derived from the attempt
  outcome (`TIMED_OUT`, `ABANDONED`) and the exact messages the pool and
  reaper write. Free text from handlers is never pattern-matched, so a
  handler error that says "timed out" is not counted as a timeout.
- **Chaos knobs are global atomics** read by the demo handlers. A DB stall
  holds the single writer connection, which the dashboard shows as write
  latency followed by recovery.

### Implementation notes (Phase 5: dashboard)
- **One process, one port.** The dashboard is a static build served by the
  Gin `NoRoute` handler, so there's no Node at runtime and no CORS in
  production. Order of precedence: real API routes, then real files in
  `dist`, then `index.html` for extensionless page paths (client-side
  routing). Anything under `/api/`, and any missing file with an extension,
  stays a `404`, so a broken asset link fails loudly instead of returning
  HTML.
- **Live updates without a cache stampede.** The browser holds one
  `EventSource`. Events are buffered for 400 ms, merged into feeds (deduped by
  ID, newest first, capped at 300), and translated into the set of query
  keys they make stale. Those are invalidated at most every 1.5 s. Header
  counts come straight from the `stats` frames, with no polling.
- **A new subscriber starts at the head.** Each SSE subscriber records the
  newest event ID when it connects (or its `Last-Event-ID`) and is never sent
  anything at or below it. If the hub's cursor moved while the subscriber
  was registering, that gap is replayed as backlog. So a client gets no
  history flood and loses no event, whatever the timing.
- **Server state lives in TanStack Query; view state in the URL.** Filters,
  ranges and paging are search parameters, so every view can be bookmarked
  and the back button works. Nothing is copied into a client-side store.

### Implementation notes (Phase 6: verification)
- **The write path is the ceiling, by design.** Measured per job: 0.28 ms to
  accept and 0.72 ms to claim and acknowledge, on one SQLite writer. Jobs
  shorter than a few milliseconds therefore top out at roughly 450–600 per
  second on the reference machine, whatever the worker count. Jobs that do
  real work scale with slots, at 92–98% efficiency. See
  [BENCHMARKS.md](BENCHMARKS.md). The trade is deliberate: durability before
  acknowledgement, and no external services.
- **The API contract is tested, not just written.** `openapi.yaml` is
  embedded in the binary and served at `/api/openapi.{json,yaml}`. A test
  compares it with the router in both directions and resolves every `$ref`,
  so the document can't silently drift from the code.
- **Failure simulations assert the invariants, not the timings.** The tests
  cover repeated crashes, a restart during backoff, a database stall and a
  hard kill with restart. After each one they check that every job reached a
  final state, that each has exactly one successful attempt, and that every
  abandoned attempt ran on a worker that really died. Handler re-runs are
  allowed and reported (at-least-once); a second acknowledged result is not.
- **The load tester measures what a client sees.** It goes over HTTP, into
  an isolated queue. It paces submissions on a shared schedule, so `-rate`
  holds whatever `-c` is, and it takes latencies from each job's own
  timestamps rather than from polling.

## 6. Sequence diagrams

### Job submission ✅
```mermaid
sequenceDiagram
    participant C as Client
    participant A as API (Gin)
    participant S as Job service
    participant DB as SQLite (writer)
    participant D as Dispatcher
    C->>A: POST /api/v1/jobs (Idempotency-Key)
    A->>A: strict JSON decode, size limit
    A->>S: Submit(req)
    S->>S: validate, defaults, canonical payload, request hash
    S->>DB: BEGIN IMMEDIATE
    alt key exists, same hash
        DB-->>S: existing job
        S-->>A: existing (created=false)
        A-->>C: 200 + Idempotent-Replayed
    else key exists, different hash
        S-->>A: ErrIdempotencyMismatch
        A-->>C: 422
    else new
        S->>DB: INSERT job + events (job.created, job.queued|scheduled)
        S->>DB: COMMIT
        S->>D: Enqueue(job) [only after commit, only if QUEUED]
        A-->>C: 201 + Location
    end
```

### Job execution ✅
```mermaid
sequenceDiagram
    participant D as Dispatcher
    participant W as Worker goroutine
    participant DB as SQLite
    participant H as Handler
    D->>W: job ID (bounded channel)
    W->>DB: CAS QUEUED→PROCESSING, new lease_token, insert attempt
    alt 0 rows
        DB-->>W: lost race → drop
    else claimed
        W->>H: Run(ctx with timeout, job)
        loop every lease/3
            W->>DB: renew lease WHERE lease_token = mine
            DB-->>W: cancel_requested?
        end
        H-->>W: nil
        W->>DB: PROCESSING→COMPLETED WHERE lease_token = mine, close attempt
        W->>D: release slot
    end
```

### Job retry ✅
```mermaid
sequenceDiagram
    participant W as Worker
    participant DB as SQLite
    participant SC as Scheduler
    participant D as Dispatcher
    W->>DB: attempt FAILED (error, stack) WHERE lease_token = mine
    alt attempts < max_attempts and error retryable
        W->>DB: PROCESSING→RETRYING, run_at = now + backoff(n)
        SC->>DB: (tick) RETRYING with run_at ≤ now → QUEUED
        SC->>D: Enqueue
    else exhausted or permanent
        W->>DB: PROCESSING→DEAD_LETTER (or FAILED), event job.dead_lettered
    end
```

### Worker crash recovery ✅
```mermaid
sequenceDiagram
    participant W1 as Worker 1 (crashes)
    participant M as Monitor / lease reaper
    participant DB as SQLite
    participant W2 as Worker 2
    W1->>DB: claim job J (token T1, lease 15s)
    Note over W1: process killed / stalls
    M->>DB: heartbeat missing → worker DEGRADED → OFFLINE
    M->>DB: PROCESSING AND lease_expires_at < now → attempt ABANDONED, J→QUEUED
    W2->>DB: claim J (token T2)
    W2->>DB: ack J WHERE lease_token=T2 ✔
    Note over W1: if W1 resumes
    W1->>DB: ack J WHERE lease_token=T1 → 0 rows (fenced), stale_ack_rejected
```

### Job cancellation ✅
```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant DB as SQLite
    participant W as Worker
    C->>A: POST /jobs/:id/cancel
    alt QUEUED / SCHEDULED / RETRYING
        A->>DB: CAS → CANCELLED (+ event)
        A-->>C: 200 CANCELLED
    else PROCESSING
        A->>DB: cancel_requested = 1
        A-->>C: 202 cancellation requested
        W->>DB: lease renew sees cancel_requested
        W->>W: cancel handler ctx
        W->>DB: PROCESSING→CANCELLED WHERE lease_token = mine
    else terminal
        A-->>C: 409 invalid_transition
    end
```

## 7. API conventions ✅
- JSON with `snake_case` fields; times are RFC 3339 UTC.
- Strict decoding: unknown fields, trailing data, wrong types, and bodies over
  `QF_MAX_PAYLOAD_BYTES` + 64 KiB are rejected (`400`/`413`).
- Errors use one envelope:
  `{"error":{"code","message","field?","request_id"}}`. Unknown errors become
  an opaque `500` and are logged in full server-side.
- `X-Request-ID` is propagated or minted, and becomes the log correlation ID.
- CORS allows only listed origins. Security headers are set and API responses
  are `no-store`.

## 8. Deliberate scope limits (prototype)
- **Auth**: the revised prototype spec omits JWT/API keys. The API binds to
  `127.0.0.1` by default. Authentication (API keys or JWT) is the first thing to add before exposing it beyond localhost.
- **Race detector**: `go test -race` needs CGO/gcc, which is not installed on
  the dev machine. Concurrency tests instead assert invariants (single winner,
  single row) under real contention.
- **Multi-node**: standalone workers can run as separate processes on the
  **same machine** (shared SQLite file). Separate machines need the
  PostgreSQL/Redis backends.
