# QueueFlow benchmarks

Measured on 2026-12-23 against the real server binary over HTTP, using the
load-test tool in this repository. Every number here came from a run whose
full output is reproducible with the commands at the end.

**Machine:** Intel Core i5-12500H (12 cores, 16 threads), 16 GB RAM, NVMe SSD
(WD SN570), Windows 11, Go 1.27.5. One process: API, scheduler and embedded
workers together, SQLite in WAL mode. Server defaults except
`QF_API_RATE_LIMIT=0` (so the client measures the queue, not the per-IP
limiter), and `QF_AGING_INTERVAL=5s` for the priority runs.

**How to read the numbers.**
- *Submit latency* is the HTTP round trip of `POST /api/v1/jobs`. A job is
  durable in SQLite before the response is sent.
- *Queue wait* is from creation to the start of the first attempt.
- *End to end* is from creation to completion.
- *Throughput* is finished jobs divided by the time from the first submission
  to the last completion.
- Percentiles are nearest-rank over every job in the run, not samples.

## Summary

- **The limit for short jobs is the database, not the workers.** Each job
  costs about 1 ms of serialised SQLite write time (0.28 ms to accept it,
  0.72 ms to claim and acknowledge it). With jobs that take 5 ms, completion
  tops out at 440–610 jobs/s whatever the worker count. Doubling the workers
  barely helps.
- **For real work, throughput scales with slots.** With 100 ms jobs,
  throughput was 92–98% of the theoretical maximum at 8, 16 and 32 slots.
- **Below capacity, the queue adds almost nothing.** At a steady 300 jobs/s,
  a 20 ms job completed in 31 ms at p99, so less than 11 ms of overhead.
- **Priorities behave as designed under sustained overload.** *Strict*
  starves low priority until arrivals stop. *Aging* caps the wait at about
  3 aging intervals. *Weighted* keeps high priority fast and still serves
  every level.
- **A crashed worker's jobs come back within one lease.** All jobs held by
  a killed worker were re-run elsewhere. The last one completed 14.6 s after
  the crash, with a 15 s lease.
- **No run lost a job,** and every run ended with zero jobs left unfinished.

## 1. Capacity: very short jobs (5 ms of work)

5,000 jobs from 32 concurrent clients, as fast as possible.

| Workers × slots | Accepted (submit rate) | Submit p99 | Throughput | End to end p50 | End to end p99 |
|---|---|---|---|---|---|
| 1 × 4 = 4 | 1,697/s | 80 ms | 436 jobs/s | 4.67 s | 9.27 s |
| 2 × 4 = 8 | 1,326/s | 109 ms | 544 jobs/s | 4.31 s | 7.59 s |
| 4 × 4 = 16 | 1,133/s | 143 ms | 553 jobs/s | 3.91 s | 7.48 s |
| 8 × 4 = 32 | 973/s | 156 ms | 610 jobs/s | 1.22 s | 6.73 s |

Accepting and processing compete for the same writer: the faster the workers
drain the queue, the slower submissions get. Per job, the writes are an insert
with its event, a claim that opens an attempt, and an acknowledgement that
closes it and updates the worker's counters (see §6). More workers cannot
make one writer faster.

The end-to-end figures are backlog, not slowness: 5,000 jobs arrived in 3–5 s
and were served in priority order (critical p95 wait 0.15–2.4 s, low 6.7–9.3 s).

## 2. Scaling: jobs that do real work (100 ms)

1,000 jobs from 16 clients, as fast as possible.

| Workers × slots | Throughput | Ideal (slots ÷ 0.1 s) | Efficiency | End to end p99 |
|---|---|---|---|---|
| 2 × 4 = 8 | 78 jobs/s | 80 | 97.5% | 12.31 s |
| 4 × 4 = 16 | 153 jobs/s | 160 | 95.6% | 5.95 s |
| 8 × 4 = 32 | 296 jobs/s | 320 | 92.5% | 2.75 s |

Here the database is far from busy (about 0.3 s of writes per second at 296
jobs/s), so adding workers adds throughput almost linearly. The small loss
at 32 slots is claim and acknowledgement latency, which becomes a larger
share of each slot's cycle.

## 3. Steady load below capacity

6,000 jobs at a constant 300/s for 20 s; 4 × 4 = 16 slots; 20 ms of work.

| | p50 | p95 | p99 | max |
|---|---|---|---|---|
| Submit latency | 0.6 ms | 4.5 ms | 7.5 ms | 13 ms |
| Queue wait | 1 ms | 6 ms | 9 ms | 14 ms |
| End to end (incl. 20 ms work) | 21 ms | 28 ms | 31 ms | 35 ms |

Throughput matched the arrival rate exactly (300 jobs/s), with no backlog.

## 4. Priority policies under sustained overload

1 worker × 4 slots (capacity about 180 jobs/s with 20 ms jobs), fed 250
jobs/s for 30 s: 7,500 jobs, equal shares of each priority. The aging
interval was 5 s (the default is 15 s; a shorter one makes the effect visible
in a 40 s run).

| Policy | Critical p95 wait | High | Normal | Low | Overall p99 |
|---|---|---|---|---|---|
| strict | 16 ms | 30 ms | 3.85 s | **30.4 s** | 30.6 s |
| aging | 892 ms | 6.77 s | 11.78 s | **16.8 s** | 16.8 s |
| weighted (8:4:2:1) | 20 ms | 41 ms | 11.57 s | **21.3 s** | 21.3 s |

- **Strict** served critical and high almost instantly. Low priority waited
  until submissions stopped at the 30 s mark: that is starvation, and it
  grows for as long as the overload lasts.
- **Aging** raises a waiting job one level per interval. No job waited much
  past 3 intervals plus the queue ahead of it, so the worst case is bounded.
  Critical jobs pay for that with a slower p95 (0.9 s instead of 16 ms).
- **Weighted** guarantees each level a share of dispatches (8:4:2:1). High
  priority stays fast, and low priority still progresses during the overload.

All three completed all 7,500 jobs at the same throughput: the policy decides
order, not capacity.

## 5. Failures

**Retries.** 1,000 jobs, each attempt failing with 30% probability, up to 4
attempts with a fixed 50 ms backoff, on 16 slots.

| Jobs retried | Dead-lettered | Expected dead letters (0.3⁴ × 1,000) | End to end p99 |
|---|---|---|---|
| 300 | 9 | 8.1 | 2.29 s |

**Worker crash mid-run.** 300 jobs of 1.5 s each at 100 jobs/s on 16 slots.
Two seconds in, the busiest worker was crashed through the API. It stopped
heartbeating and abandoned its jobs without acknowledging them.

| Jobs held by the crashed worker | Recovered and completed | Last recovered job completed after the crash | Lost |
|---|---|---|---|
| 4 | 4 | 14.6 s | 0 |

Recovery time is governed by the lease (`QF_LEASE_TTL`, default 15 s): a job
can't be re-run until its lease has expired, because the worker might only be
slow, not dead. A shorter lease recovers faster but renews more often, and
risks re-running jobs during a long database stall (see
[ARCHITECTURE.md §D4](ARCHITECTURE.md#d4-leases-with-fencing-tokens-)).

The automated failure tests (`go test ./internal/engine -run 'Crash|Restart|Stall|HardKill'`)
check the same promises at test speed:
- **Repeated crashes:** 4 workers are crashed in turn under a 120-job backlog.
- **Restart during retry backoff:** the backoff is honoured and not forgotten.
- **Database stall during a burst:** 200 concurrent submissions all succeed.
- **Hard kill then restart:** every worker dies at once mid-burst; the new
  process recovers the in-flight jobs at startup and finishes the 160-job
  backlog in about 1.7 s.

In each case every job ends with exactly one successful attempt, and every
abandoned attempt belongs to a worker that really died.

## 6. Component micro-benchmarks

`go test -run '^$' -bench . ./internal/queue ./internal/store/sqlite ./internal/scheduler`

| Operation | Time per op | Implied ceiling | Allocations |
|---|---|---|---|
| Dispatcher push + pop + done, 1,000 waiting (strict, aging, weighted) | 0.45 µs | ≈ 2.2 M/s | 4 |
| SQLite: accept a job (insert + `job.created` event) | 0.28 ms | ≈ 3,600/s | 216 |
| SQLite: same, from 64 goroutines in parallel | 0.28 ms | same: one writer | 219 |
| SQLite: claim (compare-and-set + attempt row) and acknowledge (fenced) | 0.72 ms | ≈ 1,400/s | 455 |
| Cron next run, DST-crossing timezone | 6.2 µs | | 0 |

The in-memory dispatcher is about 2,000 times faster than the durable write
path, so it never limits throughput. Parallel inserts cost exactly what serial
ones do, which shows the single writer at work.

## What would raise the ceiling

In order of effort:
1. **Group commit:** acknowledge several jobs in one transaction (a worker
   batching completions for a few milliseconds). This cuts per-job write cost
   on the busiest path.
2. **Fewer writes per job:** fold the claim's attempt row and the
   acknowledgement's event into fewer statements.
3. **PostgreSQL backend:** concurrent writers. The store is already behind
   `store.Store` (see [ARCHITECTURE.md](ARCHITECTURE.md#upgrade-interfaces)).

None of these is needed for the target workloads. Jobs that do real work
(§2) are limited by worker slots long before the database.

## Reproducing

```bash
cd backend
QF_API_RATE_LIMIT=0 go run ./cmd/api            # terminal 1 (add QF_AGING_INTERVAL=5s for §4)

# terminal 2
go run ./cmd/loadtest -n 5000 -rate 0 -c 32 -work-ms 5 -workers 4                 # §1
go run ./cmd/loadtest -n 1000 -rate 0 -c 16 -work-ms 100 -workers 8               # §2
go run ./cmd/loadtest -n 6000 -rate 300 -c 16 -work-ms 20 -workers 4              # §3
go run ./cmd/loadtest -n 7500 -rate 250 -c 16 -work-ms 20 -workers 1 -policy strict   # §4
go run ./cmd/loadtest -n 1000 -rate 0 -c 16 -work-ms 10 -workers 4 -fail-rate 0.3     # §5 retries
go run ./cmd/loadtest -n 300 -rate 100 -c 8 -work-ms 1500 -workers 4 -crash-after 2s  # §5 crash
```

Add `-json result.json` to save a run. Each run uses its own queue and deletes
it afterwards, so runs can share a server. Expect different absolute numbers
on other machines, particularly other disks: SQLite's write latency sets the
ceiling in §1.
