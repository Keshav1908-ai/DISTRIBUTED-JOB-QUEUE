# QueueFlow demo script

A 10-minute walkthrough that shows each guarantee happening live. Everything
runs on one machine with no services to install.

## Setup (once)

```bash
cd frontend && npm install && npm run build      # the dashboard
cd ../backend && go run ./cmd/api                 # http://127.0.0.1:8080
```

Open the dashboard. The header shows **Live** once the event stream is connected.

## 1. Work flowing through (1 min)

*Testing* → **Mixed** → **Send 100 jobs**.

- *Overview*: the worker slots light up and the waiting count drains.
- *Events*: each job is created, queued, started and completed, as it happens.
- Open any job from *Jobs*: you'll see its attempts, timeline, payload and result.

## 2. Priorities (1 min)

*Testing* → **Priority** → **Send 500 jobs**, then open *Analytics* (15 min range).

- *Wait before start* by priority: critical jobs start almost at once while
  low ones queue. The default `aging` policy promotes a waiting job one level
  every 15 s, so low priority still makes progress.

## 3. Retries and the dead letter queue (2 min)

*Testing* → **Failing** → **Send 20 jobs**. Then **Flaky** → **Send 50 jobs**.

- *Jobs* → filter **Retrying**: attempts waiting out their backoff (2 s, 4 s, 8 s).
- *Dead letters*: jobs that ran out of attempts, grouped by why they failed.
  Select a few → **Retry**: they run again with a fresh attempt budget, and
  the earlier attempts stay in their history.

## 4. A worker dies mid-job (2 min)

*Testing* → **Long** → **Send 20 jobs** (15–30 s each), then **Crash a busy worker**.

- *Workers*: the crashed worker turns *Degraded* after about 6 s of missed
  heartbeats, then *Offline*.
- When its leases expire (15 s), its jobs go back to the queue. *Events*
  shows `job.recovered`, and each job's timeline shows the abandoned attempt
  followed by a successful one on another worker.
- Nothing is lost. If the crashed worker had finished a job just before
  dying, its late result would be rejected (`stale acknowledgement`), so a job
  never completes twice.

## 5. The database stalls (1 min)

*Testing* → *Stall the database* → **8 seconds** → **Stall writes**, then
immediately send a **Mixed** workload.

- Submissions and acknowledgements wait instead of failing. When the stall
  ends, everything catches up and the throughput chart shows the gap.

## 6. Scaling (1 min)

*Workers* → drag the pool to **8** → **Apply** while a backlog is waiting.

- New slots appear and start taking jobs immediately. Shrinking lets running
  jobs finish before a worker retires.

## 7. A separate worker process (1 min, optional)

```bash
cd backend && go run ./cmd/worker -workers 2 -concurrency 4
```

- *Workers* lists it as *standalone*, sharing only the database file. Kill it
  (Ctrl+C for a graceful stop, or `taskkill /F` / `kill -9` for a crash) while
  it runs **Long** jobs, and watch them recover as in step 4.

## 8. Schedules (30 s)

*Schedules* → **New schedule** → preset *Every minute* → job type `email.send` →
**Create schedule**. The preview spells out the expression in words and lists the next
5 runs. **Run now** fires one immediately.

## 9. Numbers (30 s)

```bash
cd backend && go run ./cmd/loadtest -n 2000 -rate 300
```

This reports submit latency, queue wait, end-to-end percentiles and throughput.
See [BENCHMARKS.md](BENCHMARKS.md) for full results. Machine-readable views:
- Prometheus: http://127.0.0.1:8080/metrics
- API contract: http://127.0.0.1:8080/api/openapi.json (or `.yaml`)

## Reset

Stop the server and delete `backend/data/queueflow.db*` to start from empty.
