import { useQuery } from "@tanstack/react-query";
import { ArrowLeft, CircleSlash, Repeat, RotateCcw, Trash2 } from "lucide-react";
import { useState } from "react";
import { Link, useNavigate, useParams } from "react-router";
import {
  CopyButton,
  ErrorState,
  Facts,
  JobLink,
  JsonBlock,
  Loading,
  PriorityMark,
  Section,
  StatusBadge,
  Table,
  WorkerLink,
  td,
  th,
} from "@/components/common";
import { EventRow } from "@/components/EventRow";
import { Button } from "@/components/ui/button";
import { ConfirmDialog } from "@/components/ui/dialog";
import { api, ApiError } from "@/lib/api";
import { dateTime, duration, relative } from "@/lib/format";
import { useAction } from "@/lib/hooks";
import { TERMINAL, type Attempt, type AttemptStatus } from "@/lib/types";
import { cn } from "@/lib/utils";

const ATTEMPT_LABEL: Record<AttemptStatus, { label: string; tone: string }> = {
  RUNNING: { label: "Running", tone: "text-accent" },
  SUCCEEDED: { label: "Succeeded", tone: "text-good-ink" },
  FAILED: { label: "Failed", tone: "text-critical-ink" },
  TIMED_OUT: { label: "Timed out", tone: "text-critical-ink" },
  CANCELLED: { label: "Cancelled", tone: "text-ink-3" },
  ABANDONED: { label: "Abandoned (worker lost)", tone: "text-warning-ink" },
};

export function JobDetailPage() {
  const { id = "" } = useParams();
  const navigate = useNavigate();
  const [confirmDelete, setConfirmDelete] = useState(false);
  const [confirmCancel, setConfirmCancel] = useState(false);

  const job = useQuery({
    queryKey: ["job", id],
    queryFn: () => api.job(id),
    // Poll while the job is moving; the live stream also invalidates it.
    refetchInterval: (q) => (q.state.data && TERMINAL.includes(q.state.data.status) ? false : 1500),
  });
  const active = job.data ? !TERMINAL.includes(job.data.status) : false;
  const attempts = useQuery({ queryKey: ["job", id, "attempts"], queryFn: () => api.jobAttempts(id), refetchInterval: active ? 1500 : false });
  const events = useQuery({ queryKey: ["job", id, "events"], queryFn: () => api.jobEvents(id), refetchInterval: active ? 1500 : false });

  const inv = ["job", "jobs", "dlq"];
  const retry = useAction(() => api.retryJob(id), { success: "Job retried", invalidate: inv });
  const replay = useAction(() => api.replayJob(id), {
    success: "Job replayed as a new job",
    invalidate: inv,
    onSuccess: (j) => navigate(`/jobs/${j.id}`),
  });
  const cancel = useAction(() => api.cancelJob(id), {
    success: (j) => (j.status === "CANCELLED" ? "Job cancelled" : "Cancellation requested; the job stops at its next checkpoint"),
    invalidate: inv,
    onSuccess: () => setConfirmCancel(false),
  });
  const del = useAction(() => api.deleteJob(id), {
    success: "Job deleted",
    invalidate: inv,
    onSuccess: () => navigate("/jobs"),
  });

  if (job.error) {
    const notFound = job.error instanceof ApiError && job.error.status === 404;
    return (
      <>
        <BackLink />
        {notFound ? (
          <p className="text-ink-2">
            No job with ID <span className="id">{id}</span>. It may have been deleted.
          </p>
        ) : (
          <ErrorState error={job.error} onRetry={() => job.refetch()} />
        )}
      </>
    );
  }
  if (!job.data) return <Loading />;
  const j = job.data;
  const canRetry = j.status === "FAILED" || j.status === "DEAD_LETTER";
  const canCancel = !TERMINAL.includes(j.status) && !j.cancel_requested;
  const failedAttempt = [...(attempts.data?.attempts ?? [])].reverse().find((a) => a.error_message);

  return (
    <>
      <BackLink />
      <header className="mb-5 flex flex-wrap items-start justify-between gap-4">
        <div className="min-w-0">
          <h1 className="truncate text-2xl">{j.name}</h1>
          <div className="mt-1.5 flex flex-wrap items-center gap-x-4 gap-y-1">
            <StatusBadge status={j.status} cancelRequested={j.cancel_requested} />
            <PriorityMark priority={j.priority} />
            <span className="id text-ink-2">{j.id}</span>
            <CopyButton text={j.id} label="Copy ID" />
          </div>
        </div>
        <div className="flex flex-wrap gap-2">
          {canRetry ? (
            <Button onClick={() => retry.mutate(undefined)} disabled={retry.isPending}>
              <RotateCcw />
              Retry
            </Button>
          ) : null}
          {TERMINAL.includes(j.status) ? (
            <Button onClick={() => replay.mutate(undefined)} disabled={replay.isPending}>
              <Repeat />
              Replay as new job
            </Button>
          ) : null}
          {canCancel ? (
            <Button variant="danger" onClick={() => setConfirmCancel(true)}>
              <CircleSlash />
              Cancel
            </Button>
          ) : null}
          {TERMINAL.includes(j.status) ? (
            <Button variant="danger" onClick={() => setConfirmDelete(true)}>
              <Trash2 />
              Delete
            </Button>
          ) : null}
        </div>
      </header>

      <div className="grid gap-5 xl:grid-cols-[minmax(0,3fr)_minmax(0,2fr)]">
        <div className="flex min-w-0 flex-col gap-5">
          <Section title="Details">
            <Facts
              items={[
                { label: "Type", value: j.type },
                { label: "Queue", value: j.queue },
                { label: "Attempts", value: `${j.attempts} of ${j.max_attempts}` },
                { label: "Worker", value: j.worker_id ? <WorkerLink id={j.worker_id} /> : "–" },
                { label: "Created", value: <span title={dateTime(j.created_at)}>{relative(j.created_at)}</span> },
                {
                  label: j.status === "SCHEDULED" || j.status === "RETRYING" ? "Runs" : "Eligible from",
                  value: <span title={dateTime(j.run_at)}>{relative(j.run_at)}</span>,
                },
                { label: "Started", value: <span title={dateTime(j.started_at)}>{relative(j.started_at)}</span> },
                { label: "Finished", value: <span title={dateTime(j.completed_at)}>{relative(j.completed_at)}</span> },
                { label: "Run time", value: duration(j.duration_ms) },
                { label: "Timeout", value: `${j.timeout_seconds} s` },
                {
                  label: "Retry backoff",
                  value: `${j.retry_strategy.replace("_", " ")}, ${duration(j.retry_base_delay_ms)} base`,
                },
                { label: "When retries run out", value: j.dead_letter ? "Dead letter queue" : "Mark failed" },
                ...(j.idempotency_key ? [{ label: "Idempotency key", value: <span className="id">{j.idempotency_key}</span> }] : []),
                ...(j.replay_of ? [{ label: "Replay of", value: <JobLink id={j.replay_of} /> }] : []),
                ...(j.schedule_id
                  ? [{ label: "Schedule", value: <Link className="id text-accent hover:underline" to={`/schedules/${j.schedule_id}`}>{j.schedule_id}</Link> }]
                  : []),
                ...(j.lease_expires_at && j.status === "PROCESSING"
                  ? [{ label: "Lease expires", value: relative(j.lease_expires_at) }]
                  : []),
              ]}
            />
          </Section>

          {j.last_error ? (
            <Section title="Last error">
              <p className="mb-3 text-critical-ink">{j.last_error}</p>
              {failedAttempt?.error_stack ? (
                <details>
                  <summary className="cursor-pointer text-sm text-ink-2">Stack trace from attempt {failedAttempt.attempt}</summary>
                  <pre className="mt-2 max-h-80 overflow-auto rounded-md border border-rule bg-sunken p-3 font-mono text-[0.75rem] leading-5">
                    {failedAttempt.error_stack}
                  </pre>
                </details>
              ) : null}
            </Section>
          ) : null}

          <Section title="Payload">
            <JsonBlock value={j.payload} empty="No payload" />
          </Section>
          {j.result !== undefined && j.result !== null ? (
            <Section title="Result">
              <JsonBlock value={j.result} />
            </Section>
          ) : null}

          <Section title="Attempts">
            {attempts.error ? (
              <ErrorState error={attempts.error} />
            ) : (attempts.data?.attempts ?? []).length === 0 ? (
              <p className="py-2 text-ink-3">Not started yet.</p>
            ) : (
              <AttemptsTable attempts={attempts.data?.attempts ?? []} />
            )}
          </Section>
        </div>

        <Section title="Timeline" className="self-start">
          {events.error ? (
            <ErrorState error={events.error} />
          ) : (
            <ol className="-mx-1">
              {(events.data?.events ?? []).map((e) => (
                <EventRow key={e.id} event={{ ...e, job_id: undefined }} />
              ))}
            </ol>
          )}
        </Section>
      </div>

      <ConfirmDialog
        open={confirmCancel}
        onOpenChange={setConfirmCancel}
        title="Cancel this job?"
        body={
          j.status === "PROCESSING"
            ? "The job is running. Its worker is asked to stop and the job becomes Cancelled once the handler returns."
            : "The job won't run. You can replay it later as a new job."
        }
        actionLabel="Cancel job"
        onConfirm={() => cancel.mutate(undefined)}
        busy={cancel.isPending}
      />
      <ConfirmDialog
        open={confirmDelete}
        onOpenChange={setConfirmDelete}
        title="Delete this job?"
        body="The job, its attempts and its timeline are removed for good."
        actionLabel="Delete job"
        onConfirm={() => del.mutate(undefined)}
        busy={del.isPending}
      />
    </>
  );
}

function BackLink() {
  return (
    <Link to="/jobs" className="mb-3 inline-flex items-center gap-1 text-sm text-ink-2 hover:text-accent">
      <ArrowLeft className="size-4" aria-hidden />
      Jobs
    </Link>
  );
}

export function AttemptsTable({ attempts }: { attempts: Attempt[] }) {
  return (
    <Table>
      <thead>
        <tr className="border-b border-rule">
          <th className={th}>#</th>
          <th className={th}>Outcome</th>
          <th className={th}>Worker</th>
          <th className={th}>Started</th>
          <th className={`${th} text-right`}>Run time</th>
          <th className={th}>Error</th>
        </tr>
      </thead>
      <tbody>
        {attempts.map((a) => {
          const s = ATTEMPT_LABEL[a.status] ?? ATTEMPT_LABEL.FAILED;
          return (
            <tr key={a.id} className="border-b border-rule last:border-0">
              <td className={`${td} tnum`}>{a.attempt}</td>
              <td className={cn(td, "whitespace-nowrap text-sm", s.tone)}>{s.label}</td>
              <td className={td}>{a.worker_id ? <WorkerLink id={a.worker_id} /> : "–"}</td>
              <td className={`${td} whitespace-nowrap text-ink-2`} title={dateTime(a.started_at)}>
                {relative(a.started_at)}
              </td>
              <td className={`${td} text-right tnum`}>{duration(a.duration_ms)}</td>
              <td className={`${td} max-w-[24rem] truncate text-sm text-ink-2`} title={a.error_message}>
                {a.error_message || "–"}
              </td>
            </tr>
          );
        })}
      </tbody>
    </Table>
  );
}
