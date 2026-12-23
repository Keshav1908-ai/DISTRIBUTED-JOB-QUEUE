import { useQuery } from "@tanstack/react-query";
import { ArrowLeft } from "lucide-react";
import { Link, useParams } from "react-router";
import { ChartFrame, TimeSeries, seriesTable, useLegend } from "@/components/charts/charts";
import {
  ErrorState,
  Facts,
  JobLink,
  Loading,
  PageHeader,
  Section,
  StatusBadge,
  Table,
  WorkerStatusBadge,
  td,
  th,
} from "@/components/common";
import { Segmented } from "@/components/ui/form";
import { api } from "@/lib/api";
import { bytes, dateTime, duration, int, relative } from "@/lib/format";
import { RANGE_HOURS, RANGES, useRange } from "@/lib/hooks";
import { cn } from "@/lib/utils";

const TP = [
  { key: "completed", label: "Completed" },
  { key: "failed", label: "Failed" },
  { key: "retried", label: "Retried" },
];
const ACTIVE = [{ key: "active_jobs", label: "Running jobs" }];
const CPU = [{ key: "cpu_percent", label: "CPU" }];

const OUTCOME: Record<string, string> = {
  SUCCEEDED: "text-good-ink",
  FAILED: "text-critical-ink",
  TIMED_OUT: "text-critical-ink",
  ABANDONED: "text-warning-ink",
  CANCELLED: "text-ink-3",
  RUNNING: "text-accent",
};

export function WorkerDetailPage() {
  const { id = "" } = useParams();
  const [range, setRange] = useRange();
  const detail = useQuery({ queryKey: ["workers", id], queryFn: () => api.worker(id), refetchInterval: 2000 });
  const metrics = useQuery({ queryKey: ["workers", id, "metrics", range], queryFn: () => api.workerMetrics(id, range), refetchInterval: 10000 });
  const history = useQuery({ queryKey: ["workers", id, "jobs"], queryFn: () => api.workerJobs(id, 50), refetchInterval: 5000 });
  const tpLegend = useLegend(TP);

  if (detail.error) return <ErrorState error={detail.error} onRetry={() => detail.refetch()} />;
  if (!detail.data) return <Loading />;
  const w = detail.data.worker;
  const samples = metrics.data?.samples ?? [];
  const spanHours = RANGE_HOURS[range];

  return (
    <>
      <Link to="/workers" className="mb-3 inline-flex items-center gap-1 text-sm text-ink-2 hover:text-accent">
        <ArrowLeft className="size-4" aria-hidden />
        Workers
      </Link>
      <PageHeader
        title={w.id}
        intro={
          <span className="inline-flex flex-wrap items-center gap-x-4 gap-y-1">
            <WorkerStatusBadge status={w.status} />
            <span>
              {w.mode === "embedded" ? "Embedded in the API process" : "Separate worker process"} on {w.hostname}, pid {w.pid}
            </span>
          </span>
        }
        actions={<Segmented label="Time range" value={range} onChange={setRange} options={RANGES.slice(0, 4)} />}
      />

      <Section className="mb-5" bodyClassName="pt-4">
        <Facts
          items={[
            { label: "Slots in use", value: `${w.active_jobs} of ${w.concurrency}` },
            { label: "Completed", value: int(w.jobs_completed) },
            { label: "Failed", value: int(w.jobs_failed) },
            { label: "CPU (process)", value: w.status === "OFFLINE" ? "–" : `${w.cpu_percent.toFixed(1)}%` },
            { label: "Memory (process)", value: w.status === "OFFLINE" ? "–" : bytes(w.mem_bytes) },
            { label: "Goroutines", value: w.status === "OFFLINE" ? "–" : int(w.goroutines) },
            { label: "Last heartbeat", value: <span title={dateTime(w.last_heartbeat)}>{relative(w.last_heartbeat)}</span> },
            { label: "Started", value: <span title={dateTime(w.started_at)}>{relative(w.started_at)}</span> },
            { label: "Run time p95 in window", value: duration(metrics.data?.execution.p95) },
          ]}
        />
      </Section>

      <div className="mb-5 grid gap-5 xl:grid-cols-2">
        <Section>
          <ChartFrame title="Jobs finished" legend={tpLegend} table={seriesTable(metrics.data?.throughput.points ?? [], TP)}>
            <TimeSeries data={metrics.data?.throughput.points ?? []} series={TP} spanHours={spanHours} />
          </ChartFrame>
        </Section>
        <Section>
          <ChartFrame
            title="Running jobs"
            subtitle={`Sampled every 10 seconds; this worker has ${w.concurrency} slots`}
            table={seriesTable(samples, ACTIVE)}
          >
            {samples.length < 2 ? (
              <p className="flex h-[220px] items-center text-ink-3">Not enough samples yet for this window.</p>
            ) : (
              <TimeSeries
                data={samples}
                series={ACTIVE}
                kind="area"
                spanHours={spanHours}
                reference={{ y: w.concurrency, label: `Capacity ${w.concurrency}` }}
                yDomain={[0, Math.max(w.concurrency, 1)]}
              />
            )}
          </ChartFrame>
        </Section>
        <Section className="xl:col-span-2">
          <ChartFrame title="CPU" subtitle="Whole process; embedded workers share the API process" table={seriesTable(samples, CPU, (v) => `${v.toFixed(1)}%`)}>
            {samples.length < 2 ? (
              <p className="flex h-[160px] items-center text-ink-3">Not enough samples yet for this window.</p>
            ) : (
              <TimeSeries data={samples} series={CPU} height={160} spanHours={spanHours} yFormat={(v) => `${Math.round(v)}%`} />
            )}
          </ChartFrame>
        </Section>
      </div>

      {detail.data.current_jobs.length > 0 ? (
        <Section title="Running now" className="mb-5">
          <ul className="flex flex-col gap-1">
            {detail.data.current_jobs.map((j) => (
              <li key={j.id} className="flex flex-wrap items-center gap-3">
                <StatusBadge status={j.status} cancelRequested={j.cancel_requested} />
                <Link to={`/jobs/${j.id}`} className="font-medium hover:text-accent">
                  {j.name}
                </Link>
                <span className="text-sm text-ink-3">started {relative(j.started_at)}</span>
              </li>
            ))}
          </ul>
        </Section>
      ) : null}

      <Section title="Recent attempts">
        {history.error ? (
          <ErrorState error={history.error} />
        ) : (history.data?.attempts ?? []).length === 0 ? (
          <p className="py-2 text-ink-3">This worker hasn't run anything yet.</p>
        ) : (
          <Table>
            <thead>
              <tr className="border-b border-rule">
                <th className={th}>Job</th>
                <th className={th}>Outcome</th>
                <th className={th}>Queue</th>
                <th className={`${th} text-right`}>Attempt</th>
                <th className={`${th} text-right`}>Run time</th>
                <th className={th}>Started</th>
              </tr>
            </thead>
            <tbody>
              {(history.data?.attempts ?? []).map((a) => (
                <tr key={a.id} className="border-b border-rule last:border-0">
                  <td className={td}>
                    <span className="block font-medium">{a.job_name}</span>
                    <span className="flex gap-2 text-sm text-ink-3">
                      <JobLink id={a.job_id} className="text-ink-3" />
                      {a.job_type}
                    </span>
                  </td>
                  <td className={cn(td, "text-sm", OUTCOME[a.status])} title={a.error_message}>
                    {a.status.replace("_", " ").toLowerCase()}
                  </td>
                  <td className={`${td} text-ink-2`}>{a.queue}</td>
                  <td className={`${td} text-right tnum`}>{a.attempt}</td>
                  <td className={`${td} text-right tnum`}>{duration(a.duration_ms)}</td>
                  <td className={`${td} whitespace-nowrap text-ink-2`}>{relative(a.started_at)}</td>
                </tr>
              ))}
            </tbody>
          </Table>
        )}
      </Section>
    </>
  );
}
