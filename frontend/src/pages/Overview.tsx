import { useQuery } from "@tanstack/react-query";
import { Link } from "react-router";
import { ChartFrame, StatTile, TimeSeries, seriesTable, useLegend } from "@/components/charts/charts";
import { ErrorState, PageHeader, Section, Table, td, th } from "@/components/common";
import { EventRow } from "@/components/EventRow";
import { SlotBoard } from "@/components/SlotBoard";
import { Segmented } from "@/components/ui/form";
import { api } from "@/lib/api";
import { compact, delta, duration, int, per, percent } from "@/lib/format";
import { RANGE_HOURS, RANGES, useQueueList, useRange } from "@/lib/hooks";
import { useLive } from "@/lib/live";

const TP_SERIES = [
  { key: "completed", label: "Completed" },
  { key: "failed", label: "Failed" },
  { key: "retried", label: "Retried" },
];
const DEPTH_SERIES = [
  { key: "pending", label: "Waiting" },
  { key: "processing", label: "Running" },
];

export function OverviewPage() {
  const [range, setRange] = useRange();
  const live = useLive();
  const workers = useQuery({ queryKey: ["workers", "live"], queryFn: () => api.workers(false), refetchInterval: 2000 });
  const overview = useQuery({ queryKey: ["overview", range], queryFn: () => api.overview(range), refetchInterval: 10000 });
  const tp = useQuery({ queryKey: ["throughput", range], queryFn: () => api.throughput(range), refetchInterval: 10000 });
  const depth = useQuery({ queryKey: ["depth", range], queryFn: () => api.queueDepth(range), refetchInterval: 10000 });
  const queues = useQueueList();
  const tpLegend = useLegend(TP_SERIES);
  const depthLegend = useLegend(DEPTH_SERIES);

  const ws = workers.data?.workers ?? [];
  const liveWs = ws.filter((w) => w.status !== "OFFLINE");
  const slots = liveWs.reduce((a, w) => a + w.concurrency, 0);
  const busy = liveWs.reduce((a, w) => a + Math.min(w.active_jobs, w.concurrency), 0);
  const o = overview.data;
  const tpPoints = tp.data?.points ?? [];
  const spanHours = RANGE_HOURS[range];

  return (
    <>
      <PageHeader
        title="Overview"
        intro="What the queue is doing right now, and how the selected window compares with the one before it."
        actions={
          <Segmented label="Time range" value={range} onChange={setRange} options={RANGES.slice(0, 4)} />
        }
      />

      <Section className="mb-5" bodyClassName="pt-4">
        <div className="grid gap-6 lg:grid-cols-[17rem_1fr]">
          <div className="flex flex-col gap-4">
            <div>
              <p className="num text-hero font-semibold tracking-tight">{busy}</p>
              <p className="mt-1 text-ink-2">
                of {slots} slots busy across {liveWs.length} worker{liveWs.length === 1 ? "" : "s"}
              </p>
            </div>
            <dl className="grid grid-cols-2 gap-3">
              <div>
                <dt className="text-sm text-ink-2">Waiting</dt>
                <dd className="num text-xl font-semibold">{int(live.stats?.pending ?? o?.pending)}</dd>
              </div>
              <div>
                <dt className="text-sm text-ink-2">Running</dt>
                <dd className="num text-xl font-semibold">{int(live.stats?.counts.PROCESSING ?? o?.counts.PROCESSING ?? 0)}</dd>
              </div>
              <div>
                <dt className="text-sm text-ink-2">Dead letters</dt>
                <dd className="num text-xl font-semibold">
                  <Link to="/dlq" className="hover:text-accent">
                    {int(live.stats?.counts.DEAD_LETTER ?? o?.counts.DEAD_LETTER ?? 0)}
                  </Link>
                </dd>
              </div>
              <div>
                <dt className="text-sm text-ink-2">Total jobs</dt>
                <dd className="num text-xl font-semibold">{compact(o?.total)}</dd>
              </div>
            </dl>
          </div>
          <div className="min-w-0">
            <h2 className="mb-2.5 text-lg">Worker slots</h2>
            {workers.error ? <ErrorState error={workers.error} onRetry={() => workers.refetch()} /> : <SlotBoard workers={ws} />}
          </div>
        </div>
      </Section>

      {overview.error ? (
        <ErrorState error={overview.error} onRetry={() => overview.refetch()} />
      ) : (
        <Section className="mb-5" bodyClassName="pt-4">
          <div className="grid grid-cols-2 gap-x-6 gap-y-5 md:grid-cols-4">
            <StatTile
              label="Completed"
              value={compact(o?.current.succeeded)}
              delta={o ? delta(o.current.succeeded, o.previous.succeeded, true) : null}
              hint={o ? `${o.current.throughput_per_min.toFixed(1)} per minute` : undefined}
              trend={tpPoints.map((p) => p.completed)}
            />
            <StatTile
              label="Success rate"
              value={o && o.current.succeeded + o.current.failed > 0 ? percent(o.current.success_rate, 1) : "–"}
              delta={o ? delta(o.current.success_rate, o.previous.success_rate, true) : null}
              hint="of finished attempts"
            />
            <StatTile
              label="Run time, p95"
              value={duration(o?.current.p95_duration_ms)}
              delta={o ? delta(o.current.p95_duration_ms, o.previous.p95_duration_ms, false) : null}
              hint={o ? `average ${duration(o.current.avg_duration_ms)}` : undefined}
            />
            <StatTile
              label="Wait before start"
              value={duration(o?.current.avg_wait_ms)}
              delta={o ? delta(o.current.avg_wait_ms, o.previous.avg_wait_ms, false) : null}
              hint="average, first attempts"
            />
          </div>
        </Section>
      )}

      <div className="mb-5 grid gap-5 xl:grid-cols-2">
        <Section>
          <div>
            <ChartFrame
              title="Throughput"
              subtitle={`Finished attempts per ${tp.data ? per(tp.data.bucket_seconds) : "interval"}`}
              legend={tpLegend}
              table={seriesTable(tpPoints, TP_SERIES)}
            >
              {tp.error ? <ErrorState error={tp.error} /> : <TimeSeries data={tpPoints} series={TP_SERIES} spanHours={spanHours} />}
            </ChartFrame>
          </div>
        </Section>
        <Section>
          <div>
            <ChartFrame
              title="Queue depth"
              subtitle="Jobs waiting and running, sampled every 10 seconds"
              legend={depthLegend}
              table={seriesTable(depth.data?.points ?? [], DEPTH_SERIES)}
            >
              {depth.error ? (
                <ErrorState error={depth.error} />
              ) : (depth.data?.points ?? []).length < 2 ? (
                <p className="flex h-[220px] items-center text-ink-3">
                  Samples are taken every 10 seconds. The chart fills in shortly after the server starts.
                </p>
              ) : (
                <TimeSeries data={depth.data?.points ?? []} series={DEPTH_SERIES} kind="area" spanHours={spanHours} />
              )}
            </ChartFrame>
          </div>
        </Section>
      </div>

      <div className="grid gap-5 xl:grid-cols-[3fr_2fr]">
        <Section title="Queues" aside={<Link to="/queues" className="text-sm text-accent hover:underline">Manage queues</Link>}>
          {queues.error ? (
            <ErrorState error={queues.error} />
          ) : (
            <Table>
              <thead>
                <tr className="border-b border-rule">
                  <th className={th}>Queue</th>
                  <th className={`${th} text-right`}>Waiting</th>
                  <th className={`${th} text-right`}>Running</th>
                  <th className={`${th} text-right`}>Completed</th>
                  <th className={`${th} text-right`}>Failed</th>
                </tr>
              </thead>
              <tbody>
                {(queues.data ?? []).map((q) => {
                  const s = live.stats?.queues[q.id] ?? q.stats;
                  return (
                    <tr key={q.id} className="border-b border-rule last:border-0">
                      <td className={td}>
                        <Link to={`/jobs?queue=${encodeURIComponent(q.name)}`} className="font-medium hover:text-accent">
                          {q.name}
                        </Link>
                        {q.status === "PAUSED" ? <span className="ml-2 text-sm text-warning-ink">paused</span> : null}
                      </td>
                      <td className={`${td} text-right tnum`}>{int(s?.pending)}</td>
                      <td className={`${td} text-right tnum`}>{int(s?.processing)}</td>
                      <td className={`${td} text-right tnum`}>{int(s?.completed)}</td>
                      <td className={`${td} text-right tnum`}>{int(s?.failed)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </Table>
          )}
        </Section>
        <Section title="Latest activity" aside={<Link to="/events" className="text-sm text-accent hover:underline">All events</Link>}>
          {live.events.length === 0 ? (
            <p className="py-4 text-ink-3">
              Events appear here as they happen. Submit jobs from the{" "}
              <Link to="/testing" className="text-accent hover:underline">
                Testing
              </Link>{" "}
              page to see the queue work.
            </p>
          ) : (
            <ul className="-mx-1">
              {live.events.slice(0, 9).map((e) => (
                <EventRow key={e.id} event={e} dense arrive />
              ))}
            </ul>
          )}
        </Section>
      </div>
    </>
  );
}
