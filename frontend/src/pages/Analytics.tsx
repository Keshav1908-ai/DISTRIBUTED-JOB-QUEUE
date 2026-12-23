import { useQuery } from "@tanstack/react-query";
import { BarList, ChartFrame, TimeSeries, seriesTable, useLegend } from "@/components/charts/charts";
import { ErrorState, FilterBar, PageHeader, PriorityMark, Section, Table, td, th } from "@/components/common";
import { Input, Segmented, Select } from "@/components/ui/form";
import { api } from "@/lib/api";
import { categoryLabel, compact, duration, durationShort, int, percent } from "@/lib/format";
import { RANGE_HOURS, RANGES, useParamState, useQueueList, useRange } from "@/lib/hooks";

const TP = [
  { key: "completed", label: "Completed" },
  { key: "failed", label: "Failed" },
  { key: "retried", label: "Retried" },
];
const PCT = [
  { key: "p50", label: "p50" },
  { key: "p95", label: "p95" },
  { key: "p99", label: "p99" },
];
const UTIL = [{ key: "pct", label: "Slots busy" }];

export function AnalyticsPage() {
  const [range, setRange] = useRange();
  const [queue, setQueue] = useParamState("queue");
  const [type, setType] = useParamState("type");
  const queues = useQueueList();
  const f = { queue: queue || undefined, type: type || undefined };
  const opts = { refetchInterval: 15000 };
  const tp = useQuery({ queryKey: ["a-tp", range, f], queryFn: () => api.throughput(range, f), ...opts });
  const lat = useQuery({ queryKey: ["a-lat", range, f], queryFn: () => api.latency(range, f), ...opts });
  const fail = useQuery({ queryKey: ["a-fail", range, f], queryFn: () => api.failures(range, f), ...opts });
  const wr = useQuery({ queryKey: ["a-workers", range], queryFn: () => api.workersReport(range), ...opts });
  const pr = useQuery({ queryKey: ["a-prio", range], queryFn: () => api.priorities(range), ...opts });
  const tpLegend = useLegend(TP);
  const pctLegend = useLegend(PCT);
  const span = RANGE_HOURS[range];

  const latPoints = (lat.data?.points ?? []).filter((p) => p.count > 0);
  const waitPoints = (lat.data?.wait_points ?? []).filter((p) => p.count > 0);
  const util = (wr.data?.timeline ?? []).map((p) => ({ time: p.time, pct: Math.round(p.utilisation * 100) }));
  const truncated = tp.data?.truncated || lat.data?.truncated || fail.data?.truncated;
  const byType = Object.entries(lat.data?.by_type ?? {}).sort((a, b) => b[1].count - a[1].count);

  return (
    <>
      <PageHeader
        title="Analytics"
        intro="Throughput, run time and failures, computed from every attempt in the window. Percentiles show what most jobs experience and what the slowest ones do."
      />
      <FilterBar>
        <Segmented label="Time range" value={range} onChange={setRange} options={RANGES} />
        <Select aria-label="Queue" value={queue} onChange={(e) => setQueue(e.target.value)} className="w-40">
          <option value="">All queues</option>
          {(queues.data ?? []).map((q) => (
            <option key={q.id} value={q.name}>
              {q.name}
            </option>
          ))}
        </Select>
        <Input aria-label="Job type" placeholder="All job types" value={type} onChange={(e) => setType(e.target.value)} className="w-48" />
        {queue || type ? <span className="text-sm text-ink-3">Worker and priority views always cover all queues.</span> : null}
      </FilterBar>
      {truncated ? (
        <p className="mb-4 text-sm text-warning-ink">
          This window has more than 50,000 attempts; figures are computed from the most recent 50,000.
        </p>
      ) : null}

      <div className="mb-5 grid gap-5 xl:grid-cols-2">
        <Section className="xl:col-span-2">
          <ChartFrame
            title="Throughput"
            subtitle={
              tp.data
                ? `${int(tp.data.totals.completed)} completed, ${int(tp.data.totals.failed)} failed for good, ${int(tp.data.totals.retried)} retried, ${int(tp.data.totals.created)} submitted`
                : undefined
            }
            legend={tpLegend}
            table={seriesTable(tp.data?.points ?? [], TP)}
          >
            {tp.error ? <ErrorState error={tp.error} /> : <TimeSeries data={tp.data?.points ?? []} series={TP} spanHours={span} height={240} />}
          </ChartFrame>
        </Section>

        <Section>
          <ChartFrame
            title="Run time"
            subtitle={
              lat.data
                ? `Successful attempts: p50 ${duration(lat.data.execution.p50)}, p95 ${duration(lat.data.execution.p95)}, p99 ${duration(lat.data.execution.p99)}`
                : undefined
            }
            legend={pctLegend}
            table={seriesTable(latPoints, PCT, duration)}
          >
            {lat.error ? (
              <ErrorState error={lat.error} />
            ) : latPoints.length < 2 ? (
              <p className="flex h-[220px] items-center text-ink-3">No completed jobs in this window yet.</p>
            ) : (
              <TimeSeries data={latPoints} series={PCT} spanHours={span} yFormat={duration} axisFormat={durationShort} />
            )}
          </ChartFrame>
        </Section>

        <Section>
          <ChartFrame
            title="Wait before start"
            subtitle={
              lat.data
                ? `From submission to first start: p50 ${duration(lat.data.wait.p50)}, p95 ${duration(lat.data.wait.p95)}`
                : undefined
            }
            legend={pctLegend}
            table={seriesTable(waitPoints, PCT, duration)}
          >
            {waitPoints.length < 2 ? (
              <p className="flex h-[220px] items-center text-ink-3">No jobs started in this window yet.</p>
            ) : (
              <TimeSeries data={waitPoints} series={PCT} spanHours={span} yFormat={duration} axisFormat={durationShort} />
            )}
          </ChartFrame>
        </Section>

        <Section>
          <ChartFrame
            title="Worker utilisation"
            subtitle={wr.data ? `${wr.data.summary.slots_busy} of ${wr.data.summary.slots} slots busy now` : undefined}
            table={seriesTable(util, UTIL, (v) => `${v}%`)}
          >
            {util.length < 2 ? (
              <p className="flex h-[220px] items-center text-ink-3">Utilisation is sampled every 10 seconds; it fills in shortly.</p>
            ) : (
              <TimeSeries
                data={util}
                series={UTIL}
                kind="area"
                spanHours={span}
                yFormat={(v) => `${v}%`}
                yDomain={[0, 100]}
              />
            )}
          </ChartFrame>
        </Section>

        <Section title="Failures">
          {fail.error ? (
            <ErrorState error={fail.error} />
          ) : fail.data ? (
            <>
              <p className="mb-3 text-ink-2">
                {int(fail.data.total)} of {int(fail.data.attempts)} attempts failed ({percent(fail.data.failure_rate, 1)}).
              </p>
              <BarList
                items={fail.data.by_category.map((c) => ({ key: c.key, label: categoryLabel(c.key), value: c.count }))}
                empty="No failed attempts in this window."
              />
            </>
          ) : null}
        </Section>
      </div>

      <div className="grid gap-5 xl:grid-cols-2">
        <Section title="Failures by job type">
          <BarList items={(fail.data?.by_type ?? []).map((c) => ({ key: c.key, label: c.key, value: c.count }))} empty="No failures in this window." />
          {(fail.data?.top_errors ?? []).length ? (
            <>
              <h3 className="mt-5 mb-2 text-base">Most common errors</h3>
              <ul className="flex flex-col gap-1.5">
                {fail.data!.top_errors.slice(0, 5).map((e) => (
                  <li key={e.key} className="flex justify-between gap-4 text-sm">
                    <span className="truncate font-mono text-ink-2" title={e.key}>
                      {e.key}
                    </span>
                    <span className="font-semibold tnum">{compact(e.count)}</span>
                  </li>
                ))}
              </ul>
            </>
          ) : null}
        </Section>

        <Section title="By priority">
          <Table>
            <thead>
              <tr className="border-b border-rule">
                <th className={th}>Priority</th>
                <th className={`${th} text-right`}>Submitted</th>
                <th className={`${th} text-right`}>Ready now</th>
                <th className={`${th} text-right`}>Wait p50</th>
                <th className={`${th} text-right`}>Wait p95</th>
              </tr>
            </thead>
            <tbody>
              {(pr.data?.rows ?? []).map((r) => (
                <tr key={r.priority} className="border-b border-rule last:border-0">
                  <td className={td}>
                    <PriorityMark priority={r.priority} />
                  </td>
                  <td className={`${td} text-right tnum`}>{int(r.created)}</td>
                  <td className={`${td} text-right tnum`}>{int(r.buffered)}</td>
                  <td className={`${td} text-right tnum`}>{r.wait.count ? duration(r.wait.p50) : "–"}</td>
                  <td className={`${td} text-right tnum`}>{r.wait.count ? duration(r.wait.p95) : "–"}</td>
                </tr>
              ))}
            </tbody>
          </Table>
          <p className="mt-3 text-sm text-ink-3">Under load, higher priorities should wait less. Aging keeps low priority from waiting forever.</p>
        </Section>

        <Section title="Run time by job type" className="xl:col-span-2">
          {byType.length === 0 ? (
            <p className="py-2 text-ink-3">No completed jobs in this window yet.</p>
          ) : (
            <Table>
              <thead>
                <tr className="border-b border-rule">
                  <th className={th}>Job type</th>
                  <th className={`${th} text-right`}>Completed</th>
                  <th className={`${th} text-right`}>Average</th>
                  <th className={`${th} text-right`}>p50</th>
                  <th className={`${th} text-right`}>p95</th>
                  <th className={`${th} text-right`}>p99</th>
                  <th className={`${th} text-right`}>Slowest</th>
                </tr>
              </thead>
              <tbody>
                {byType.map(([k, p]) => (
                  <tr key={k} className="border-b border-rule last:border-0">
                    <td className={td}>{k}</td>
                    <td className={`${td} text-right tnum`}>{int(p.count)}</td>
                    <td className={`${td} text-right tnum`}>{duration(p.avg)}</td>
                    <td className={`${td} text-right tnum`}>{duration(p.p50)}</td>
                    <td className={`${td} text-right tnum`}>{duration(p.p95)}</td>
                    <td className={`${td} text-right tnum`}>{duration(p.p99)}</td>
                    <td className={`${td} text-right tnum`}>{duration(p.max)}</td>
                  </tr>
                ))}
              </tbody>
            </Table>
          )}
        </Section>
      </div>
    </>
  );
}
