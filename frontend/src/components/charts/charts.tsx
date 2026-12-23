import { Table2, ChartLine } from "lucide-react";
import { useId, useState, type ReactNode } from "react";
import {
  Area,
  AreaChart,
  CartesianGrid,
  Line,
  LineChart,
  ReferenceLine,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { useChartTheme } from "@/lib/chart-theme";
import { axisTime, clock, compact } from "@/lib/format";
import { cn } from "@/lib/utils";
import { Button } from "../ui/button";

// Chart conventions (dataviz method): one y-axis; 2px lines; area = 10%
// wash; hairline solid grid; categorical slots in fixed order; a legend
// for >= 2 series; a crosshair tooltip; and a table view on every chart.

export interface Series {
  key: string;
  label: string;
}

export interface TableView {
  columns: string[];
  rows: (string | number)[][];
}

/** Frame: title, legend, table toggle. Charts never sit inside nested cards. */
export function ChartFrame({
  title,
  subtitle,
  legend,
  table,
  children,
  aside,
}: {
  title: string;
  subtitle?: ReactNode;
  legend?: { label: string; color: string }[];
  table?: TableView;
  children: ReactNode;
  aside?: ReactNode;
}) {
  const [showTable, setShowTable] = useState(false);
  const id = useId();
  return (
    <figure className="min-w-0" aria-labelledby={id}>
      <div className="mb-2 flex flex-wrap items-start justify-between gap-x-4 gap-y-1">
        <div>
          <figcaption id={id} className="font-display text-lg font-semibold">
            {title}
          </figcaption>
          {subtitle ? <p className="text-sm text-ink-2">{subtitle}</p> : null}
        </div>
        <div className="flex items-center gap-3">
          {aside}
          {legend && legend.length > 1 ? <Legend items={legend} /> : null}
          {table ? (
            <Button
              variant="ghost"
              size="icon"
              aria-pressed={showTable}
              aria-label={showTable ? "Show chart" : "Show as table"}
              title={showTable ? "Show chart" : "Show as table"}
              onClick={() => setShowTable((v) => !v)}
            >
              {showTable ? <ChartLine /> : <Table2 />}
            </Button>
          ) : null}
        </div>
      </div>
      {showTable && table ? <DataTable table={table} /> : children}
    </figure>
  );
}

function Legend({ items }: { items: { label: string; color: string }[] }) {
  return (
    <ul className="flex flex-wrap items-center gap-x-3 gap-y-1 text-sm text-ink-2">
      {items.map((it) => (
        <li key={it.label} className="inline-flex items-center gap-1.5">
          <span className="inline-block h-[3px] w-3.5 rounded-full" style={{ background: it.color }} aria-hidden />
          {it.label}
        </li>
      ))}
    </ul>
  );
}

function DataTable({ table }: { table: TableView }) {
  return (
    <div className="max-h-72 overflow-auto rounded-md border border-rule">
      <table className="w-full text-sm">
        <thead className="sticky top-0 bg-sunken">
          <tr>
            {table.columns.map((c, i) => (
              <th key={c} className={cn("px-3 py-1.5 font-medium text-ink-2", i === 0 ? "text-left" : "text-right")}>
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {table.rows.map((r, i) => (
            <tr key={i} className="border-t border-rule">
              {r.map((v, j) => (
                <td key={j} className={cn("px-3 py-1 tnum", j === 0 ? "text-left text-ink-2" : "text-right")}>
                  {v}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

// ---- time series ----

interface TipProps {
  active?: boolean;
  payload?: { dataKey?: string | number; value?: number; color?: string; name?: string }[];
  label?: string | number;
}

function makeTooltip(series: Series[], colors: string[], fmt: (v: number) => string) {
  return function ChartTooltip({ active, payload, label }: TipProps) {
    if (!active || !payload?.length) return null;
    const byKey = new Map(payload.map((p) => [String(p.dataKey), p.value]));
    return (
      <div className="rounded-md border border-rule bg-panel px-3 py-2 text-sm shadow-[0_8px_24px_-12px_rgba(10,20,40,0.35)]">
        <p className="mb-1 text-ink-3">{clock(String(label))}</p>
        {series.map((s, i) => (
          <p key={s.key} className="flex items-center gap-2">
            <span className="inline-block h-[3px] w-3 rounded-full" style={{ background: colors[i] }} aria-hidden />
            <span className="font-semibold text-ink tnum">{fmt(Number(byKey.get(s.key) ?? 0))}</span>
            <span className="text-ink-2">{s.label}</span>
          </p>
        ))}
      </div>
    );
  };
}

type Point = { time: string };

export function TimeSeries<T extends Point>({
  data,
  series,
  kind = "line",
  height = 220,
  yFormat = compact,
  axisFormat,
  spanHours = 1,
  reference,
  yDomain,
}: {
  data: T[];
  series: Series[];
  kind?: "line" | "area";
  height?: number;
  yFormat?: (v: number) => string;
  /** Tick labels, when the tooltip format is too long for the axis. */
  axisFormat?: (v: number) => string;
  spanHours?: number;
  reference?: { y: number; label: string };
  yDomain?: [number, number | "auto"];
}) {
  const t = useChartTheme();
  const colors = series.map((_, i) => t.series[i % 3]);
  const Tip = makeTooltip(series, colors, yFormat);
  const common = {
    data,
    margin: { top: 8, right: 12, bottom: 0, left: 0 },
  };
  const axes = (
    <>
      <CartesianGrid vertical={false} stroke={t.grid} strokeWidth={1} />
      <XAxis
        dataKey="time"
        tickFormatter={(v: string) => axisTime(v, spanHours)}
        tick={{ fill: t.ink2, fontSize: 12 }}
        tickLine={false}
        axisLine={{ stroke: t.axis }}
        minTickGap={48}
      />
      <YAxis
        tickFormatter={(v: number) => (axisFormat ?? yFormat)(v)}
        tick={{ fill: t.ink2, fontSize: 12 }}
        tickLine={false}
        axisLine={false}
        width={52}
        allowDecimals={false}
        domain={yDomain ?? [0, "auto"]}
      />
      <Tooltip content={<Tip />} cursor={{ stroke: t.axis, strokeWidth: 1 }} isAnimationActive={false} />
      {reference ? (
        <ReferenceLine
          y={reference.y}
          stroke={t.reference}
          strokeWidth={1.5}
          strokeDasharray="6 4"
          label={{ value: reference.label, position: "insideTopRight", fill: t.ink2, fontSize: 12 }}
        />
      ) : null}
    </>
  );
  return (
    <div style={{ height }} className="w-full">
      <ResponsiveContainer width="100%" height="100%">
        {kind === "area" ? (
          <AreaChart {...common}>
            {axes}
            {series.map((s, i) => (
              <Area
                key={s.key}
                dataKey={s.key}
                name={s.label}
                type="monotone"
                stroke={colors[i]}
                strokeWidth={2}
                fill={colors[i]}
                fillOpacity={0.1}
                dot={false}
                activeDot={{ r: 4, strokeWidth: 2, stroke: t.surface }}
                isAnimationActive={false}
              />
            ))}
          </AreaChart>
        ) : (
          <LineChart {...common}>
            {axes}
            {series.map((s, i) => (
              <Line
                key={s.key}
                dataKey={s.key}
                name={s.label}
                type="monotone"
                stroke={colors[i]}
                strokeWidth={2}
                strokeLinecap="round"
                strokeLinejoin="round"
                dot={false}
                activeDot={{ r: 4, strokeWidth: 2, stroke: t.surface }}
                isAnimationActive={false}
              />
            ))}
          </LineChart>
        )}
      </ResponsiveContainer>
    </div>
  );
}

/** Legend items for a series list, in slot order. */
export function useLegend(series: Series[]) {
  const t = useChartTheme();
  return series.map((s, i) => ({ label: s.label, color: t.series[i % 3] }));
}

/** Table rows for a time series. */
export function seriesTable<T extends Point>(
  data: T[],
  series: Series[],
  fmt: (v: number) => string = compact,
): TableView {
  return {
    columns: ["Time", ...series.map((s) => s.label)],
    rows: data.map((d) => [
      clock(d.time),
      ...series.map((s) => fmt(Number((d as unknown as Record<string, unknown>)[s.key] ?? 0))),
    ]),
  };
}

// ---- sparkline ----

export function Sparkline({ values, label }: { values: number[]; label: string }) {
  const t = useChartTheme();
  if (values.length < 2) return <div className="h-8" aria-hidden />;
  const data = values.map((v, i) => ({ i, v }));
  return (
    <div className="h-8 w-full" role="img" aria-label={label}>
      <ResponsiveContainer width="100%" height="100%">
        <LineChart data={data} margin={{ top: 4, right: 4, bottom: 4, left: 4 }}>
          <YAxis hide domain={[0, "auto"]} />
          <Line
            dataKey="v"
            type="monotone"
            stroke={t.series[0]}
            strokeWidth={2}
            strokeOpacity={0.75}
            dot={false}
            isAnimationActive={false}
          />
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
}

// ---- horizontal bars (one hue, nominal categories) ----

export function BarList({
  items,
  format = compact,
  empty = "Nothing to show for this range.",
}: {
  items: { key: string; label: ReactNode; value: number }[];
  format?: (v: number) => string;
  empty?: string;
}) {
  const t = useChartTheme();
  if (items.length === 0) return <p className="py-4 text-sm text-ink-3">{empty}</p>;
  const max = Math.max(...items.map((i) => i.value), 1);
  return (
    <ul className="flex flex-col gap-2.5">
      {items.map((it) => (
        <li key={it.key} className="grid grid-cols-[minmax(7rem,11rem)_1fr] items-center gap-3">
          <span className="truncate text-sm text-ink-2">{it.label}</span>
          <span className="flex items-center gap-2">
            <span
              className="h-3.5 rounded-r-[4px]"
              style={{ width: `${Math.max(2, (it.value / max) * 100)}%`, maxWidth: "calc(100% - 3.5rem)", background: t.series[0] }}
              aria-hidden
            />
            <span className="text-sm font-semibold text-ink tnum">{format(it.value)}</span>
          </span>
        </li>
      ))}
    </ul>
  );
}

// ---- stat tile ----

export function StatTile({
  label,
  value,
  delta,
  trend,
  hint,
}: {
  label: string;
  value: ReactNode;
  delta?: { label: string; tone: "good" | "bad" | "flat" } | null;
  trend?: number[];
  hint?: ReactNode;
}) {
  return (
    <div className="flex min-w-0 flex-col gap-1">
      <p className="text-sm text-ink-2">{label}</p>
      <p className="num text-2xl font-semibold text-ink">{value}</p>
      <p className="h-5 text-sm">
        {delta ? (
          <span
            className={cn(
              delta.tone === "good" && "text-good-ink",
              delta.tone === "bad" && "text-critical-ink",
              delta.tone === "flat" && "text-ink-3",
            )}
          >
            {delta.label} <span className="text-ink-3">vs previous</span>
          </span>
        ) : hint ? (
          <span className="text-ink-3">{hint}</span>
        ) : null}
      </p>
      {trend ? <Sparkline values={trend} label={`${label} trend`} /> : null}
    </div>
  );
}
