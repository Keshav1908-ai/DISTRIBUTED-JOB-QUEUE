import {
  CircleCheck,
  CircleSlash,
  CircleX,
  Clock,
  Copy,
  Inbox,
  OctagonX,
  Play,
  PowerOff,
  RotateCcw,
  TriangleAlert,
  Activity,
  Moon,
  type LucideIcon,
} from "lucide-react";
import { useState, type ReactNode } from "react";
import { Link } from "react-router";
import { errorMessage } from "@/lib/api";
import { prettyJSON, shortId } from "@/lib/format";
import type { JobStatus, Priority, WorkerStatus } from "@/lib/types";
import { cn } from "@/lib/utils";
import { Button } from "./ui/button";

// ---- page scaffolding ----

export function PageHeader({ title, intro, actions }: { title: string; intro?: ReactNode; actions?: ReactNode }) {
  return (
    <header className="mb-5 flex flex-wrap items-end justify-between gap-x-6 gap-y-3">
      <div className="max-w-[70ch]">
        <h1 className="text-2xl">{title}</h1>
        {intro ? <p className="mt-1 text-base text-ink-2">{intro}</p> : null}
      </div>
      {actions ? <div className="flex flex-wrap items-center gap-2">{actions}</div> : null}
    </header>
  );
}

/** A titled panel. Sections carry the page's structure; no nested cards. */
export function Section({
  title,
  aside,
  children,
  className,
  bodyClassName,
}: {
  title?: ReactNode;
  aside?: ReactNode;
  children: ReactNode;
  className?: string;
  bodyClassName?: string;
}) {
  return (
    <section className={cn("panel", className)}>
      {title || aside ? (
        <div className="flex flex-wrap items-center justify-between gap-3 px-4 pt-3.5 pb-2">
          {title ? <h2 className="text-lg">{title}</h2> : <span />}
          {aside}
        </div>
      ) : null}
      <div className={cn("px-4 pb-4", !title && !aside && "pt-4", bodyClassName)}>{children}</div>
    </section>
  );
}

/** Filters sit in one row above what they scope. */
export function FilterBar({ children }: { children: ReactNode }) {
  return <div className="mb-4 flex flex-wrap items-center gap-2">{children}</div>;
}

// ---- states ----

export function EmptyState({ icon: Icon = Inbox, title, body, action }: { icon?: LucideIcon; title: string; body?: ReactNode; action?: ReactNode }) {
  return (
    <div className="flex flex-col items-start gap-2 py-8">
      <Icon className="size-6 text-ink-3" aria-hidden />
      <p className="font-display text-lg font-semibold">{title}</p>
      {body ? <p className="max-w-[60ch] text-ink-2">{body}</p> : null}
      {action}
    </div>
  );
}

export function ErrorState({ error, onRetry }: { error: unknown; onRetry?: () => void }) {
  return (
    <div className="flex flex-col items-start gap-2 py-6" role="alert">
      <div className="flex items-center gap-2 text-critical-ink">
        <TriangleAlert className="size-5" aria-hidden />
        <p className="font-medium">Couldn't load this.</p>
      </div>
      <p className="max-w-[70ch] text-ink-2">{errorMessage(error)}</p>
      {onRetry ? (
        <Button size="sm" onClick={onRetry}>
          Try again
        </Button>
      ) : null}
    </div>
  );
}

export function Loading({ label = "Loading…" }: { label?: string }) {
  return (
    <p className="py-6 text-ink-3" role="status">
      {label}
    </p>
  );
}

// ---- status & priority ----

const JOB_STATUS: Record<JobStatus, { label: string; icon: LucideIcon; tone: string }> = {
  CREATED: { label: "Created", icon: Inbox, tone: "text-ink-3" },
  SCHEDULED: { label: "Scheduled", icon: Clock, tone: "text-ink-2" },
  QUEUED: { label: "Queued", icon: Inbox, tone: "text-ink-2" },
  PROCESSING: { label: "Processing", icon: Play, tone: "text-accent" },
  RETRYING: { label: "Retrying", icon: RotateCcw, tone: "text-warning-ink" },
  COMPLETED: { label: "Completed", icon: CircleCheck, tone: "text-good-ink" },
  FAILED: { label: "Failed", icon: CircleX, tone: "text-critical-ink" },
  CANCELLED: { label: "Cancelled", icon: CircleSlash, tone: "text-ink-3" },
  DEAD_LETTER: { label: "Dead letter", icon: OctagonX, tone: "text-critical-ink" },
};

export function jobStatusLabel(s: JobStatus) {
  return JOB_STATUS[s]?.label ?? s;
}

/** Status = icon + label, never colour alone. */
export function StatusBadge({ status, cancelRequested }: { status: JobStatus; cancelRequested?: boolean }) {
  const s = JOB_STATUS[status] ?? JOB_STATUS.CREATED;
  const Icon = s.icon;
  return (
    <span className="inline-flex items-center gap-1.5 whitespace-nowrap text-sm text-ink">
      <Icon className={cn("size-4 shrink-0", s.tone)} aria-hidden />
      {s.label}
      {cancelRequested && status === "PROCESSING" ? <span className="text-ink-3">(stopping)</span> : null}
    </span>
  );
}

const WORKER_STATUS: Record<WorkerStatus, { label: string; icon: LucideIcon; tone: string }> = {
  ONLINE: { label: "Online", icon: CircleCheck, tone: "text-good-ink" },
  IDLE: { label: "Idle", icon: Moon, tone: "text-ink-2" },
  BUSY: { label: "Busy", icon: Activity, tone: "text-accent" },
  DEGRADED: { label: "Degraded", icon: TriangleAlert, tone: "text-warning-ink" },
  OFFLINE: { label: "Offline", icon: PowerOff, tone: "text-ink-3" },
};

export function WorkerStatusBadge({ status }: { status: WorkerStatus }) {
  const s = WORKER_STATUS[status] ?? WORKER_STATUS.OFFLINE;
  const Icon = s.icon;
  return (
    <span className="inline-flex items-center gap-1.5 whitespace-nowrap text-sm text-ink">
      <Icon className={cn("size-4 shrink-0", s.tone)} aria-hidden />
      {s.label}
    </span>
  );
}

const LEVEL: Record<Priority, number> = { critical: 4, high: 3, normal: 2, low: 1 };

/** Priority as a four-step signal ladder plus its name. */
export function PriorityMark({ priority }: { priority: Priority }) {
  const n = LEVEL[priority] ?? 2;
  return (
    <span className="inline-flex items-center gap-1.5 text-sm capitalize">
      <span className="flex h-3 items-end gap-[2px]" aria-hidden>
        {[1, 2, 3, 4].map((i) => (
          <span
            key={i}
            className={cn("w-[3px] rounded-[1px]", i <= n ? (n === 4 ? "bg-accent" : "bg-ink-2") : "bg-rule-strong")}
            style={{ height: `${3 + i * 2.25}px` }}
          />
        ))}
      </span>
      {priority}
    </span>
  );
}

// ---- data bits ----

export function JobLink({ id, className }: { id: string; className?: string }) {
  return (
    <Link to={`/jobs/${id}`} className={cn("id text-accent hover:underline", className)} title={id}>
      {shortId(id)}
    </Link>
  );
}

export function WorkerLink({ id }: { id: string }) {
  return (
    <Link to={`/workers/${id}`} className="id text-accent hover:underline">
      {id}
    </Link>
  );
}

export function CopyButton({ text, label = "Copy" }: { text: string; label?: string }) {
  const [done, setDone] = useState(false);
  return (
    <Button
      variant="ghost"
      size="sm"
      onClick={() => {
        void navigator.clipboard?.writeText(text).then(() => {
          setDone(true);
          window.setTimeout(() => setDone(false), 1200);
        });
      }}
    >
      <Copy />
      {done ? "Copied" : label}
    </Button>
  );
}

export function JsonBlock({ value, empty = "Empty" }: { value: unknown; empty?: string }) {
  const s = prettyJSON(value);
  if (!s || s === "{}" || s === "null") return <p className="text-sm text-ink-3">{empty}</p>;
  return (
    <pre className="max-h-80 overflow-auto rounded-md border border-rule bg-sunken p-3 font-mono text-[0.8rem] leading-5 text-ink">
      {s}
    </pre>
  );
}

/** Definition grid for facts about one record. */
export function Facts({ items }: { items: { label: string; value: ReactNode }[] }) {
  return (
    <dl className="grid grid-cols-[repeat(auto-fill,minmax(11rem,1fr))] gap-x-6 gap-y-3">
      {items.map((it) => (
        <div key={it.label} className="min-w-0">
          <dt className="text-sm text-ink-3">{it.label}</dt>
          <dd className="truncate text-base text-ink">{it.value}</dd>
        </div>
      ))}
    </dl>
  );
}

/** Thin meter: fill carries the level; track is a lighter step. */
export function Meter({ value, max, label }: { value: number; max: number; label: string }) {
  const pct = max > 0 ? Math.min(100, (value / max) * 100) : 0;
  return (
    <div
      role="meter"
      aria-label={label}
      aria-valuemin={0}
      aria-valuemax={max}
      aria-valuenow={value}
      className="h-1.5 w-full overflow-hidden rounded-full bg-slot-idle"
    >
      <div className="h-full rounded-full bg-accent transition-[width] duration-300" style={{ width: `${pct}%` }} />
    </div>
  );
}

// ---- tables ----

export const th = "px-3 py-2 text-left text-sm font-medium text-ink-2 whitespace-nowrap";
export const td = "px-3 py-2.5 align-middle";

export function Table({ children, className }: { children: ReactNode; className?: string }) {
  return (
    <div className={cn("relative -mx-4 overflow-x-auto", className)}>
      <table className="w-full border-collapse text-base">{children}</table>
    </div>
  );
}

export function Pagination({
  total,
  limit,
  offset,
  onOffset,
}: {
  total: number;
  limit: number;
  offset: number;
  onOffset: (o: number) => void;
}) {
  if (total <= limit) return total > 0 ? <p className="mt-3 text-sm text-ink-3">{total} total</p> : null;
  const from = offset + 1;
  const to = Math.min(offset + limit, total);
  return (
    <div className="mt-3 flex items-center justify-between gap-3">
      <p className="text-sm text-ink-3 tnum">
        {from}–{to} of {total.toLocaleString()}
      </p>
      <div className="flex gap-2">
        <Button size="sm" disabled={offset === 0} onClick={() => onOffset(Math.max(0, offset - limit))}>
          Previous
        </Button>
        <Button size="sm" disabled={to >= total} onClick={() => onOffset(offset + limit)}>
          Next
        </Button>
      </div>
    </div>
  );
}
