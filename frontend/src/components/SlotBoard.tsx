import { Link } from "react-router";
import type { Worker } from "@/lib/types";
import { cn } from "@/lib/utils";
import { WorkerStatusBadge } from "./common";

// The slot board: every live worker is a row of execution slots that light
// up while a job runs in them. Scaling adds rows, a crash greys a row out
// and then drops it, recovery shows the work moving to other rows.

export function SlotBoard({ workers, compact = false }: { workers: Worker[]; compact?: boolean }) {
  const live = workers
    .filter((w) => w.status !== "OFFLINE")
    .sort((a, b) => a.id.localeCompare(b.id, undefined, { numeric: true }));
  if (live.length === 0) {
    return (
      <p className="py-4 text-ink-2">
        No workers are running. Scale the pool on the Workers page, or start one with{" "}
        <code className="id">go run ./cmd/worker</code>.
      </p>
    );
  }
  return (
    <ul className="flex flex-col gap-1.5" aria-label="Worker slots">
      {live.map((w) => {
        const busy = Math.min(w.active_jobs, w.concurrency);
        const stale = w.status === "DEGRADED" || w.crashed;
        return (
          <li key={w.id} className="grid grid-cols-[minmax(8.5rem,12rem)_1fr_auto] items-center gap-3">
            <Link to={`/workers/${w.id}`} className="id truncate text-ink-2 hover:text-accent" title={w.id}>
              {w.id}
            </Link>
            <span
              className="flex flex-wrap gap-[3px]"
              role="img"
              aria-label={`${w.id}: ${busy} of ${w.concurrency} slots busy${stale ? ", not responding" : ""}`}
            >
              {Array.from({ length: w.concurrency }, (_, i) => (
                <span
                  key={i}
                  className={cn(
                    "slot rounded-[3px]",
                    compact ? "size-3" : "size-3.5",
                    i < busy ? (stale ? "bg-warning" : "bg-accent") : "bg-slot-idle",
                  )}
                />
              ))}
            </span>
            <span className="justify-self-end">
              {w.crashed ? (
                <span className="text-sm text-ink-3">crashed</span>
              ) : (
                <WorkerStatusBadge status={w.status} />
              )}
            </span>
          </li>
        );
      })}
    </ul>
  );
}
