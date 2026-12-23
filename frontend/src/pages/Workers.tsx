import { useQuery } from "@tanstack/react-query";
import { Zap } from "lucide-react";
import { useEffect, useState } from "react";
import { Link } from "react-router";
import {
  EmptyState,
  ErrorState,
  Loading,
  Meter,
  PageHeader,
  Section,
  Table,
  WorkerStatusBadge,
  td,
  th,
} from "@/components/common";
import { SlotBoard } from "@/components/SlotBoard";
import { Button } from "@/components/ui/button";
import { ConfirmDialog } from "@/components/ui/dialog";
import { Slider, Switch } from "@/components/ui/form";
import { api } from "@/lib/api";
import { bytes, int, relative } from "@/lib/format";
import { useAction } from "@/lib/hooks";
import type { Worker } from "@/lib/types";

export function WorkersPage() {
  const [showOffline, setShowOffline] = useState(false);
  const workers = useQuery({
    queryKey: ["workers", showOffline],
    queryFn: () => api.workers(showOffline),
    refetchInterval: 2000,
  });
  const [crashing, setCrashing] = useState<Worker | null>(null);
  const crash = useAction((w: Worker) => api.crashWorker(w.id), {
    success: (r) => `${r.worker_id} crashed. Watch its jobs move to other workers once their leases expire.`,
    invalidate: ["workers"],
    onSuccess: () => setCrashing(null),
  });

  const list = workers.data?.workers ?? [];
  const pool = workers.data?.pool;

  return (
    <>
      <PageHeader
        title="Workers"
        intro="Workers claim jobs, renew their leases while running, and heartbeat every couple of seconds. A worker that goes quiet is marked degraded, then offline, and its jobs are recovered."
      />
      <div className="mb-5 grid gap-5 xl:grid-cols-[22rem_1fr]">
        <ScalePanel embedded={pool?.embedded ?? false} current={pool?.workers ?? 0} concurrency={pool?.concurrency ?? 0} />
        <Section title="Slots">
          <SlotBoard workers={list} />
        </Section>
      </div>
      <Section
        title="All workers"
        aside={
          <label className="flex items-center gap-2 text-sm text-ink-2">
            <Switch checked={showOffline} onCheckedChange={setShowOffline} label="Show offline workers" />
            Show offline
          </label>
        }
      >
        {workers.error ? (
          <ErrorState error={workers.error} onRetry={() => workers.refetch()} />
        ) : workers.isLoading ? (
          <Loading />
        ) : list.length === 0 ? (
          <EmptyState title="No workers registered" body="Scale the embedded pool above, or start a separate process with go run ./cmd/worker." />
        ) : (
          <Table>
            <thead>
              <tr className="border-b border-rule">
                <th className={th}>Worker</th>
                <th className={th}>Status</th>
                <th className={`${th} w-40`}>Slots in use</th>
                <th className={`${th} text-right`}>CPU</th>
                <th className={`${th} text-right`}>Memory</th>
                <th className={`${th} text-right`}>Completed</th>
                <th className={`${th} text-right`}>Failed</th>
                <th className={th}>Last heartbeat</th>
                <th className={th}>
                  <span className="sr-only">Actions</span>
                </th>
              </tr>
            </thead>
            <tbody>
              {list.map((w) => (
                <tr key={w.id} className="border-b border-rule last:border-0">
                  <td className={td}>
                    <Link to={`/workers/${w.id}`} className="id text-accent hover:underline">
                      {w.id}
                    </Link>
                    <span className="block text-sm text-ink-3">
                      {w.mode === "embedded" ? "In the API process" : "Separate process"}, pid {w.pid}
                    </span>
                  </td>
                  <td className={td}>
                    {w.crashed ? <span className="text-sm text-ink-3">Crashed (simulated)</span> : <WorkerStatusBadge status={w.status} />}
                  </td>
                  <td className={td}>
                    <div className="flex items-center gap-2">
                      <Meter value={w.active_jobs} max={w.concurrency} label={`${w.id} slots in use`} />
                      <span className="text-sm whitespace-nowrap tnum">
                        {w.active_jobs}/{w.concurrency}
                      </span>
                    </div>
                  </td>
                  <td className={`${td} text-right tnum`}>{w.status === "OFFLINE" ? "–" : `${w.cpu_percent.toFixed(0)}%`}</td>
                  <td className={`${td} text-right tnum`}>{w.status === "OFFLINE" ? "–" : bytes(w.mem_bytes)}</td>
                  <td className={`${td} text-right tnum`}>{int(w.jobs_completed)}</td>
                  <td className={`${td} text-right tnum`}>{int(w.jobs_failed)}</td>
                  <td className={`${td} whitespace-nowrap text-ink-2`}>{relative(w.last_heartbeat)}</td>
                  <td className={`${td} text-right`}>
                    {w.local && !w.crashed && !w.retiring && w.status !== "OFFLINE" ? (
                      <Button size="sm" variant="danger" onClick={() => setCrashing(w)}>
                        <Zap />
                        Crash
                      </Button>
                    ) : null}
                  </td>
                </tr>
              ))}
            </tbody>
          </Table>
        )}
      </Section>
      <ConfirmDialog
        open={!!crashing}
        onOpenChange={(v) => !v && setCrashing(null)}
        title={`Crash ${crashing?.id}?`}
        body="The worker stops heartbeating and renewing leases at once, as if its process had been killed. Its running jobs are recovered by the lease reaper and retried on other workers."
        actionLabel="Crash worker"
        onConfirm={() => crashing && crash.mutate(crashing)}
        busy={crash.isPending}
      />
    </>
  );
}

function ScalePanel({ embedded, current, concurrency }: { embedded: boolean; current: number; concurrency: number }) {
  const [target, setTarget] = useState(current);
  const [touched, setTouched] = useState(false);
  useEffect(() => {
    if (!touched) setTarget(current);
  }, [current, touched]);
  const scale = useAction((n: number) => api.scaleWorkers(n), {
    success: (r) => `Pool scaled to ${r.workers} worker${r.workers === 1 ? "" : "s"}`,
    invalidate: ["workers"],
    onSuccess: () => setTouched(false),
  });
  return (
    <Section title="Embedded pool">
      {!embedded ? (
        <p className="text-ink-2">
          Embedded workers are off (<code className="id">QF_EMBEDDED_WORKERS=false</code>). Scale by starting or stopping{" "}
          <code className="id">go run ./cmd/worker</code> processes.
        </p>
      ) : (
        <div className="flex flex-col gap-4">
          <div>
            <p className="num text-2xl font-semibold">
              {target} worker{target === 1 ? "" : "s"}
            </p>
            <p className="text-sm text-ink-2">
              {target * concurrency} slots, {concurrency} per worker. Shrinking lets running jobs finish first.
            </p>
          </div>
          <Slider
            label="Number of workers"
            value={target}
            min={0}
            max={16}
            onValueChange={(v) => {
              setTarget(v);
              setTouched(true);
            }}
          />
          <div className="flex gap-2">
            <Button variant="primary" disabled={!touched || target === current || scale.isPending} onClick={() => scale.mutate(target)}>
              Apply
            </Button>
            {touched ? (
              <Button
                variant="ghost"
                onClick={() => {
                  setTarget(current);
                  setTouched(false);
                }}
              >
                Reset
              </Button>
            ) : null}
          </div>
        </div>
      )}
    </Section>
  );
}
