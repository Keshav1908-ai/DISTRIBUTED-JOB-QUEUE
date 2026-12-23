import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Database, Send, Zap } from "lucide-react";
import { useEffect, useState } from "react";
import { Link } from "react-router";
import { toast } from "sonner";
import { ErrorState, PageHeader, Section } from "@/components/common";
import { EventRow } from "@/components/EventRow";
import { SlotBoard } from "@/components/SlotBoard";
import { Button } from "@/components/ui/button";
import { Field, Input, Select, Slider } from "@/components/ui/form";
import { api, errorMessage } from "@/lib/api";
import { int } from "@/lib/format";
import { useAction } from "@/lib/hooks";
import { useLive } from "@/lib/live";
import type { Chaos } from "@/lib/types";
import { cn } from "@/lib/utils";

const PRESET_ORDER = ["mixed", "emails", "reports", "files", "ai", "priority", "failing", "long", "timeouts", "load-test"];

const SCENARIOS = [
  {
    title: "Crash a worker mid-job",
    steps: [
      "Send 12 long-running jobs.",
      "Wait until the slot board lights up, then crash a busy worker.",
      "Within about 10 seconds the worker shows as degraded, then offline, and its jobs move to other workers as attempt 2.",
    ],
    run: { preset: "long", count: 12 },
  },
  {
    title: "Fill the dead letter queue",
    steps: [
      "Send 20 failing jobs: always-failing, flaky, invalid input and a handler panic.",
      "Watch them retry with growing delays.",
      "Open Dead letters to see each one sorted by reason, then retry or replay them.",
    ],
    run: { preset: "failing", count: 20 },
  },
  {
    title: "See priorities at work",
    steps: [
      "Scale the pool down to 1 worker on the Workers page.",
      "Send 200 jobs split evenly across the four priorities.",
      "On Analytics, compare wait times: critical jobs should start first.",
    ],
    run: { preset: "priority", count: 200 },
  },
];

export function TestingPage() {
  const qc = useQueryClient();
  const live = useLive();
  const presets = useQuery({ queryKey: ["presets"], queryFn: api.presets, staleTime: Infinity });
  const workers = useQuery({ queryKey: ["workers", "live"], queryFn: () => api.workers(false), refetchInterval: 2000 });
  const [preset, setPreset] = useState("mixed");
  const [count, setCount] = useState("100");
  const [priority, setPriority] = useState("");

  const run = useAction(
    (b: { preset: string; count: number; priority?: string }) => api.runWorkload(b),
    {
      success: (r) =>
        r.rejected
          ? `${int(r.submitted)} sent, ${int(r.rejected)} refused${r.backpressure ? " (queue full)" : ""}`
          : `${int(r.submitted)} jobs sent in ${r.duration_ms} ms`,
      invalidate: ["jobs", "queues"],
    },
  );

  const sorted = [...(presets.data?.presets ?? [])].sort((a, b) => PRESET_ORDER.indexOf(a.name) - PRESET_ORDER.indexOf(b.name));
  const busy = (workers.data?.workers ?? []).filter((w) => w.local && !w.crashed && w.active_jobs > 0 && w.status !== "OFFLINE");

  const crashBusy = async () => {
    const target = busy[Math.floor(Math.random() * busy.length)];
    if (!target) return;
    try {
      await api.crashWorker(target.id);
      toast.success(`${target.id} crashed while running ${target.active_jobs} job${target.active_jobs === 1 ? "" : "s"}`);
      void qc.invalidateQueries({ queryKey: ["workers"] });
    } catch (e) {
      toast.error(errorMessage(e));
    }
  };

  const problems = live.events.filter((e) => e.severity === "warn" || e.severity === "error").slice(0, 10);

  return (
    <>
      <PageHeader
        title="Testing"
        intro="Generate load and break things on purpose, then watch the queue recover. Everything here goes through the same API and code paths as real traffic."
      />

      <div className="mb-5 grid gap-5 xl:grid-cols-[minmax(0,3fr)_minmax(0,2fr)]">
        <Section title="Send a workload">
          <div className="mb-4 grid gap-2 sm:grid-cols-2">
            {sorted.map((p) => (
              <button
                key={p.name}
                type="button"
                aria-pressed={preset === p.name}
                onClick={() => setPreset(p.name)}
                className={cn(
                  "rounded-md border px-3 py-2 text-left transition-colors",
                  preset === p.name ? "border-accent bg-accent-soft" : "border-rule hover:border-rule-strong hover:bg-sunken",
                )}
              >
                <span className="block font-medium">{presetTitle(p.name)}</span>
                <span className="block text-sm text-ink-2">{p.description}</span>
              </button>
            ))}
          </div>
          <div className="flex flex-wrap items-end gap-3">
            <Field label="How many" className="w-28">
              {(id) => <Input id={id} type="number" min={1} max={5000} value={count} onChange={(e) => setCount(e.target.value)} />}
            </Field>
            <Field label="Priority" className="w-40">
              {(id) => (
                <Select id={id} value={priority} onChange={(e) => setPriority(e.target.value)}>
                  <option value="">Preset mix</option>
                  <option value="critical">All critical</option>
                  <option value="high">All high</option>
                  <option value="normal">All normal</option>
                  <option value="low">All low</option>
                </Select>
              )}
            </Field>
            <Button
              variant="primary"
              disabled={run.isPending}
              onClick={() => run.mutate({ preset, count: Math.min(5000, Math.max(1, Number(count) || 1)), priority: priority || undefined })}
            >
              <Send />
              Send {int(Math.min(5000, Math.max(1, Number(count) || 1)))} jobs
            </Button>
          </div>
        </Section>

        <Section title="Workers right now">
          {workers.error ? <ErrorState error={workers.error} /> : <SlotBoard workers={workers.data?.workers ?? []} compact />}
          <div className="rule-t mt-4 flex flex-wrap items-center gap-3 pt-4">
            <Button variant="danger" disabled={busy.length === 0} onClick={() => void crashBusy()}>
              <Zap />
              Crash a busy worker
            </Button>
            <span className="text-sm text-ink-3">
              {busy.length ? `${busy.length} busy worker${busy.length === 1 ? "" : "s"} to choose from` : "No embedded worker is busy right now."}
            </span>
          </div>
        </Section>
      </div>

      <div className="mb-5 grid gap-5 xl:grid-cols-2">
        <ChaosPanel />
        <StallPanel />
      </div>

      <div className="grid gap-5 xl:grid-cols-[minmax(0,3fr)_minmax(0,2fr)]">
        <Section title="Guided scenarios">
          <div className="grid gap-5 md:grid-cols-3">
            {SCENARIOS.map((s) => (
              <div key={s.title} className="flex flex-col gap-2">
                <h3 className="text-base">{s.title}</h3>
                <ol className="list-decimal space-y-1 pl-5 text-sm text-ink-2">
                  {s.steps.map((st) => (
                    <li key={st}>{st}</li>
                  ))}
                </ol>
                <Button size="sm" className="mt-auto self-start" disabled={run.isPending} onClick={() => run.mutate(s.run)}>
                  Start: send {s.run.count} jobs
                </Button>
              </div>
            ))}
          </div>
        </Section>
        <Section title="Warnings and errors" aside={<Link to="/events?severity=warn,error" className="text-sm text-accent hover:underline">All of them</Link>}>
          {problems.length === 0 ? (
            <p className="py-2 text-ink-3">Nothing has gone wrong since this page opened.</p>
          ) : (
            <ul className="-mx-1">
              {problems.map((e) => (
                <EventRow key={e.id} event={e} dense arrive />
              ))}
            </ul>
          )}
        </Section>
      </div>
    </>
  );
}

function ChaosPanel() {
  const current = useQuery({ queryKey: ["chaos"], queryFn: api.chaos });
  const [draft, setDraft] = useState<Chaos | null>(null);
  useEffect(() => {
    if (current.data && !draft) setDraft(current.data);
  }, [current.data, draft]);
  const save = useAction((c: Chaos) => api.setChaos(c), {
    success: (c) => (c.extra_latency_ms || c.failure_rate ? "Fault injection applied" : "Fault injection turned off"),
    invalidate: ["chaos"],
    onSuccess: (c) => setDraft(c),
  });
  const d = draft ?? { extra_latency_ms: 0, failure_rate: 0 };
  const dirty = current.data && (current.data.extra_latency_ms !== d.extra_latency_ms || current.data.failure_rate !== d.failure_rate);
  const on = (current.data?.extra_latency_ms ?? 0) > 0 || (current.data?.failure_rate ?? 0) > 0;
  return (
    <Section
      title="Fault injection"
      aside={on ? <span className="text-sm text-warning-ink">On: affects every demo job</span> : <span className="text-sm text-ink-3">Off</span>}
    >
      <p className="mb-4 text-ink-2">Slow down or fail the demo handlers to see retries, backoff and the dead letter queue under pressure.</p>
      <div className="flex flex-col gap-5">
        <div>
          <div className="mb-2 flex justify-between text-sm">
            <span>Extra run time per job</span>
            <span className="font-semibold tnum">{d.extra_latency_ms} ms</span>
          </div>
          <Slider label="Extra run time per job" value={d.extra_latency_ms} min={0} max={5000} step={50} onValueChange={(v) => setDraft({ ...d, extra_latency_ms: v })} />
        </div>
        <div>
          <div className="mb-2 flex justify-between text-sm">
            <span>Chance an attempt fails</span>
            <span className="font-semibold tnum">{Math.round(d.failure_rate * 100)}%</span>
          </div>
          <Slider
            label="Chance an attempt fails"
            value={Math.round(d.failure_rate * 100)}
            min={0}
            max={100}
            onValueChange={(v) => setDraft({ ...d, failure_rate: v / 100 })}
          />
        </div>
        <div className="flex gap-2">
          <Button variant="primary" disabled={!dirty || save.isPending} onClick={() => save.mutate(d)}>
            Apply
          </Button>
          <Button disabled={!on || save.isPending} onClick={() => save.mutate({ extra_latency_ms: 0, failure_rate: 0 })}>
            Turn off
          </Button>
        </div>
      </div>
    </Section>
  );
}

function StallPanel() {
  const [ms, setMs] = useState("3000");
  const [until, setUntil] = useState<number | null>(null);
  const [, tick] = useState(0);
  useEffect(() => {
    if (!until) return;
    const t = window.setInterval(() => {
      if (Date.now() >= until) setUntil(null);
      tick((x) => x + 1);
    }, 200);
    return () => window.clearInterval(t);
  }, [until]);
  const stall = useAction((d: number) => api.stallDB(d), {
    success: (r) => `Database writes paused for ${(r.stalled_for_ms / 1000).toFixed(1)} s`,
    onSuccess: (r) => setUntil(Date.now() + r.stalled_for_ms),
  });
  const left = until ? Math.max(0, until - Date.now()) : 0;
  return (
    <Section title="Stall the database">
      <p className="mb-4 text-ink-2">
        Holds SQLite's single write lock, like a slow disk. Submissions, claims and acknowledgements wait, then catch up
        when it's released. Nothing is lost.
      </p>
      <div className="flex flex-wrap items-end gap-3">
        <Field label="For" className="w-36">
          {(id) => (
            <Select id={id} value={ms} onChange={(e) => setMs(e.target.value)}>
              <option value="1000">1 second</option>
              <option value="3000">3 seconds</option>
              <option value="8000">8 seconds</option>
              <option value="15000">15 seconds</option>
            </Select>
          )}
        </Field>
        <Button variant="danger" disabled={!!until || stall.isPending} onClick={() => stall.mutate(Number(ms))}>
          <Database />
          Stall writes
        </Button>
        {until ? (
          <span className="text-sm text-warning-ink tnum" role="status">
            Stalled, {(left / 1000).toFixed(1)} s left
          </span>
        ) : null}
      </div>
    </Section>
  );
}

// Preset ids are slugs ("load-test", "ai"); show them as names.
const PRESET_TITLES: Record<string, string> = { ai: "AI inference", "load-test": "Load test" };
function presetTitle(name: string): string {
  return PRESET_TITLES[name] ?? name.charAt(0).toUpperCase() + name.slice(1).replaceAll("-", " ");
}
