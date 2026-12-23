import { Pause, Play, Plus, Settings2, Trash2 } from "lucide-react";
import { useState } from "react";
import { Link } from "react-router";
import { EmptyState, ErrorState, Loading, PageHeader, Section } from "@/components/common";
import { Button } from "@/components/ui/button";
import { ConfirmDialog, Dialog } from "@/components/ui/dialog";
import { Field, Input, Select } from "@/components/ui/form";
import { api, ApiError, type QueueInput } from "@/lib/api";
import { int } from "@/lib/format";
import { useAction, useQueueList } from "@/lib/hooks";
import { useLive } from "@/lib/live";
import type { Queue, QueueStats } from "@/lib/types";

const POLICY_TEXT: Record<string, string> = {
  strict: "Strict: higher priority always goes first.",
  aging: "Aging: waiting jobs gain priority over time, so nothing starves.",
  weighted: "Weighted: 8 : 4 : 2 : 1 share of dispatches across priorities.",
};

/** Waiting/running/done split of one queue as a thin segmented bar. */
function QueueBar({ s }: { s?: QueueStats }) {
  if (!s || s.total === 0) return <div className="h-2 rounded-full bg-slot-idle" aria-hidden />;
  const parts = [
    { v: s.processing, cls: "bg-accent", label: "running" },
    { v: s.pending, cls: "bg-ink-3", label: "waiting" },
    { v: s.completed, cls: "bg-rule-strong", label: "completed" },
    { v: s.failed, cls: "bg-critical/70", label: "failed" },
  ].filter((p) => p.v > 0);
  return (
    <div
      className="flex h-2 gap-[2px] overflow-hidden rounded-full"
      role="img"
      aria-label={parts.map((p) => `${p.v} ${p.label}`).join(", ")}
    >
      {parts.map((p) => (
        <span key={p.label} className={p.cls} style={{ flexGrow: p.v, flexBasis: 0, minWidth: 3 }} />
      ))}
    </div>
  );
}

export function QueuesPage() {
  const queues = useQueueList();
  const live = useLive();
  const [editing, setEditing] = useState<Queue | "new" | null>(null);
  const [deleting, setDeleting] = useState<Queue | null>(null);

  const pause = useAction((q: Queue) => api.pauseQueue(q.id), { success: (q) => `Queue ${q.name} paused`, invalidate: ["queues"] });
  const resume = useAction((q: Queue) => api.resumeQueue(q.id), { success: (q) => `Queue ${q.name} resumed`, invalidate: ["queues"] });

  return (
    <>
      <PageHeader
        title="Queues"
        intro="Each queue has its own priority policy and limits. Pausing a queue stops dispatch; jobs keep waiting safely."
        actions={
          <Button variant="primary" onClick={() => setEditing("new")}>
            <Plus />
            New queue
          </Button>
        }
      />
      {queues.error ? (
        <ErrorState error={queues.error} onRetry={() => queues.refetch()} />
      ) : !queues.data ? (
        <Loading />
      ) : queues.data.length === 0 ? (
        <EmptyState title="No queues" body="Create one to start routing jobs." />
      ) : (
        <div className="grid gap-4 lg:grid-cols-2">
          {queues.data.map((q) => {
            const s = live.stats?.queues[q.id] ?? q.stats;
            return (
              <Section
                key={q.id}
                title={
                  <span className="flex items-center gap-2">
                    <Link to={`/jobs?queue=${encodeURIComponent(q.name)}`} className="hover:text-accent">
                      {q.name}
                    </Link>
                    {q.status === "PAUSED" ? (
                      <span className="inline-flex items-center gap-1 font-sans text-sm font-normal text-warning-ink">
                        <Pause className="size-3.5" aria-hidden />
                        Paused
                      </span>
                    ) : null}
                  </span>
                }
                aside={
                  <div className="flex gap-1">
                    {q.status === "PAUSED" ? (
                      <Button size="sm" onClick={() => resume.mutate(q)}>
                        <Play />
                        Resume
                      </Button>
                    ) : (
                      <Button size="sm" onClick={() => pause.mutate(q)}>
                        <Pause />
                        Pause
                      </Button>
                    )}
                    <Button size="icon" variant="ghost" aria-label={`Edit ${q.name}`} onClick={() => setEditing(q)}>
                      <Settings2 />
                    </Button>
                    {q.id !== "q_default" ? (
                      <Button size="icon" variant="ghost" aria-label={`Delete ${q.name}`} onClick={() => setDeleting(q)}>
                        <Trash2 />
                      </Button>
                    ) : null}
                  </div>
                }
              >
                {q.description ? <p className="mb-3 text-ink-2">{q.description}</p> : null}
                <dl className="mb-3 grid grid-cols-4 gap-3">
                  {[
                    ["Waiting", s?.pending],
                    ["Running", s?.processing],
                    ["Completed", s?.completed],
                    ["Failed", s?.failed],
                  ].map(([label, v]) => (
                    <div key={label as string}>
                      <dt className="text-sm text-ink-2">{label}</dt>
                      <dd className="num text-xl font-semibold">{int(v as number)}</dd>
                    </div>
                  ))}
                </dl>
                <QueueBar s={s} />
                <p className="mt-3 text-sm text-ink-2">
                  {POLICY_TEXT[q.priority_policy]}{" "}
                  {[
                    q.max_concurrency ? `At most ${q.max_concurrency} running.` : "No concurrency cap.",
                    q.rate_limit_per_sec ? `${q.rate_limit_per_sec}/s rate limit.` : "",
                    q.max_depth ? `Refuses new jobs above ${int(q.max_depth)} waiting.` : "",
                  ]
                    .filter(Boolean)
                    .join(" ")}
                </p>
              </Section>
            );
          })}
        </div>
      )}
      {editing ? <QueueDialog queue={editing === "new" ? null : editing} onClose={() => setEditing(null)} /> : null}
      {deleting ? <DeleteQueue queue={deleting} onClose={() => setDeleting(null)} /> : null}
    </>
  );
}

function num(v: string): number | undefined {
  return v.trim() === "" ? undefined : Number(v);
}

function QueueDialog({ queue, onClose }: { queue: Queue | null; onClose: () => void }) {
  const [name, setName] = useState(queue?.name ?? "");
  const [description, setDescription] = useState(queue?.description ?? "");
  const [policy, setPolicy] = useState<string>(queue?.priority_policy ?? "aging");
  const [conc, setConc] = useState(queue?.max_concurrency ? String(queue.max_concurrency) : "");
  const [rate, setRate] = useState(queue?.rate_limit_per_sec ? String(queue.rate_limit_per_sec) : "");
  const [depth, setDepth] = useState(queue?.max_depth ? String(queue.max_depth) : "");
  const [errors, setErrors] = useState<Record<string, string>>({});

  const save = useAction(
    (body: QueueInput) => (queue ? api.updateQueue(queue.id, body) : api.createQueue(body)),
    { success: (q) => (queue ? `Queue ${q.name} saved` : `Queue ${q.name} created`), invalidate: ["queues"], onSuccess: onClose },
  );

  const submit = () => {
    const body: QueueInput = {
      description,
      priority_policy: policy,
      max_concurrency: num(conc) ?? 0,
      rate_limit_per_sec: num(rate) ?? 0,
      max_depth: num(depth) ?? 0,
    };
    if (!queue) body.name = name.trim();
    save.mutate(body, {
      onError: (e) => {
        if (e instanceof ApiError && e.field) setErrors({ [e.field]: e.message.replace(`${e.field}: `, "") });
      },
    });
  };

  return (
    <Dialog
      open
      onOpenChange={(v) => !v && onClose()}
      title={queue ? `Edit ${queue.name}` : "New queue"}
      footer={
        <>
          <Button variant="ghost" onClick={onClose}>
            Cancel
          </Button>
          <Button variant="primary" onClick={submit} disabled={save.isPending}>
            {queue ? "Save queue" : "Create queue"}
          </Button>
        </>
      }
    >
      <div className="grid gap-4">
        {!queue ? (
          <Field label="Name" hint="Lowercase letters, digits, dots, dashes and underscores" error={errors.name}>
            {(id) => <Input id={id} value={name} onChange={(e) => setName(e.target.value)} placeholder="emails" autoFocus />}
          </Field>
        ) : null}
        <Field label="Description" error={errors.description}>
          {(id) => <Input id={id} value={description} onChange={(e) => setDescription(e.target.value)} />}
        </Field>
        <Field label="Priority policy" hint={POLICY_TEXT[policy]} error={errors.priority_policy}>
          {(id) => (
            <Select id={id} value={policy} onChange={(e) => setPolicy(e.target.value)}>
              <option value="aging">Aging</option>
              <option value="strict">Strict</option>
              <option value="weighted">Weighted</option>
            </Select>
          )}
        </Field>
        <div className="grid gap-4 sm:grid-cols-3">
          <Field label="Max running" hint="Empty = no cap" error={errors.max_concurrency}>
            {(id) => <Input id={id} type="number" min={0} value={conc} onChange={(e) => setConc(e.target.value)} />}
          </Field>
          <Field label="Rate limit per second" hint="Empty = unlimited" error={errors.rate_limit_per_sec}>
            {(id) => <Input id={id} type="number" min={0} step="0.1" value={rate} onChange={(e) => setRate(e.target.value)} />}
          </Field>
          <Field label="Max waiting" hint="Above it, submits get 429" error={errors.max_depth}>
            {(id) => <Input id={id} type="number" min={0} value={depth} onChange={(e) => setDepth(e.target.value)} />}
          </Field>
        </div>
      </div>
    </Dialog>
  );
}

function DeleteQueue({ queue, onClose }: { queue: Queue; onClose: () => void }) {
  const [force, setForce] = useState(false);
  const del = useAction(() => api.deleteQueue(queue.id, force), {
    success: `Queue ${queue.name} deleted`,
    invalidate: ["queues", "jobs"],
    onSuccess: onClose,
  });
  const pending = queue.stats?.pending ?? 0;
  return (
    <ConfirmDialog
      open
      onOpenChange={(v) => !v && onClose()}
      title={`Delete ${queue.name}?`}
      body={
        <div className="flex flex-col gap-3">
          <p>The queue and the jobs in it are removed. A queue with running jobs can't be deleted.</p>
          {pending > 0 ? (
            <label className="flex items-center gap-2 text-ink">
              <input type="checkbox" checked={force} onChange={(e) => setForce(e.target.checked)} />
              Also delete its {int(pending)} waiting job{pending === 1 ? "" : "s"}
            </label>
          ) : null}
        </div>
      }
      actionLabel="Delete queue"
      onConfirm={() => del.mutate(undefined)}
      busy={del.isPending}
    />
  );
}
